package gdpr

import (
	"context"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/abdullah95k/securebrand-contracts/conformance"
	lifecyclev1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/lifecycle/v1"

	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/topics"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/kafka"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/store"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/testenv"
)

// lifecycle.erasure.v1 for an Instagram account becomes one erasure request
// with the record's replacement; replays, other platforms and people add
// nothing. An invalid record is kept without its subject, to be refused. The
// eraser records each, then applies it.
func TestIntake(t *testing.T) {
	db := testenv.PostgresIG(t)
	ctx := context.Background()
	in := &Intake{DB: db, HMACKey: []byte("k")}
	rec := func(mut func(*lifecyclev1.Erasure)) *kgo.Record {
		m := &lifecyclev1.Erasure{EventId: "e1", RequestId: "r1", Platform: "ig",
			SubjectType: lifecyclev1.SubjectType_SUBJECT_TYPE_ACCOUNT, SubjectId: "ig:account:7",
			OwnerOrderRef: "D-098/r1", RequestedAt: timestamppb.Now(),
			Scope: lifecyclev1.ErasureScope_ERASURE_SCOPE_PERSONAL_DATA, ReplacementId: "ig:account:erased:abc123"}
		if mut != nil {
			mut(m)
		}
		b, _ := proto.Marshal(m)
		return &kgo.Record{Value: b}
	}
	for _, r := range []*kgo.Record{
		rec(nil), rec(func(m *lifecyclev1.Erasure) { m.EventId = "e2" }), // a replay
		{Value: nil}, {Value: []byte{0xff}},
		rec(func(m *lifecyclev1.Erasure) { m.RequestId = "r2"; m.Platform = "fb"; m.SubjectId = "fb:account:7" }),
		rec(func(m *lifecyclev1.Erasure) {
			m.RequestId = "r3"
			m.SubjectType = lifecyclev1.SubjectType_SUBJECT_TYPE_PERSON
			m.Platform, m.SubjectId = "", "person:1"
		}),
		rec(func(m *lifecyclev1.Erasure) { m.RequestId = "r4"; m.ReplacementId = "" }),
		rec(func(m *lifecyclev1.Erasure) { m.RequestId = "r5"; m.SubjectId = "ig:account:someone" }),
		rec(func(m *lifecyclev1.Erasure) { m.RequestId = "r6"; m.Scope = 0 }),
	} {
		if err := in.Handle(ctx, r); err != nil {
			t.Fatal(err)
		}
	}
	type row struct{ Status, Subject, Rep, Input string }
	get := func(requestID string) (r row) {
		t.Helper()
		if err := db.QueryRow(ctx, `SELECT status, subject_type, coalesce(replacement_id, ''), input::text FROM erasure_requests WHERE id = $1`,
			RequestID(requestID)).Scan(&r.Status, &r.Subject, &r.Rep, &r.Input); err != nil {
			t.Fatalf("%s: %v", requestID, err)
		}
		return r
	}
	count := func(q string) (n int) {
		t.Helper()
		if err := db.QueryRow(ctx, q).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	if r := get("r1"); r.Status != "pending" || r.Subject != "profile" || r.Rep != "ig:account:erased:abc123" {
		t.Fatalf("the request %+v", r)
	}
	// r1, and the three invalid ones, which keep nothing about the subject.
	if n := count(`SELECT count(*) FROM erasure_requests`); n != 4 {
		t.Fatalf("%d requests, want 4", n)
	}
	if n := count(`SELECT count(*) FROM erasure_requests WHERE subject_type = 'invalid' AND user_pk IS NULL AND author_key IS NULL
		AND replacement_id IS NULL AND input::text NOT LIKE '%account%'`); n != 3 {
		t.Fatalf("%d invalid requests, want 3", n)
	}
	e := &Eraser{DB: db, HMACKey: []byte("k"), Mode: ModeRecord}
	if err := e.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if n := count(`SELECT count(*) FROM erasure_requests WHERE status = 'recorded'`); n != 4 {
		t.Fatalf("%d recorded, want 4", n)
	}
	e.Mode = ModeApply
	if err := e.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if r := get("r1"); r.Status != "done" || r.Input != "{}" {
		t.Fatalf("after apply: %+v", r)
	}
	if r := get("r5"); r.Status != "refused" || r.Input != "{}" {
		t.Fatalf("an invalid one after apply: %+v", r)
	}
	// Taken before: the compacted topic's replay adds nothing. A refused
	// one, corrected and sent again, is taken.
	for _, r := range []*kgo.Record{rec(nil), rec(func(m *lifecyclev1.Erasure) {
		m.RequestId, m.SubjectId, m.ReplacementId = "r5", "ig:account:8", "ig:account:erased:def"
	})} {
		if err := in.Handle(ctx, r); err != nil {
			t.Fatal(err)
		}
	}
	if r := get("r1"); r.Status != "done" {
		t.Fatalf("after replay %+v", r)
	}
	if r := get("r5"); r.Status != "pending" || r.Subject != "profile" || r.Rep != "ig:account:erased:def" {
		t.Fatalf("corrected and sent again: %+v", r)
	}
}

// Each applied record is answered on lifecycle.erasure_outcomes.v1, only
// after a second pass, once everything is sent; a failed send is tried
// again. The answer names neither the subject nor the replacement, and
// nothing is answered in record mode.
func TestErasureOutcomes(t *testing.T) {
	brokers := testenv.Kafka(t)
	db := testenv.PostgresIG(t)
	ctx := context.Background()
	if _, err := store.IGLayout.EnsurePartitions(ctx, db, time.Now(), store.PartitionWindow{}); err != nil {
		t.Fatal(err)
	}
	cc := kafka.ClientConfig{Brokers: brokers, ClientID: "eraser-test", TopicPrefix: testenv.TopicPrefix()}
	p, err := kafka.NewProducer(cc)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	cl, err := kgo.NewClient(append(cc.Opts(), kgo.ConsumeTopics(p.Topic(topics.LifecycleErasureOutcomes)),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.AllowAutoTopicCreation())...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	in := &Intake{DB: db, HMACKey: []byte("k")}
	send := func(requestID, subject, replacement string) {
		t.Helper()
		b, _ := proto.Marshal(&lifecyclev1.Erasure{EventId: "e", RequestId: requestID, Platform: "ig", SubjectType: lifecyclev1.SubjectType_SUBJECT_TYPE_ACCOUNT,
			SubjectId: subject, OwnerOrderRef: "D-098/x", RequestedAt: timestamppb.Now(), Scope: lifecyclev1.ErasureScope_ERASURE_SCOPE_PERSONAL_DATA,
			ReplacementId: replacement})
		if err := in.Handle(ctx, &kgo.Record{Value: b}); err != nil {
			t.Fatal(err)
		}
	}
	post := func(pk int64) {
		t.Helper()
		if _, err := db.Exec(ctx, `INSERT INTO posts (media_pk, owner_pk, taken_at, shortcode, media_type, content_hash, first_seen_at, last_seen_at)
			VALUES ($1::bigint, 7, now(), 'C' || $1::bigint, 1, '\x00', now(), now())`, pk); err != nil {
			t.Fatal(err)
		}
	}
	post(100)
	send("held", "ig:account:7", "ig:account:erased:aaa")
	send("nothing", "ig:account:8", "ig:account:erased:bbb")
	send("taken", "ig:account:9", "ig:account:erased:aaa")
	send("bad", "ig:account:someone", "ig:account:erased:ccc")
	send("again", "ig:account:7", "ig:account:erased:ddd") // a second request for the same person
	send("ig:account:5", "ig:account:5", "ig:account:erased:eee")
	send("ig:account:six", "ig:account:six", "ig:account:erased:fff") // invalid, and no answer can name it

	// got reads the answers so far, by request.
	got := map[string]string{}
	poll := func(wait time.Duration) {
		t.Helper()
		pctx, cancel := context.WithTimeout(ctx, wait)
		defer cancel()
		for pctx.Err() == nil {
			cl.PollFetches(pctx).EachRecord(func(rec *kgo.Record) {
				var m lifecyclev1.ErasureOutcome
				if err := proto.Unmarshal(rec.Value, &m); err != nil {
					t.Error(err)
				}
				if err := conformance.ErasureOutcome(&m, conformance.Options{Production: true}); err != nil {
					t.Errorf("%s: %v", m.GetRequestId(), err)
				}
				if string(rec.Key) != m.GetRequestId()+":igs" || strings.Contains(m.String(), ":account:") {
					t.Errorf("key %q, answer %v", rec.Key, &m)
				}
				got[m.GetRequestId()] = strings.TrimPrefix(m.GetResult().String()+" "+m.GetReason().String(), "ERASURE_RESULT_")
			})
		}
	}
	status := func(requestID string) (s string) {
		t.Helper()
		if err := db.QueryRow(ctx, `SELECT status || coalesce(' ' || nullif(error, ''), '') FROM erasure_requests WHERE id = $1`, RequestID(requestID)).
			Scan(&s); err != nil {
			t.Fatal(err)
		}
		return s
	}
	due := func() {
		t.Helper()
		if _, err := db.Exec(ctx, `UPDATE erasure_requests SET retry_at = NULL`); err != nil {
			t.Fatal(err)
		}
	}
	e := &Eraser{DB: db, HMACKey: []byte("k"), Producer: p, Mode: ModeRecord, Settle: time.Hour}
	tick := func() {
		t.Helper()
		if err := e.Tick(ctx); err != nil {
			t.Fatal(err)
		}
	}
	tick()
	// Applied, but nothing can be sent: no one is answered, nothing is lost.
	e.Mode = ModeApply
	dead, err := kafka.NewProducer(cc)
	if err != nil {
		t.Fatal(err)
	}
	dead.Close()
	e.Producer = dead
	tick()
	if s := status("held"); !strings.HasPrefix(s, "applied ") {
		t.Fatalf("after a failed send: %s", s)
	}
	if s := status("bad"); !strings.HasPrefix(s, "failed ") {
		t.Fatalf("a refusal that couldn't be sent: %s", s)
	}
	tick() // not due again yet
	e.Producer = p
	due()
	tick()
	poll(1500 * time.Millisecond)
	refused := "REFUSED ERASURE_REFUSAL_"
	if want := map[string]string{"bad": refused + "INVALID", "taken": refused + "REPLACEMENT_TAKEN"}; !maps.Equal(got, want) {
		t.Fatalf("before the second pass: %v, want %v", got, want)
	}
	if s := status("held"); s != "applied" {
		t.Fatalf("waiting for the second pass: %s", s)
	}
	// A record that was on its way wrote the person back.
	post(101)
	due()
	if _, err := db.Exec(ctx, `UPDATE erasure_requests SET progress = jsonb_set(progress, '{first}', to_jsonb(now() - interval '2 hours')) WHERE progress IS NOT NULL`); err != nil {
		t.Fatal(err)
	}
	// While raw answers are kept and not cleaned, no one is told "done".
	e.KeptRaw = true
	tick()
	if s := status("held"); s != "applied" {
		t.Fatalf("with raw answers kept: %s", s)
	}
	e.KeptRaw = false
	due()
	tick()
	poll(1500 * time.Millisecond)
	if want := map[string]string{"bad": refused + "INVALID", "taken": refused + "REPLACEMENT_TAKEN", "held": "DONE ERASURE_REFUSAL_UNSPECIFIED",
		"nothing": "NOTHING_HELD ERASURE_REFUSAL_UNSPECIFIED", "again": "DONE ERASURE_REFUSAL_UNSPECIFIED"}; !maps.Equal(got, want) {
		t.Fatalf("answers %v, want %v", got, want)
	}
	for id, want := range map[string]string{"held": "done", "nothing": "done", "again": "done", "ig:account:5": "done", "bad": "refused invalid",
		"taken": "refused replacement_taken"} {
		if s := status(id); s != want {
			t.Errorf("%s: %s, want %s", id, s, want)
		}
	}
	var left int
	if err := db.QueryRow(ctx, `SELECT (SELECT count(*) FROM posts WHERE owner_pk = 7) + (SELECT count(*) FROM erasure_requests
		WHERE user_pk IS NOT NULL OR progress IS NOT NULL OR input <> '{}')`).Scan(&left); err != nil || left != 0 {
		t.Fatalf("%d rows still name the person (%v)", left, err)
	}
	if err := db.QueryRow(ctx, `SELECT count(*) FROM erasure_requests`).Scan(&left); err != nil || left != 6 {
		t.Fatalf("%d requests, want 6 (%v)", left, err)
	}
}
