package gdpr

import (
	"context"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	lifecyclev1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/lifecycle/v1"

	"github.com/abdullah95k/securebrand-microservices-igs/internal/testenv"
)

// lifecycle.erasure.v1 for an Instagram account becomes one erasure request
// with the record's replacement; replays, other platforms, people and
// invalid records add nothing. The eraser records it, then applies it.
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
	var n int
	var status, rep string
	var pk int64
	if err := db.QueryRow(ctx, `SELECT count(*), min(status), min(replacement_id), min(user_pk) FROM erasure_requests`).
		Scan(&n, &status, &rep, &pk); err != nil {
		t.Fatal(err)
	}
	if n != 1 || status != "pending" || rep != "ig:account:erased:abc123" || pk != 7 {
		t.Fatalf("requests %d %s %s %d", n, status, rep, pk)
	}
	e := &Eraser{DB: db, HMACKey: []byte("k"), Mode: ModeRecord}
	if err := e.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	e.Mode = ModeApply
	if err := e.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(ctx, `SELECT status, (SELECT replacement_id FROM suppression) FROM erasure_requests WHERE id = $1`, RequestID("r1")).Scan(&status, &rep); err != nil {
		t.Fatal(err)
	}
	if status != "done" || rep != "ig:account:erased:abc123" {
		t.Fatalf("after apply: %s %s", status, rep)
	}
	// Taken before: the compacted topic's replay adds nothing.
	if err := in.Handle(ctx, rec(nil)); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(ctx, `SELECT count(*) FROM erasure_requests`).Scan(&n); err != nil || n != 1 {
		t.Fatalf("after replay %d %v", n, err)
	}
}
