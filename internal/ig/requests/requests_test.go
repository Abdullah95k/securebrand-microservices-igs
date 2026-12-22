package requests

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	contentv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/content/v1"
	registryv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/registry/v1"

	"github.com/abdullah95k/securebrand-microservices-igs/internal/config"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/crawl/jobs"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/discovery"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/dispatch"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/scheduler"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/kafka"
	plog "github.com/abdullah95k/securebrand-microservices-igs/internal/platform/log"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/metrics"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/testenv"
)

// A requested account becomes igs's profile ref by its ID, else its
// handle, else its URL.
func TestRef(t *testing.T) {
	for _, c := range []struct {
		a    *contentv1.AccountRef
		want string
	}{
		{&contentv1.AccountRef{Id: "ig:account:42", Handle: "brand"}, "id:42"},
		{&contentv1.AccountRef{NativeId: "42"}, "id:42"},
		{&contentv1.AccountRef{Handle: "@Brand"}, "u:brand"},
		{&contentv1.AccountRef{Url: "https://www.instagram.com/brand/"}, "u:brand"},
	} {
		if got, err := Ref(c.a); err != nil || got != c.want {
			t.Errorf("Ref(%v) = %q, %v; want %q", c.a, got, err, c.want)
		}
	}
	for _, a := range []*contentv1.AccountRef{nil, {}, {Handle: "not a handle!"}} {
		if got, err := Ref(a); err == nil {
			t.Errorf("Ref(%v) = %q, want an error", a, got)
		}
	}
}

func TestTier(t *testing.T) {
	for in, want := range map[registryv1.Tier]string{registryv1.Tier_TIER_HOT: "hot", registryv1.Tier_TIER_WARM: "warm",
		registryv1.Tier_TIER_LONG_TAIL: "long_tail", registryv1.Tier_TIER_DORMANT: "long_tail", registryv1.Tier_TIER_UNSPECIFIED: "auto"} {
		if got := Tier(in); got != want {
			t.Errorf("Tier(%v) = %q, want %q", in, got, want)
		}
	}
}

// The accounts clients own or watch (D-088) go hot by a daily UPDATE: found
// by ID or by username, whichever the schedule has; left alone when nothing
// changed; held by nothing but another request; capped; and never named in
// a log line.
func TestHotRequests(t *testing.T) {
	brokers := testenv.Kafka(t)
	db := testenv.PostgresIG(t)
	ctx := context.Background()
	p, err := kafka.NewProducer(kafka.ClientConfig{Brokers: brokers, ClientID: "requests-test", TopicPrefix: testenv.TopicPrefix()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	cfg, err := config.Load("")
	if err != nil {
		t.Fatal(err)
	}
	sc := &cfg.IG.Schedule
	sc.Tiers.Hot, sc.Tiers.HotMax, sc.Tiers.QuietPostsPerWeek = 45*time.Minute, 2, 1
	h := &Handler{DB: db, Dispatch: &dispatch.Dispatcher{DB: db, Jobs: jobs.New(testenv.Redis(t)), Producer: p}, Cfg: cfg}

	var logs bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(old) })

	// alpha was read (its pk is known), beta not yet; gamma is on the low tier.
	if _, err := db.Exec(ctx, `INSERT INTO profile_schedule (profile_ref, user_pk, tier, adaptive, interval_seconds, next_run_at) VALUES
		('u:alphabrand', 9000000001, 'long_tail', true, 10800, now() + interval '3 hours'),
		('u:betabrand', NULL, 'long_tail', true, 10800, now() + interval '3 hours'),
		('u:gammabrand', 9000000003, 'low', false, 86400, now() + interval '1 day')`); err != nil {
		t.Fatal(err)
	}
	alpha := &contentv1.AccountRef{Id: "ig:account:9000000001"}
	beta := &contentv1.AccountRef{Id: "ig:account:9000000002", Handle: "@BetaBrand"}
	gamma := &contentv1.AccountRef{Handle: "gammabrand"}
	const add, update = registryv1.Action_ACTION_ADD, registryv1.Action_ACTION_UPDATE
	const hot, auto = registryv1.Tier_TIER_HOT, registryv1.Tier_TIER_UNSPECIFIED
	send := func(want string, action registryv1.Action, tier registryv1.Tier, a *contentv1.AccountRef) {
		t.Helper()
		c := metrics.AccountRequests.WithLabelValues(strings.ToLower(strings.TrimPrefix(action.String(), "ACTION_")), want)
		read := func() float64 {
			var m dto.Metric
			_ = c.Write(&m)
			return m.GetCounter().GetValue()
		}
		before := read()
		// An ID made from the account must not reach the logs either.
		b, _ := proto.Marshal(&registryv1.AccountRequest{RequestId: "hot:" + a.GetId() + a.GetHandle(), Platform: "ig", Account: a, Action: action, Tier: tier})
		if err := h.Handle(ctx, &kgo.Record{Value: b}); err != nil {
			t.Fatal(err)
		}
		if read() != before+1 {
			t.Errorf("%v %v %v: not counted as %s", action, tier, a, want)
		}
	}
	row := func(ref string) (s string) {
		t.Helper()
		if err := db.QueryRow(ctx, `SELECT to_jsonb(s)::text FROM profile_schedule s WHERE profile_ref = $1`, ref).Scan(&s); err != nil {
			t.Fatal(err)
		}
		return s
	}
	placed := func(ref, want string, every time.Duration) {
		t.Helper()
		var tier string
		var secs int
		var late bool
		if err := db.QueryRow(ctx, `SELECT tier, interval_seconds, next_run_at > now() + make_interval(secs => interval_seconds * 1.1)
			FROM profile_schedule WHERE profile_ref = $1`, ref).Scan(&tier, &secs, &late); err != nil {
			t.Fatal(err)
		}
		if tier != want || secs != int(every.Seconds()) || late {
			t.Errorf("%s is %s every %ds (next run late: %v), want %s every %s", ref, tier, secs, late, want, every)
		}
	}

	send(Applied, update, hot, alpha)
	placed("u:alphabrand", "hot", 45*time.Minute)
	was := row("u:alphabrand")
	send(Unchanged, update, hot, alpha)
	if now := row("u:alphabrand"); now != was {
		t.Errorf("a repeated request changed the entry:\n%s\n%s", was, now)
	}
	send(Applied, update, hot, beta)
	placed("u:betabrand", "hot", 45*time.Minute)

	// Neither the posting rate, nor quiet, nor discovery moves it: no post
	// in two weeks, below the threshold, then above it.
	if _, err := db.Exec(ctx, `UPDATE profile_schedule SET tier_changed_at = now() - interval '30 days'`); err != nil {
		t.Fatal(err)
	}
	if err := (&scheduler.Tierer{DB: db, Cfg: cfg}).Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if err := discovery.RegisterLow(ctx, db, h.Dispatch, cfg, "alphabrand", 9000000001); err != nil {
		t.Fatal(err)
	}
	if err := discovery.Register(ctx, db, h.Dispatch, cfg, "alphabrand", 9000000001); err != nil {
		t.Fatal(err)
	}
	placed("u:alphabrand", "hot", 45*time.Minute)

	// The cap: gamma keeps its place until one leaves, a new account is
	// collected on a slower tier.
	send(HotFull, update, hot, gamma)
	placed("u:gammabrand", "low", 24*time.Hour)
	send(HotFull, add, hot, &contentv1.AccountRef{Handle: "deltabrand"})
	placed("u:deltabrand", "long_tail", 3*time.Hour)
	send(Applied, update, auto, alpha)
	placed("u:alphabrand", "long_tail", 3*time.Hour)
	send(Unchanged, update, auto, alpha)
	send(Applied, update, hot, gamma)
	placed("u:gammabrand", "hot", 45*time.Minute)

	// Passed over: not on the schedule, unreadable, or an ID igs never read
	// (once retried for ever, holding every request behind it).
	send(NotScheduled, update, hot, &contentv1.AccountRef{Handle: "epsilonbrand"})
	send(NotScheduled, registryv1.Action_ACTION_PAUSE, auto, &contentv1.AccountRef{Handle: "epsilonbrand"})
	send(Invalid, update, hot, &contentv1.AccountRef{Handle: "epsilon brand!"})
	send(UnknownID, add, auto, &contentv1.AccountRef{Id: "ig:account:9000000005"})
	send(UnknownID, registryv1.Action_ACTION_COLLECT_NOW, auto, &contentv1.AccountRef{Id: "ig:account:9000000005"})
	send(Applied, add, auto, &contentv1.AccountRef{Id: "ig:account:9000000005", Handle: "epsilonbrand"})
	placed("u:epsilonbrand", "long_tail", 3*time.Hour)
	var n int
	if err := db.QueryRow(ctx, `SELECT count(*) FROM profile_schedule`).Scan(&n); err != nil || n != 5 {
		t.Errorf("%d accounts on the schedule, want 5: %v", n, err)
	}

	out := strings.ToLower(logs.String())
	if !strings.Contains(out, "no room on the hot tier") || !strings.Contains(out, "invalid request") {
		t.Fatalf("the log was not captured:\n%s", out)
	}
	for i, name := range []string{"alphabrand", "betabrand", "gammabrand", "deltabrand", "epsilonbrand", "epsilon brand"} {
		hash := strings.TrimPrefix(plog.AccountName(0, "u:"+name), "ref#")
		for _, x := range []string{name, hash, "900000000" + string(rune('1'+i))} {
			if strings.Contains(out, x) {
				t.Errorf("the log names %s (%s):\n%s", name, x, out)
			}
		}
	}
}
