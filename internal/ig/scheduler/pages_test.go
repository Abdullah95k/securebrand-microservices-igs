package scheduler

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/abdullah95k/securebrand-microservices-igs/internal/config"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/discovery"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/testenv"
)

type restsStub struct {
	rests map[string]time.Time
	err   error
}

func (r restsStub) Load(context.Context) (map[string]time.Time, error) { return r.rests, r.err }

// Owed pages go out hot accounts' first, then the newest posts'; a page that
// a running job holds, that isn't due, or that was read, doesn't. A try only
// puts the next one off, by an hour, two, and so on up to a day.
func TestPagesOrderAndTries(t *testing.T) {
	db := testenv.PostgresIG(t)
	ctx := context.Background()
	cfg, err := config.Load("")
	if err != nil {
		t.Fatal(err)
	}
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := db.Exec(ctx, sql, args...); err != nil {
			t.Fatal(err)
		}
	}
	running, ended := uuid.New(), uuid.New()
	exec(`INSERT INTO jobs (job_id, kind, lane, mode, profile_ref, status, params) VALUES ($1, 'refresh', 3, 'full', 'u:a', 'running', '{}'), ($2, 'refresh', 3, 'full', 'u:a', 'failed', '{}')`, running, ended)
	exec(`INSERT INTO profile_schedule (profile_ref, user_pk, tier, interval_seconds, next_run_at) VALUES
		('u:client', 1, 'hot', 2700, now()), ('u:listed', 2, 'warm', 10800, now())`)
	add := func(pk, user int64, age, due string, rest string, args ...any) {
		t.Helper()
		exec(`INSERT INTO post_pages (media_pk, user_pk, owner_pk, shortcode, taken_at, next_try_at, tries, job_id, handed_at, settled_at)
			SELECT $1::bigint, $2::bigint, $2::bigint, 'C' || $1::bigint, now() - $3::text::interval, now() + $4::text::interval, `+rest, append([]any{pk, user, age, due}, args...)...)
	}
	const fresh = `0, NULL::uuid, NULL::timestamptz, NULL::timestamptz`
	add(10, 2, "3 days", "-1 hour", fresh)
	add(11, 2, "25 hours", "-1 hour", fresh)
	add(12, 1, "5 days", "10 hours", fresh) // moved up to hot since: due at once
	add(13, 3, "2 days", "-1 hour", fresh)  // its account isn't registered any more
	add(14, 2, "1 hour", "23 hours", fresh)
	add(15, 2, "2 days", "-1 hour", `1, $5::uuid, now() - interval '2 hours', NULL::timestamptz`, running)
	add(16, 2, "4 days", "-1 hour", `1, $5::uuid, now() - interval '2 hours', NULL::timestamptz`, ended)
	add(17, 2, "6 days", "-1 hour", `1, $5::uuid, now() - interval '25 hours', NULL::timestamptz`, running) // for a day: lost
	add(18, 2, "2 days", "-1 hour", `1, $5::uuid, now() - interval '2 hours', now()`, ended)
	add(19, 2, "5 days", "-1 hour", `1, $5::uuid, now() - interval '2 hours', NULL::timestamptz`, uuid.New()) // its job's row is gone
	p := &Pages{DB: db, Cfg: cfg}
	due := func(n int) (pks []int64) {
		t.Helper()
		list, err := p.due(ctx, n)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range list {
			pks = append(pks, d.root.Scope.MediaPk)
		}
		return pks
	}
	if got, want := due(100), []int64{12, 11, 13, 10, 16, 19, 17}; !slices.Equal(got, want) {
		t.Errorf("due %v, want %v", got, want)
	}
	if got, want := due(2), []int64{12, 11}; !slices.Equal(got, want) {
		t.Errorf("the first two due %v, want %v", got, want)
	}
	exec(`UPDATE post_pages SET tries = 0 WHERE media_pk = 10`)
	for i, want := range []float64{1, 2, 4, 8, 16, 24, 24} {
		if err := p.noted(ctx, running, []int64{10, 18}); err != nil {
			t.Fatal(err)
		}
		var hours float64
		var tries, read int
		if err := db.QueryRow(ctx, `SELECT extract(epoch FROM next_try_at - now()) / 3600, tries, (SELECT tries FROM post_pages WHERE media_pk = 18)
			FROM post_pages WHERE media_pk = 10`).Scan(&hours, &tries, &read); err != nil {
			t.Fatal(err)
		}
		if hours < want-0.1 || hours > want || tries != i+1 || read != 1 {
			t.Errorf("try %d: the next in %.2f h, want %v; %d tries of a page already read, want 1", tries, hours, want, read)
		}
	}
}

// Owed pages wait while too many addresses rest, and while that is unknown.
func TestPagesHold(t *testing.T) {
	cfg, err := config.Load("")
	if err != nil {
		t.Fatal(err)
	}
	cfg.IG.Proxy.Tiers = []config.ProxyTier{{Name: "isp", Kind: "static_list", Endpoints: []string{"a", "b"}}}
	later := time.Now().Add(time.Hour)
	for name, tc := range map[string]struct {
		rests discovery.RestLoader
		share float64
		want  string
	}{
		"not shared": {nil, 0.5, ""},
		"half":       {restsStub{rests: map[string]time.Time{"isp#1": later}}, 0.5, ""},
		"all":        {restsStub{rests: map[string]time.Time{"isp#1": later, "isp#2": later}}, 0.5, discovery.HoldExitsResting},
		"off":        {restsStub{rests: map[string]time.Time{"isp#1": later, "isp#2": later}}, 0, ""},
		"unknown":    {restsStub{err: errors.New("away")}, 0.5, discovery.HoldRestsUnknown},
	} {
		cfg.IG.ListFirst.HoldRestingShare = tc.share
		if got := (&Pages{Cfg: cfg, Rests: tc.rests}).hold(context.Background()); got != tc.want {
			t.Errorf("%s: held for %q, want %q", name, got, tc.want)
		}
	}
}
