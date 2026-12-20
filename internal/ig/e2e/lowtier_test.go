package e2e

import (
	"context"
	"testing"

	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/discovery"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/scheduler"
)

// D-027: a low-relevance account on the low tier gets no backfill, and its
// runs start only while every other account is on time. Reaching the
// threshold moves it to the regular schedule with its full backfill.
func TestLowTierRunsLast(t *testing.T) {
	s := Start(t, Options{Spec: spec()})
	ctx := context.Background()
	low := s.World.Profiles()[0].Username
	ref := "u:" + low
	if err := discovery.RegisterLow(ctx, s.DB, s.Dispatch, s.Cfg, low, 0); err != nil {
		t.Fatal(err)
	}
	if tier := one[string](t, s, `SELECT tier FROM profile_schedule WHERE profile_ref = $1`, ref); tier != "low" {
		t.Fatalf("tier %q, want low", tier)
	}
	if n := count(t, s, `SELECT count(*) FROM jobs WHERE profile_ref = $1`, ref); n != 0 {
		t.Fatalf("%d jobs for a low-tier account, want none (no backfill)", n)
	}
	// Another account is a day overdue: the schedule is behind.
	if _, err := s.DB.Exec(ctx, `INSERT INTO profile_schedule (profile_ref, tier, interval_seconds, next_run_at)
		VALUES ('u:behind_x', 'long_tail', 10800, now() - interval '1 day')`); err != nil {
		t.Fatal(err)
	}
	if _, err := s.DB.Exec(ctx, `UPDATE profile_schedule SET next_run_at = now() - interval '1 minute' WHERE profile_ref = $1`, ref); err != nil {
		t.Fatal(err)
	}
	planner := &scheduler.Planner{DB: s.DB, Dispatch: s.Dispatch, Cfg: s.Cfg, Redis: s.Redis}
	if err := planner.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if n := count(t, s, `SELECT count(*) FROM jobs WHERE kind = 'scheduled' AND profile_ref = $1`, ref); n != 0 {
		t.Fatalf("the low tier ran while the schedule was behind (%d runs)", n)
	}
	if n := count(t, s, `SELECT count(*) FROM jobs WHERE kind = 'scheduled' AND profile_ref = 'u:behind_x'`); n != 1 {
		t.Fatalf("the overdue account: %d runs, want 1", n)
	}
	// Now on time: the low tier runs.
	if err := planner.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if n := count(t, s, `SELECT count(*) FROM jobs WHERE kind = 'scheduled' AND profile_ref = $1`, ref); n != 1 {
		t.Fatalf("the low tier on time: %d runs, want 1", n)
	}
	// It reaches the threshold: regular schedule, full backfill.
	if err := discovery.Register(ctx, s.DB, s.Dispatch, s.Cfg, low, 0); err != nil {
		t.Fatal(err)
	}
	if tier := one[string](t, s, `SELECT tier FROM profile_schedule WHERE profile_ref = $1`, ref); tier == "low" {
		t.Fatal("still on the low tier after reaching the threshold")
	}
	if n := count(t, s, `SELECT count(*) FROM jobs WHERE kind = 'backfill' AND profile_ref = $1`, ref); n != 1 {
		t.Fatalf("%d backfills after promotion, want 1", n)
	}
}

func one[T any](t *testing.T, s *Stack, sql string, args ...any) T {
	t.Helper()
	var v T
	if err := s.DB.QueryRow(context.Background(), sql, args...).Scan(&v); err != nil {
		t.Fatal(err)
	}
	return v
}
