package main

import (
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/abdullah95k/securebrand-microservices-igs/internal/config"
	igapi "github.com/abdullah95k/securebrand-microservices-igs/internal/ig/api"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/testenv"
)

// importEnv is a config on test services of its own, with schema ig in place.
func importEnv(t *testing.T) *config.Config {
	t.Helper()
	pub := testenv.Postgres(t)
	rdb := testenv.Redis(t)
	brokers := testenv.Kafka(t)
	cfg, err := config.Load("")
	if err != nil {
		t.Fatal(err)
	}
	cfg.Postgres.DSN = pub.Config().ConnString()
	cfg.Redis.Addr, cfg.Redis.DB = rdb.Options().Addr, rdb.Options().DB
	cfg.Kafka.Brokers, cfg.Kafka.TopicPrefix = brokers, testenv.TopicPrefix()
	if err := migrate(context.Background(), cfg, "up"); err != nil {
		t.Fatal(err)
	}
	return cfg
}

// printed runs f and returns what it wrote to standard output.
func printed(t *testing.T, f func() error) (string, error) {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	old := os.Stdout
	os.Stdout = w
	ferr := f()
	os.Stdout = old
	_ = w.Close()
	b, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	return string(b), ferr
}

// profiles import --max-age-days N reads each profile N days back, on its
// backfill and on the schedule; without it, and with 0, the configured
// window stands. --counts names nobody.
func TestProfilesImportMaxAge(t *testing.T) {
	cfg := importEnv(t)
	ctx := context.Background()
	list := func(lines ...string) string {
		p := filepath.Join(t.TempDir(), "list.txt")
		if err := os.WriteFile(p, []byte(strings.Join(lines, "\n")), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	out, err := printed(t, func() error {
		return profilesImport(ctx, cfg, []string{"--file", list("# a comment", "alphabrand", "not a name!", "@BetaBrand", "", "alphabrand"),
			"--max-age-days", "45", "--counts"})
	})
	if err != nil {
		t.Fatal(err)
	}
	var got importCounts
	if err := json.Unmarshal([]byte(out), &got); err != nil {
		t.Fatalf("%v in %s", err, out)
	}
	if got.Entries != 4 || got.Registered != 2 || got.Updated != 0 || got.Backfills != 2 || !slices.Equal(got.Invalid, []int{2}) || len(got.Failed) != 0 {
		t.Errorf("counts %+v", got)
	}
	for _, name := range []string{"alphabrand", "betabrand", "not a name"} {
		if strings.Contains(strings.ToLower(out), name) {
			t.Errorf("--counts printed %q: %s", name, out)
		}
	}
	for _, args := range [][]string{{"--file", list("gammabrand")}, {"--file", list("deltabrand"), "--max-age-days", "0"}} {
		if _, err := printed(t, func() error { return profilesImport(ctx, cfg, args) }); err != nil {
			t.Fatal(err)
		}
	}

	db, err := openDB(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	def := cfg.IG.Limits.MaxAgeDays
	for _, c := range []struct {
		ref    string
		window *int // on the schedule
		days   int  // the backfill's
	}{{"u:alphabrand", new(45), 45}, {"u:betabrand", new(45), 45}, {"u:gammabrand", nil, def}, {"u:deltabrand", nil, def}} {
		var window *int
		var seconds int64
		var tier, kind string
		var adaptive bool
		if err := db.QueryRow(ctx, `SELECT s.max_age_days, s.tier, s.adaptive, j.kind, (j.params->'limits'->>'max_age_seconds')::bigint
			FROM profile_schedule s JOIN jobs j ON j.job_id = s.last_job_id WHERE s.profile_ref = $1`, c.ref).
			Scan(&window, &tier, &adaptive, &kind, &seconds); err != nil {
			t.Fatalf("%s: %v", c.ref, err)
		}
		if (window == nil) != (c.window == nil) || window != nil && *window != *c.window || seconds != int64(c.days)*86400 {
			t.Errorf("%s: window %v, backfill %d s back, want %d days", c.ref, window, seconds, c.days)
		}
		if kind != "backfill" || tier != "long_tail" || !adaptive {
			t.Errorf("%s: %s job, tier %s, adaptive %v", c.ref, kind, tier, adaptive)
		}
	}

	// Out of range: refused before anything is registered.
	for _, n := range []string{"-1", "100000"} {
		if _, err := printed(t, func() error {
			return profilesImport(ctx, cfg, []string{"--file", list("epsilonbrand"), "--max-age-days", n})
		}); err == nil || !strings.Contains(err.Error(), "--max-age-days") {
			t.Errorf("--max-age-days %s: %v", n, err)
		}
	}
	var n int
	if err := db.QueryRow(ctx, `SELECT count(*) FROM profile_schedule`).Scan(&n); err != nil || n != 4 {
		t.Errorf("%d profiles scheduled, want 4 (%v)", n, err)
	}
}

// Failed entries are counted by their place and reason, without their names.
func TestCountImport(t *testing.T) {
	got := countImport([]string{"alphabrand", "x y", "betabrand", "gammabrand"}, igapi.BulkResult{Registered: 1, Backfills: 1,
		Invalid: []string{"x y"}, Failed: map[string]string{"betabrand": "store down", "gammabrand": "store down"}})
	if got.Entries != 4 || got.Registered != 1 || got.Backfills != 1 || !slices.Equal(got.Invalid, []int{2}) ||
		!slices.Equal(got.Failed, []int{3, 4}) || got.Reasons["store down"] != 2 || len(got.Reasons) != 1 {
		t.Errorf("counts %+v", got)
	}
}
