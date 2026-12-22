package scheduler

import (
	"context"
	"slices"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"

	"github.com/abdullah95k/securebrand-microservices-igs/internal/config"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/crawl/jobs"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/dispatch"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/kafka"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/metrics"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/testenv"
)

// Adaptive profiles are placed by their posting rate: warm at the
// threshold, long tail below; a profile whose pk is unknown waits; pinned
// and custom ones are left alone; a placed one is not checked again before
// auto_every.
func TestTiererPlacesByPostingRate(t *testing.T) {
	db := testenv.PostgresIG(t)
	ctx := context.Background()
	cfg, err := config.Load("")
	if err != nil {
		t.Fatal(err)
	}
	sc := &cfg.IG.Schedule
	sc.Tiers.WarmPostsPerDay = 2 // 28 posts in 14 days
	rows := []struct {
		ref      string
		pk       *int64
		tier     string
		adaptive bool
		posts    int
	}{
		{"u:busy", ptr(1), "long_tail", true, 30},
		{"u:quiet", ptr(2), "warm", true, 3},
		{"u:unknown", nil, "long_tail", true, 0},
		{"u:pinned", ptr(3), "hot", false, 0},
		{"u:custom", ptr(4), "custom", false, 40},
	}
	for _, r := range rows {
		if _, err := db.Exec(ctx, `INSERT INTO profile_schedule (profile_ref, user_pk, tier, adaptive, interval_seconds, next_run_at)
			VALUES ($1, $2, $3, $4, 3600, now() + interval '1 day')`, r.ref, r.pk, r.tier, r.adaptive); err != nil {
			t.Fatal(err)
		}
		for i := range r.posts {
			if _, err := db.Exec(ctx, `INSERT INTO post_index (media_pk, owner_pk, taken_at, shortcode) VALUES ($1, $2, now() - $3::int * interval '1 hour', $4)`,
				*r.pk*1000+int64(i), *r.pk, i*10, r.ref+string(rune('a'+i%26))+string(rune('a'+i/26))); err != nil {
				t.Fatal(err)
			}
		}
	}
	tr := &Tierer{DB: db, Cfg: cfg}
	if err := tr.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	want := map[string]struct {
		tier string
		secs int
	}{
		"u:busy":    {dispatch.TierWarm, int(sc.TierInterval(dispatch.TierWarm).Seconds())},
		"u:quiet":   {dispatch.TierLongTail, int(sc.TierInterval(dispatch.TierLongTail).Seconds())},
		"u:unknown": {dispatch.TierLongTail, 3600},
		"u:pinned":  {dispatch.TierHot, 3600},
		"u:custom":  {dispatch.TierCustom, 3600},
	}
	for ref, w := range want {
		var tier string
		var secs int
		var next time.Time
		if err := db.QueryRow(ctx, `SELECT tier, interval_seconds, next_run_at FROM profile_schedule WHERE profile_ref = $1`, ref).
			Scan(&tier, &secs, &next); err != nil {
			t.Fatal(err)
		}
		if tier != w.tier || secs != w.secs {
			t.Errorf("%s: %s every %ds, want %s every %ds", ref, tier, secs, w.tier, w.secs)
		}
		if ref == "u:busy" && next.After(time.Now().Add(time.Hour+time.Minute)) {
			t.Errorf("a profile moved to warm keeps its next run a day away: %v", next)
		}
	}
	// Checked again only after auto_every.
	if _, err := db.Exec(ctx, `DELETE FROM post_index WHERE owner_pk = 1`); err != nil {
		t.Fatal(err)
	}
	_ = tr.Tick(ctx)
	var tier string
	_ = db.QueryRow(ctx, `SELECT tier FROM profile_schedule WHERE profile_ref = 'u:busy'`).Scan(&tier)
	if tier != dispatch.TierWarm {
		t.Fatalf("re-placed before auto_every: %s", tier)
	}
}

func ptr(v int64) *int64 { return &v }

// With a quiet tier (D-055), adaptive profiles posting fewer than
// quiet_posts_per_week over auto_window are visited every quiet; busier
// ones stay long tail or warm.
func TestTiererPlacesQuietProfiles(t *testing.T) {
	db := testenv.PostgresIG(t)
	ctx := context.Background()
	cfg, err := config.Load("")
	if err != nil {
		t.Fatal(err)
	}
	sc := &cfg.IG.Schedule
	sc.Tiers.WarmPostsPerDay, sc.Tiers.QuietPostsPerWeek, sc.Tiers.Quiet = 2, 1, 24*time.Hour // over 14 days: warm at 28, quiet under 2
	for _, r := range []struct {
		ref   string
		pk    int64
		posts int
	}{{"u:silent", 1, 0}, {"u:rare", 2, 1}, {"u:weekly", 3, 3}, {"u:busy", 4, 30}} {
		if _, err := db.Exec(ctx, `INSERT INTO profile_schedule (profile_ref, user_pk, tier, adaptive, interval_seconds, next_run_at)
			VALUES ($1, $2, 'long_tail', true, 10800, now() + interval '3 hours')`, r.ref, r.pk); err != nil {
			t.Fatal(err)
		}
		for i := range r.posts {
			if _, err := db.Exec(ctx, `INSERT INTO post_index (media_pk, owner_pk, taken_at, shortcode) VALUES ($1, $2, now() - $3::int * interval '1 hour', $4)`,
				r.pk*1000+int64(i), r.pk, i*10, r.ref+string(rune('a'+i%26))+string(rune('a'+i/26))); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := (&Tierer{DB: db, Cfg: cfg}).Tick(ctx); err != nil {
		t.Fatal(err)
	}
	for ref, want := range map[string]struct {
		tier string
		secs int
	}{
		"u:silent": {dispatch.TierQuiet, 86400},
		"u:rare":   {dispatch.TierQuiet, 86400},
		"u:weekly": {dispatch.TierLongTail, int(sc.TierInterval(dispatch.TierLongTail).Seconds())},
		"u:busy":   {dispatch.TierWarm, int(sc.TierInterval(dispatch.TierWarm).Seconds())},
	} {
		var tier string
		var secs int
		if err := db.QueryRow(ctx, `SELECT tier, interval_seconds FROM profile_schedule WHERE profile_ref = $1`, ref).Scan(&tier, &secs); err != nil {
			t.Fatal(err)
		}
		if tier != want.tier || secs != want.secs {
			t.Errorf("%s: %s every %ds, want %s every %ds", ref, tier, secs, want.tier, want.secs)
		}
	}
	// A quiet profile keeps its next run (3 hours away): it is not pushed a day out.
	var next time.Time
	_ = db.QueryRow(ctx, `SELECT next_run_at FROM profile_schedule WHERE profile_ref = 'u:silent'`).Scan(&next)
	if next.After(time.Now().Add(3*time.Hour + time.Minute)) {
		t.Errorf("a quiet profile's next run moved out: %v", next)
	}
}

// Place resolves tiers and intervals, and refuses what does not fit.
func TestPlace(t *testing.T) {
	cfg, _ := config.Load("")
	for _, c := range []struct {
		tier     string
		iv       time.Duration
		want     string
		adaptive bool
		bad      bool
	}{
		{"", 0, dispatch.TierLongTail, true, false},
		{"auto", 0, dispatch.TierLongTail, true, false},
		{"hot", 0, dispatch.TierHot, false, false},
		{"quiet", 0, dispatch.TierQuiet, false, false},
		{"", 30 * time.Minute, dispatch.TierCustom, false, false},
		{"custom", 0, "", false, true},
		{"hot", time.Hour, "", false, true},
		{"", time.Minute, "", false, true},
		{"", 31 * 24 * time.Hour, "", false, true},
		{"daily", 0, "", false, true},
	} {
		pl, err := dispatch.Place(cfg, c.tier, c.iv)
		if (err != nil) != c.bad || (!c.bad && (pl.Tier != c.want || pl.Adaptive != c.adaptive)) {
			t.Errorf("Place(%q, %v) = %+v, %v", c.tier, c.iv, pl, err)
		}
	}
	if pl, _ := dispatch.Place(cfg, "hot", 0); pl.Interval != 10*time.Minute {
		t.Errorf("hot every %v", pl.Interval)
	}
}

// D-027: the account score puts the bigger, more relevant, more active
// account first; an account never vetted counts as at the threshold.
func TestTiererScores(t *testing.T) {
	db := testenv.PostgresIG(t)
	ctx := context.Background()
	cfg, err := config.Load("")
	if err != nil {
		t.Fatal(err)
	}
	cfg.IG.Discovery.Threshold = 4
	for _, q := range []string{
		`INSERT INTO profiles (user_pk, username, author_key, follower_count) VALUES (1, 'big', '\x01', 1000000), (2, 'small', '\x02', 100), (3, 'listed', '\x03', 100)`,
		`INSERT INTO profile_schedule (profile_ref, user_pk, next_run_at, posts_per_day) VALUES ('u:big', 1, now(), 2), ('u:small', 2, now(), 0), ('u:listed', 3, now(), 0)`,
		`INSERT INTO discovery_candidates (username, user_pk, status, score, decided_at) VALUES ('big', 1, 'registered', 8, now()), ('small', 2, 'below', 1, now())`,
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	tr := &Tierer{DB: db, Cfg: cfg}
	if err := tr.score(ctx); err != nil {
		t.Fatal(err)
	}
	got := map[string]float64{}
	rows, err := db.Query(ctx, `SELECT profile_ref, score FROM profile_schedule`)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var r string
		var s float64
		if err := rows.Scan(&r, &s); err != nil {
			t.Fatal(err)
		}
		got[r] = s
	}
	rows.Close()
	// big: 6 (reach) + 6 (relevance, capped) + log2(15); small: 2 + 0.75; listed: 2 + 3.
	if !(got["u:big"] > got["u:listed"] && got["u:listed"] > got["u:small"]) || got["u:small"] < 2.7 || got["u:small"] > 2.8 {
		t.Fatalf("scores %v", got)
	}
}

// A hot profile's posts are refreshed by their age (D-088): at every check
// under 48 hours, every 3 hours to 72, then daily. Other profiles' posts
// wait for next_refresh_at.
func TestHotCommentRefreshes(t *testing.T) {
	db := testenv.PostgresIG(t)
	ctx := context.Background()
	cfg, err := config.Load("")
	if err != nil {
		t.Fatal(err)
	}
	const pk = 42
	for i, c := range []struct {
		age, since float64 // hours since it was posted, and since its last refresh (0: none)
		later      bool    // next_refresh_at not reached
		hot, other bool
	}{
		{1, 0, true, true, false},
		{47, 0.75, true, true, false},
		{49, 0.75, true, false, false},
		{49, 2.7, true, true, false}, // the fourth check, 18 minutes early
		{71, 0, true, true, false},
		{71, 0.75, false, false, true},
		{73, 3, true, false, false},
		{73, 24, true, true, false},
		{169, 48, false, false, false}, // past post_refresh_window
	} {
		media := int64(1000 + i)
		if _, err := db.Exec(ctx, `INSERT INTO post_index (media_pk, taken_at, owner_pk, shortcode)
			VALUES ($1::bigint, now() - make_interval(secs => $2 * 3600), $3, 'c' || $1::bigint)`, media, c.age, pk); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(ctx, `INSERT INTO post_refresh (media_pk, user_pk, taken_at, next_refresh_at, last_refresh_at)
			SELECT media_pk, owner_pk, taken_at, now() + CASE WHEN $2 THEN interval '1 day' ELSE interval '-1 minute' END,
				CASE WHEN $3::float8 > 0 THEN now() - make_interval(secs => $3::float8 * 3600) END
			FROM post_index WHERE media_pk = $1`, media, c.later, c.since); err != nil {
			t.Fatal(err)
		}
		p := &Planner{DB: db, Cfg: cfg}
		for hot, want := range map[bool]bool{true: c.hot, false: c.other} {
			_, due, err := p.dueRefreshes(ctx, pk, hot, 45*60)
			if err != nil {
				t.Fatal(err)
			}
			if got := slices.Contains(due, media); got != want {
				t.Errorf("a post of %vh refreshed %vh ago: due %v on a hot profile %v, want %v", c.age, c.since, got, hot, want)
			}
		}
	}
}

// Clients' accounts are checked hourly (D-088), also after failed runs:
// only the others wait longer after each. An account that is resting
// (paused_until) isn't started, hot or not.
func TestHotAccountsKeepTheirIntervalAfterFailures(t *testing.T) {
	brokers := testenv.Kafka(t)
	db := testenv.PostgresIG(t)
	ctx := context.Background()
	p, err := kafka.NewProducer(kafka.ClientConfig{Brokers: brokers, ClientID: "planner-test", TopicPrefix: testenv.TopicPrefix()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	cfg, err := config.Load("")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, `INSERT INTO profile_schedule (profile_ref, tier, interval_seconds, next_run_at, consecutive_failures, paused_until) VALUES
		('u:hot', 'hot', 2700, now(), 8, NULL), ('u:warm', 'warm', 3600, now(), 3, NULL),
		('u:resting', 'hot', 2700, now(), 8, now() + interval '1 hour')`); err != nil {
		t.Fatal(err)
	}
	pl := &Planner{DB: db, Cfg: cfg, Dispatch: &dispatch.Dispatcher{DB: db, Jobs: jobs.New(testenv.Redis(t)), Producer: p}}
	if err := pl.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	for ref, want := range map[string]float64{"u:hot": 2700, "u:warm": 8 * 3600, "u:resting": 0} {
		var wait float64
		var started bool
		if err := db.QueryRow(ctx, `SELECT extract(epoch FROM next_run_at - now()), last_job_id IS NOT NULL FROM profile_schedule
			WHERE profile_ref = $1`, ref).Scan(&wait, &started); err != nil {
			t.Fatal(err)
		}
		j := cfg.IG.Schedule.Jitter
		if wait < want*(1-j)-60 || wait > want*(1+j) || started != (want > 0) {
			t.Errorf("%s: started %v, next run in %.0fs, want about %.0fs", ref, started, wait, want)
		}
	}
}

// A hot account is late when its check is over an hour overdue, counted from
// its last check that got an answer.
func TestHotAccountsLate(t *testing.T) {
	db := testenv.PostgresIG(t)
	ctx := context.Background()
	cfg, err := config.Load("")
	if err != nil {
		t.Fatal(err)
	}
	late := func() float64 {
		t.Helper()
		if err := (&Tierer{DB: db, Cfg: cfg}).Tick(ctx); err != nil {
			t.Fatal(err)
		}
		var m dto.Metric
		if err := metrics.HotProfilesLate.Write(&m); err != nil {
			t.Fatal(err)
		}
		return m.GetGauge().GetValue()
	}
	before := 0.0
	for _, c := range []struct {
		name     string
		hotSince int    // minutes ago
		checked  int    // minutes ago its last run ended (0: none)
		status   string // of that run
		counters string
		set      string // on the schedule entry
		late     bool
	}{
		{"checked", 9999, 100, "completed", `{}`, "", false},
		{"overdue", 9999, 110, "completed", `{}`, "", true},
		{"partly read", 9999, 30, "partial", `{}`, "", false},
		{"failing", 9999, 10, "failed", `{"tasks_failed": 1}`, "", true},
		{"gone", 9999, 10, "failed", `{"profiles_unavailable": 1}`, "", false},
		{"never checked", 9999, 0, "", "", "", true},
		{"just made hot", 5, 600, "completed", `{}`, "", false},
		{"disabled", 9999, 600, "completed", `{}`, "enabled = false", false},
		{"resting", 9999, 600, "completed", `{}`, "paused_until = now() + interval '1 hour'", false},
		{"not hot", 9999, 600, "completed", `{}`, "tier = 'warm'", false},
	} {
		if _, err := db.Exec(ctx, `INSERT INTO profile_schedule (profile_ref, tier, interval_seconds, next_run_at, tier_changed_at, created_at)
			VALUES ($1, 'hot', 2700, now(), now() - make_interval(mins => $2), now() - interval '30 days')`, c.name, c.hotSince); err != nil {
			t.Fatal(err)
		}
		if c.checked > 0 {
			if _, err := db.Exec(ctx, `INSERT INTO jobs (job_id, kind, lane, mode, profile_ref, params, status, counters, created_at, finished_at)
				VALUES (gen_random_uuid(), 'scheduled', 2, 'incremental', $1, '{}', $2, $3, now() - make_interval(mins => $4 + 2), now() - make_interval(mins => $4))`,
				c.name, c.status, c.counters, c.checked); err != nil {
				t.Fatal(err)
			}
		}
		if c.set != "" {
			if _, err := db.Exec(ctx, `UPDATE profile_schedule SET `+c.set+` WHERE profile_ref = $1`, c.name); err != nil {
				t.Fatal(err)
			}
		}
		now := late()
		if (now == before+1) != c.late || now < before {
			t.Errorf("%s: %v late, %v before; want it late %v", c.name, now, before, c.late)
		}
		before = now
	}
}
