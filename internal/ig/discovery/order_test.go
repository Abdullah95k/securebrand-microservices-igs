package discovery

import (
	"context"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	igv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/ig/v1"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/config"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/metrics"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/testenv"
)

var weights = config.IGDiscoveryEvidence{Coauthor: 5, Account: 1, Place: 3, Word: 3, Script: 2}

// By evidence, the names that did more than comment are checked, those with
// the most of it first. By sightings, people who comment a lot come first,
// as before.
func TestOrderOfNewNames(t *testing.T) {
	db := testenv.PostgresIG(t)
	ctx := context.Background()
	add := func(u string, coauthors, tags, mentions, comments, iraq, sources int, arabic bool, origin string) {
		t.Helper()
		if _, err := db.Exec(ctx, `INSERT INTO discovery_candidates (username, coauthors, tags, mentions, comments, iraq_context, sources, arabic_name, origins, priority)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, ARRAY[$9::text], 3*$2::int + 2*$3::int + 2*$4::int + $5::int + 2*$6::int + 3*$7::int)`,
			u, coauthors, tags, mentions, comments, iraq, sources, arabic, origin); err != nil {
			t.Fatal(err)
		}
	}
	add("talker", 0, 0, 0, 400, 0, 30, false, "network")
	add("iraq_talker", 0, 0, 0, 50, 0, 9, true, "network")
	add("wrote_along", 1, 0, 0, 0, 0, 1, false, "network")       // 5 + 1
	add("named_by_seven", 0, 4, 5, 90, 0, 7, false, "network")   // 5: no more than five count
	add("named_by_one", 0, 9, 0, 60, 0, 12, false, "network")    // 5: the twelve are mostly those it commented on
	add("named_once", 0, 0, 1, 0, 0, 1, false, "network")        // 1
	add("mosul.cafe", 0, 1, 0, 0, 1, 1, true, "network")         // 1 + 3 + 3 + 2
	add("hillary_fan", 0, 1, 0, 0, 0, 1, true, "network")        // 1 + 2: no Hilla
	add("at_a_place", 0, 0, 0, 0, 1, 0, false, "place")          // 3
	add("from_another", 0, 0, 0, 0, 0, 0, false, "facebook")     // 0, but not from comments
	add("scored_by_them", 0, 0, 1, 0, 0, 1, false, "network")    // the analysis's own score goes before all
	add("left_for_today", 2, 2, 2, 0, 2, 2, false, "network")    // not before tomorrow
	add("already_checked", 2, 2, 2, 0, 2, 2, false, "network")   //
	add("below_priority", 0, 0, 0, 0, 0, 0, false, "elsewhere2") // as from_another, under min_priority below
	for _, sql := range []string{
		`UPDATE discovery_candidates SET analysis_score = 0.9 WHERE username = 'scored_by_them'`,
		`UPDATE discovery_candidates SET vet_after = now() + interval '1 day' WHERE username = 'left_for_today'`,
		`UPDATE discovery_candidates SET status = 'registered' WHERE username = 'already_checked'`,
		`UPDATE discovery_candidates SET priority = 12 WHERE username = 'from_another'`,
	} {
		if _, err := db.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	pick := func(d config.IGDiscovery, n int) []string {
		t.Helper()
		sql, args := pickNew(d)
		rows, err := db.Query(ctx, sql, append([]any{d.MinPriority, n}, args...)...)
		if err != nil {
			t.Fatal(err)
		}
		got, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (string, error) {
			var u string
			var pk int64
			var again bool
			return u, r.Scan(&u, &pk, &again)
		})
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	d := config.IGDiscovery{MinPriority: 1, Order: config.OrderEvidence, Evidence: weights}
	want := []string{"scored_by_them", "mosul.cafe", "wrote_along", "named_by_seven", "named_by_one", "hillary_fan", "at_a_place", "named_once", "from_another"}
	got := pick(d, 20)
	// Two with the same weight go by their sightings.
	if i, j := slices.Index(got, "named_by_seven"), slices.Index(got, "named_by_one"); i > j {
		want[3], want[4] = want[4], want[3]
	}
	if !slices.Equal(got, want) {
		t.Errorf("by evidence:\n got %v\nwant %v", got, want)
	}
	d.Evidence = config.IGDiscoveryEvidence{Place: 1}
	if got := pick(d, 3); !slices.Equal(got[:1], []string{"scored_by_them"}) || !slices.Contains(got, "at_a_place") || !slices.Contains(got, "mosul.cafe") {
		t.Errorf("by place alone: %v", got)
	}
	// What the checks found, by evidence.
	if _, err := db.Exec(ctx, `UPDATE discovery_candidates SET vetted_at = now(), status = CASE username WHEN 'mosul.cafe' THEN 'registered' WHEN 'hillary_fan' THEN 'below' ELSE status END
		WHERE username IN ('mosul.cafe', 'hillary_fan', 'already_checked')`); err != nil {
		t.Fatal(err)
	}
	found, err := CountEvidence(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	by := map[string]Evidence{}
	for _, e := range found {
		by[e.What] = e
	}
	for _, w := range []Evidence{
		{What: "all that did more than comment", Waiting: 9, Checked: 3, Taken: 2, NotIraqi: 1},
		{What: "coauthor", Waiting: 2, Checked: 1, Taken: 1},
		{What: "account: named by 1", Waiting: 3, Checked: 2, Taken: 1, NotIraqi: 1},
		{What: "word", Checked: 1, Taken: 1},
		{What: "script", Checked: 2, Taken: 1, NotIraqi: 1},
	} {
		if by[w.What] != w {
			t.Errorf("evidence: got %+v, want %+v", by[w.What], w)
		}
	}
	v := &Vetter{DB: db, Cfg: &config.Config{}}
	v.Cfg.IG.Discovery = config.IGDiscovery{Order: config.OrderEvidence}
	if err := v.gauges(ctx); err != nil {
		t.Fatal(err)
	}
	if got := gaugeOf(t, "igs_discovery_candidates", "new"); got != 9 {
		t.Errorf("%v names in the queue by evidence, want 9", got)
	}
	v.Cfg.IG.Discovery.Order = config.OrderSightings
	if err := v.gauges(ctx); err != nil {
		t.Fatal(err)
	}
	if got := gaugeOf(t, "igs_discovery_candidates", "new"); got != 11 {
		t.Errorf("%v names in the queue by sightings, want 11", got)
	}
	d.Order = ""
	if got := pick(d, 3); !slices.Equal(got, []string{"scored_by_them", "talker", "named_by_seven"}) {
		t.Errorf("by sightings: %v", got)
	}
}

// gaugeOf is the value of a metric's series with status as its label.
func gaugeOf(t *testing.T, name, status string) float64 {
	t.Helper()
	mfs, err := metrics.Registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, mf := range mfs {
		for _, m := range mf.GetMetric() {
			if mf.GetName() == name && len(m.GetLabel()) == 1 && m.GetLabel()[0].GetValue() == status {
				return m.GetGauge().GetValue()
			}
		}
	}
	return -1
}

// A display name in Arabic or Kurdish letters is noticed on a tag or a
// co-author, and stays noticed; the name itself isn't stored.
func TestArabicNames(t *testing.T) {
	db := testenv.PostgresIG(t)
	ctx := context.Background()
	c := NewCollector(db, config.IGDiscovery{Sources: []string{"tags", "coauthors", "mentions"}, FlushEvery: time.Hour}, true)
	c.Post(&igv1.Post{OwnerPk: 1, Usertags: []*igv1.UserTag{{UserPk: 11, Username: "tag_ar", FullName: "اسم للتجربة"}, {UserPk: 12, Username: "tag_latin", FullName: "A test name ٣"}},
		Coauthors: []*igv1.Coauthor{{UserPk: 13, Username: "with_ku", FullName: "ناوی تاقیکردنەوە"}}, Mentions: []string{"only_named"}})
	if err := c.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	c.Post(&igv1.Post{OwnerPk: 2, Usertags: []*igv1.UserTag{{UserPk: 11, Username: "tag_ar"}}})
	if err := c.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	var got []string
	if err := db.QueryRow(ctx, `SELECT array_agg(username ORDER BY username) FROM discovery_candidates WHERE arabic_name`).Scan(&got); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, []string{"tag_ar", "with_ku"}) {
		t.Errorf("names in Arabic letters: %v", got)
	}
}

// The queue by evidence reads its own small index, not the million names
// that only commented.
func TestEvidenceIndex(t *testing.T) {
	db := testenv.PostgresIG(t)
	ctx := context.Background()
	if _, err := db.Exec(ctx, `INSERT INTO discovery_candidates (username, comments, priority, origins) SELECT 'talker_' || i, 3, 6, '{network}' FROM generate_series(1, 20000) i`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, `INSERT INTO discovery_candidates (username, tags, sources, priority, origins) SELECT 'tagged_' || i, 1, 1, 5, '{network}' FROM generate_series(1, 100) i`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, `ANALYZE discovery_candidates`); err != nil {
		t.Fatal(err)
	}
	sql, args := pickNew(config.IGDiscovery{Order: config.OrderEvidence, Evidence: weights})
	rows, err := db.Query(ctx, "EXPLAIN "+sql, append([]any{0.0, 10}, args...)...)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	if p := strings.Join(plan, "\n"); !strings.Contains(p, "discovery_candidates_led_idx") {
		t.Errorf("the plan leaves the index out:\n%s", p)
	}
}

// Migration 00026 marks the names that the stored posts show with a display
// name in Arabic letters, in tags and co-authors.
func TestArabicNamesOfStoredPosts(t *testing.T) {
	db := testenv.PostgresIG(t)
	ctx := context.Background()
	if _, err := db.Exec(ctx, `INSERT INTO discovery_candidates (username, tags, status) VALUES ('tag_ar', 1, 'new'), ('tag_latin', 1, 'new'), ('with_ku', 1, 'new'), ('unnamed', 1, 'new')`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, `CREATE TABLE posts_all PARTITION OF posts FOR VALUES FROM ('2020-01-01') TO ('2040-01-01')`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, `INSERT INTO posts (media_pk, shortcode, media_type, content_hash, first_seen_at, last_seen_at, owner_pk, taken_at, usertags, coauthors) VALUES
			(1, 's1', 1, '', now(), now(), 9, now(), '[{"username": "Tag_ar", "full_name": "اسم للتجربة"}, {"username": "tag_latin", "full_name": "A name"}, {"username": "unnamed"}]', NULL),
			(2, 's2', 1, '', now(), now(), 9, now(), NULL, '[{"username": "with_ku", "full_name": "ناوی تاقیکردنەوە"}]'),
			(3, 's3', 1, '', now(), now(), 9, now(), 'null', '[]')`); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile("../../../migrations/ig/00026_discovery_arabic_names.sql")
	if err != nil {
		t.Fatal(err)
	}
	up, _, _ := strings.Cut(string(b), "-- +goose Down")
	if _, err := db.Exec(ctx, up[strings.Index(up, "UPDATE"):]); err != nil {
		t.Fatal(err)
	}
	var got []string
	if err := db.QueryRow(ctx, `SELECT array_agg(username ORDER BY username) FROM discovery_candidates WHERE arabic_name`).Scan(&got); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, []string{"tag_ar", "with_ku"}) {
		t.Errorf("names in Arabic letters: %v", got)
	}
}
