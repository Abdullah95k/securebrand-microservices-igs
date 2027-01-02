package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/owed"
)

// Accounts go on list first and off it by a file, keeping their other
// options, and the commands print numbers alone (D-088).
func TestListFirstCommands(t *testing.T) {
	cfg := importEnv(t)
	ctx := context.Background()
	db, err := openDB(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, q := range []string{
		`INSERT INTO profile_schedule (profile_ref, user_pk, tier, interval_seconds, next_run_at, options) VALUES
			('u:alphabrand', 888001, 'custom', 10800, now(), '{"include_comments": false}'), ('u:clientbrand', 888002, 'hot', 2700, now(), '{}'),
			('u:otherbrand', 888003, 'warm', 3600, now(), '{}')`,
		`INSERT INTO posts (taken_at, media_pk, owner_pk, shortcode, media_type, comment_count, content_hash, first_seen_at, last_seen_at)
			SELECT date_trunc('hour', now()), pk + 1000, pk, 'c' || pk, 1, 4, 'h', now(), now() FROM unnest('{888001, 888002, 888003}'::bigint[]) AS x(pk)`,
		`INSERT INTO post_index (media_pk, owner_pk, taken_at, shortcode) SELECT media_pk, owner_pk, taken_at, shortcode FROM posts`,
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	file := filepath.Join(t.TempDir(), "list.txt")
	if err := os.WriteFile(file, []byte("alphabrand\n@ClientBrand\nnot a name!\nunknownbrand\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	run := func(want map[string]any, fn func() error) {
		t.Helper()
		out, err := printed(t, fn)
		if err != nil {
			t.Fatal(err)
		}
		var got map[string]any
		if err := json.Unmarshal([]byte(out), &got); err != nil {
			t.Fatalf("%v in %s", err, out)
		}
		for k, v := range want {
			if got[k] != v {
				t.Errorf("%s: %v, want %v in %s", k, got[k], v, out)
			}
		}
		// The accounts' numbers and the posts': "888" alone stands in many a
		// fraction of an hour.
		if strings.Contains(strings.ToLower(out), "brand") || strings.Contains(out, "88800") || strings.Contains(out, "88900") {
			t.Errorf("the output names an account or a post: %s", out)
		}
	}
	list := func(args ...string) func() error {
		return func() error { return profilesListFirst(ctx, cfg, append([]string{"--file", file}, args...)) }
	}
	owe := func(args ...string) func() error {
		return func() error { return pagesOwe(ctx, cfg, append([]string{"--since", "72h"}, args...)) }
	}
	run(map[string]any{"entries": 4.0, "invalid": 1.0, "not_registered": 1.0, "changed": 2.0, "hot_ignored": 1.0, "list_first": true, "enabled": false}, list())
	run(map[string]any{"changed": 0.0}, list())
	run(map[string]any{"posts_without_comments": 1.0, "accounts": 1.0, "applied": false}, owe())
	run(map[string]any{"accounts": 2.0, "accounts_hot": 1.0, "pending": 0.0}, func() error { return pagesCount(ctx, cfg, nil) })
	run(map[string]any{"posts_without_comments": 1.0, "applied": true}, owe("--apply"))
	run(map[string]any{"pending": 1.0, "due": 1.0, "completed": 0.0}, func() error { return pagesCount(ctx, cfg, nil) })
	run(map[string]any{"changed": 2.0, "list_first": false}, list("--off"))
	var options string
	if err := db.QueryRow(ctx, `SELECT options::text FROM profile_schedule WHERE profile_ref = 'u:alphabrand'`).Scan(&options); err != nil || options != `{"include_comments": false}` {
		t.Errorf("options %s after --off, %v", options, err)
	}
	if c, err := owed.Count(ctx, db); err != nil || c.Pending != 1 {
		t.Errorf("%+v, %v; want the owed page kept", c, err)
	}

	if err := pagesOwe(ctx, cfg, nil); err == nil {
		t.Error("pages owe ran without --since")
	}
	// With list first switched off an import can't ask for it.
	if err := profilesImport(ctx, cfg, []string{"--file", file, "--list-first"}); err == nil || !strings.Contains(err.Error(), "ig.list_first.enabled") {
		t.Errorf("import --list-first while it is off: %v", err)
	}
	cfg.IG.ListFirst.Enabled = true
	run(map[string]any{"registered": 1.0}, func() error {
		return profilesImport(ctx, cfg, []string{"--file", file, "--list-first", "--max-age-days", "3", "--interval", "3h", "--counts"})
	})
	var on bool
	if err := db.QueryRow(ctx, `SELECT s.options @> '{"list_first": true}' AND (j.params->'limits'->>'list_first')::boolean
		FROM profile_schedule s JOIN jobs j ON j.job_id = s.last_job_id WHERE s.profile_ref = 'u:unknownbrand'`).Scan(&on); err != nil || !on {
		t.Errorf("an imported account's first read on list first: %v, %v", on, err)
	}
}
