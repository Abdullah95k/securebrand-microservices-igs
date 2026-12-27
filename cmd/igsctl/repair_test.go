package main

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/persist"
)

// repair times counts, and changes something only with --apply; its output
// names no post and no comment.
func TestRepairTimesCommand(t *testing.T) {
	cfg := importEnv(t)
	ctx := context.Background()
	db, err := openDB(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, q := range []string{
		`INSERT INTO posts (taken_at, media_pk, owner_pk, shortcode, media_type, content_hash, first_seen_at, last_seen_at)
			VALUES (date_trunc('hour', now()), 777001, 777002, 'c', 1, 'h', now(), now())`,
		`INSERT INTO post_index (media_pk, owner_pk, taken_at, shortcode) SELECT media_pk, owner_pk, taken_at, shortcode FROM posts`,
		`INSERT INTO comments (taken_at, media_pk, comment_pk, owner_pk, text, content_hash, first_seen_at, last_seen_at)
			SELECT taken_at + interval '1.5 second', media_pk, 777003, owner_pk, 'words', 'h', now(), now() FROM posts`,
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range []struct {
		args       []string
		moved      int64
		misplaced  int
		wasApplied bool
	}{{nil, 1, 1, false}, {[]string{"--apply", "--pause", "0s"}, 1, 0, true}, {[]string{"--apply"}, 0, 0, true}} {
		out, err := printed(t, func() error { return repairTimes(ctx, cfg, c.args) })
		if err != nil {
			t.Fatal(err)
		}
		var r persist.TimeRepair
		if err := json.Unmarshal([]byte(out), &r); err != nil {
			t.Fatalf("%v in %s", err, out)
		}
		var n int
		if err := db.QueryRow(ctx, `SELECT count(*) FROM comments c JOIN post_index i USING (media_pk) WHERE c.taken_at <> i.taken_at`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if r.Applied != c.wasApplied || r.CommentsMoved != c.moved || n != c.misplaced {
			t.Errorf("%v: applied %v, %d moved, %d left under another time; want %v, %d, %d", c.args, r.Applied, r.CommentsMoved, n, c.wasApplied, c.moved, c.misplaced)
		}
		if strings.Contains(out, "7770") || strings.Contains(out, "words") {
			t.Errorf("the output names a post or a comment: %s", out)
		}
	}
	if err := repairTimes(ctx, cfg, []string{"apply"}); err == nil {
		t.Error("an unknown argument was accepted")
	}
}
