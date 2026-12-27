package persist

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/abdullah95k/securebrand-microservices-igs/internal/testenv"
)

// The repair of what was stored under two times: a counting run changes
// nothing and foretells the real one; the real one keeps everything either
// row knew, and a second one finds nothing left.
func TestRepairTimes(t *testing.T) {
	db := testenv.PostgresIG(t)
	ctx := context.Background()
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := db.Exec(ctx, q, args...); err != nil {
			t.Fatal(err)
		}
	}
	// A month's end between the two times.
	page := time.Date(2026, 10, 31, 23, 59, 58, 0, time.UTC)
	other := page.Add(3*time.Second + 421*time.Millisecond)
	if err := (&Writer{DB: db}).withPartitions(ctx, []string{"posts", "comments"}, []time.Time{page, other}, func() error {
		_, err := db.Exec(ctx, `INSERT INTO posts (taken_at, media_pk, owner_pk, shortcode, media_type, content_hash, first_seen_at, last_seen_at)
			SELECT at, 0, 1, '', 1, '', now(), now() FROM unnest($1::timestamptz[]) AS at`, []time.Time{page, other})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	exec(`DELETE FROM posts`)
	day := func(n int) time.Time { return time.Date(2026, 12, n, 12, 0, 0, 0, time.UTC) }
	post := func(pk int64, at time.Time, index bool) {
		exec(`INSERT INTO posts (taken_at, media_pk, owner_pk, shortcode, media_type, content_hash, first_seen_at, last_seen_at, comments_collected)
			VALUES ($1, $2::bigint, 1, 's' || $2::bigint, 1, 'h', $3, $3, 1)`, at, pk, day(5))
		if index {
			exec(`INSERT INTO post_index (media_pk, owner_pk, taken_at, shortcode) VALUES ($1::bigint, 1, $2, 's' || $1::bigint)`, pk, at)
		}
	}
	comment := func(post, pk int64, at time.Time, text string, first, last int, set string) {
		exec(`INSERT INTO comments (taken_at, media_pk, comment_pk, owner_pk, author_key, author_pk, text, content_hash, first_seen_at, last_seen_at)
			VALUES ($1, $2, $3, 1, 'k', 9, $4, 'h', $5, $6)`, at, post, pk, text, day(first), day(last))
		if set != "" {
			exec(`UPDATE comments SET `+set+` WHERE taken_at = $1 AND comment_pk = $2`, at, pk)
		}
	}
	post(1, page, true)
	comment(1, 10, page, "right already", 1, 9, "")
	comment(1, 11, other, "alone under the other time", 1, 9, "edit_count = 2, like_count = 3")
	comment(1, 12, page, "same", 2, 5, "like_count = 4")
	comment(1, 12, other, "same", 1, 3, "child_comment_count = 7")
	comment(1, 13, page, "old text", 1, 3, "")
	comment(1, 13, other, "new text", 4, 9, "edit_count = 1")
	exec(`INSERT INTO comment_edits (comment_pk, media_pk, taken_at, owner_pk, replaced_at, text) VALUES (13, 1, $1, 1, $2, 'oldest text')`, other, day(4))
	comment(1, 14, page, "deleted later", 1, 5, "status = 'deleted', deleted_at = '2026-12-08 12:00Z'")
	comment(1, 14, other, "deleted later", 1, 6, "")
	comment(1, 15, page, "seen again", 1, 5, "status = 'deleted', deleted_at = '2026-12-06 12:00Z'")
	comment(1, 15, other, "seen again", 1, 9, "")
	comment(1, 16, page, "", 1, 5, "redacted = true, text = NULL, author_pk = NULL")
	comment(1, 16, other, "must go", 1, 9, "")
	// Its page's row stands beside the grid's, which the index names.
	post(2, other, true)
	post(2, page, false)
	exec(`UPDATE posts SET play_count = 8, first_seen_at = $1, caption = 'grid' WHERE media_pk = 2 AND taken_at = $2`, day(1), other)
	exec(`UPDATE posts SET caption = 'page' WHERE media_pk = 2 AND taken_at = $1`, page)
	comment(2, 20, other, "a", 1, 5, "")
	comment(2, 21, page, "b", 1, 5, "")
	// Known from the grid only; and a comment whose post isn't stored.
	post(3, other, true)
	comment(3, 30, other, "c", 1, 5, "")
	comment(4, 40, other, "d", 1, 5, "")

	dump := func() string {
		t.Helper()
		var s string
		if err := db.QueryRow(ctx, `SELECT concat((SELECT json_agg(c ORDER BY c.comment_pk, c.taken_at) FROM comments c), (SELECT json_agg(p ORDER BY p.media_pk, p.taken_at) FROM posts p),
			(SELECT json_agg(i ORDER BY i.media_pk) FROM post_index i), (SELECT json_agg(e ORDER BY e.comment_pk, e.replaced_at) FROM comment_edits e),
			(SELECT json_agg(e ORDER BY e.media_pk, e.replaced_at) FROM post_edits e))`).Scan(&s); err != nil {
			t.Fatal(err)
		}
		return s
	}
	run := func(apply, posts bool) TimeRepair {
		t.Helper()
		r, err := RepairTimes(ctx, db, TimeRepairOptions{Apply: apply, Posts: posts, Batch: 1}, nil)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	before := dump()
	want := TimeRepair{Posts: 2, PostsDone: 2, CommentsMoved: 2, CommentsJoined: 5, JoinedTexts: 1, JoinedDeleted: 2, PostsTwice: 1,
		PostsRecounted: 2, CountedBefore: 2, CountedAfter: 8, EditsMoved: 1, WithoutPost: 1}
	if got := run(false, false); got != want {
		t.Errorf("counted %+v\nwant    %+v", got, want)
	}
	if after := dump(); after != before {
		t.Fatalf("a counting run changed\n%s\nto\n%s", before, after)
	}
	want.Applied = true
	if got := run(true, false); got != want {
		t.Errorf("applied %+v\nwant    %+v", got, want)
	}
	// A post stored twice keeps both rows until it is asked for.
	var twice int
	if err := db.QueryRow(ctx, `SELECT count(*) FROM posts WHERE media_pk = 2`).Scan(&twice); err != nil || twice != 2 {
		t.Errorf("%d rows of the post stored twice (%v), want both", twice, err)
	}
	want = TimeRepair{Applied: true, Posts: 1, PostsDone: 1, CommentsMoved: 2, PostsTwice: 1, PostsJoined: 1, CountedBefore: 2, CountedAfter: 2, WithoutPost: 1}
	if got := run(true, true); got != want {
		t.Errorf("posts joined %+v\nwant         %+v", got, want)
	}

	type row struct {
		at, first, last  time.Time
		text             *string
		likes, replies   *int64
		edits            int
		status, versions string
		author           *int64
	}
	got := map[int64]row{}
	rows, err := db.Query(ctx, `SELECT comment_pk, taken_at, first_seen_at, last_seen_at, text, like_count, child_comment_count, edit_count, status, author_pk,
		coalesce((SELECT string_agg(e.text, '|' ORDER BY replaced_at) FROM comment_edits e WHERE e.comment_pk = c.comment_pk AND e.taken_at = c.taken_at), '')
		FROM comments c`)
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for rows.Next() {
		var pk int64
		var r row
		if err := rows.Scan(&pk, &r.at, &r.first, &r.last, &r.text, &r.likes, &r.replies, &r.edits, &r.status, &r.author, &r.versions); err != nil {
			t.Fatal(err)
		}
		got[pk] = r
		n++
	}
	if n != len(got) || n != 11 {
		t.Errorf("%d rows of %d comments, want 11 of 11", n, len(got))
	}
	line := func(r row) string {
		text, author := "none", "none"
		if r.text != nil {
			text = *r.text
		}
		if r.author != nil {
			author = "kept"
		}
		return fmt.Sprintf("%s, days %d-%d, likes %s, replies %s, %d edits [%s], %s, author %s", text, r.first.UTC().Day(), r.last.UTC().Day(),
			show(r.likes), show(r.replies), r.edits, r.versions, r.status, author)
	}
	for pk, w := range map[int64]string{
		10: "right already, days 1-9, likes none, replies none, 0 edits [], visible, author kept",
		11: "alone under the other time, days 1-9, likes 3, replies none, 2 edits [], visible, author kept",
		12: "same, days 1-5, likes 4, replies 7, 0 edits [], visible, author kept",
		13: "new text, days 1-9, likes none, replies none, 2 edits [oldest text|old text], visible, author kept",
		14: "deleted later, days 1-6, likes none, replies none, 0 edits [], deleted, author kept",
		15: "seen again, days 1-9, likes none, replies none, 0 edits [], visible, author kept",
		16: "none, days 1-9, likes none, replies none, 0 edits [], visible, author none",
		20: "a, days 1-5, likes none, replies none, 0 edits [], visible, author kept",
		21: "b, days 1-5, likes none, replies none, 0 edits [], visible, author kept",
		30: "c, days 1-5, likes none, replies none, 0 edits [], visible, author kept",
	} {
		at := page
		if pk == 30 {
			at = other
		}
		if g := line(got[pk]); g != w || !got[pk].at.Equal(at) {
			t.Errorf("comment %d at %s: %s\nwant at %s: %s", pk, got[pk].at, g, at, w)
		}
	}
	if s := dump(); strings.Contains(s, "must go") {
		t.Error("the text of a redacted comment is still stored")
	}
	var counts, captions string
	var plays, second int64
	if err := db.QueryRow(ctx, `SELECT (SELECT string_agg(media_pk || ':' || comments_collected, ' ' ORDER BY media_pk) FROM posts),
		(SELECT play_count FROM posts WHERE media_pk = 2 AND caption = 'page' AND first_seen_at = $1), (SELECT string_agg(caption, '|') FROM post_edits),
		(SELECT count(*) FROM posts p JOIN post_index i USING (media_pk) WHERE p.taken_at <> i.taken_at)`, day(1)).Scan(&counts, &plays, &captions, &second); err != nil {
		t.Fatal(err)
	}
	if counts != "1:6 2:2 3:1" || plays != 8 || captions != "grid" || second != 0 {
		t.Errorf("posts count %q, %d plays, earlier caption %q, %d under a second time; want 1:6 2:2 3:1, 8, grid, 0", counts, plays, captions, second)
	}

	// Again: nothing left, nothing changed.
	settled := dump()
	if r := run(true, true); r != (TimeRepair{Applied: true, WithoutPost: 1}) || dump() != settled {
		b, _ := json.Marshal(r)
		t.Errorf("a second run did %s", b)
	}
}
