package persist

import (
	"context"
	"strconv"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	igv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/ig/v1"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/parse"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/testenv"
)

// Whatever time an event gives a post (its page's, or the one in its pk,
// which is what lists know), the post, its comments and their count end up
// under one: its page's.
func TestOneTimePerPost(t *testing.T) {
	db := testenv.PostgresIG(t)
	ctx := context.Background()
	w := &Writer{DB: testenv.AsComponent(t, db, "persister")}
	const owner = int64(5201)
	t0 := time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)
	// Around a month's end: the two times of a post are in two partitions.
	page := time.Date(2026, 10, 31, 23, 59, 58, 0, time.UTC)
	pkAt := page.Add(3*time.Second + 421*time.Millisecond)
	pk := func(n int64) int64 { return (pkAt.UnixMilli()-1314220021721)<<23 | n }
	if got := parse.TakenAtFromPK(strconv.FormatInt(pk(1), 10)); !got.Equal(pkAt) {
		t.Fatalf("pk time %s, want %s", got, pkAt)
	}
	post := func(n int64, taken, at time.Time) *igv1.Post {
		return &igv1.Post{Obs: obs(at, "p"+at.String()), MediaPk: pk(n), Shortcode: "T" + strconv.FormatInt(n, 10), OwnerPk: owner,
			TakenAt: timestamppb.New(taken), MediaType: igv1.MediaType_MEDIA_TYPE_VIDEO, ProductType: "clips", CommentCount: i64(3),
			PlayCount: i64(10), Status: igv1.PostStatus_POST_STATUS_VISIBLE}
	}
	comment := func(n, id int64, taken, at time.Time, text string) *igv1.Comment {
		return &igv1.Comment{Obs: obs(at, text+taken.String()), CommentPk: id, MediaPk: pk(n), OwnerPk: owner, PostTakenAt: timestamppb.New(taken),
			CreatedAt: timestamppb.New(page.Add(time.Hour)), Text: text, Status: igv1.CommentStatus_COMMENT_STATUS_VISIBLE}
	}
	write := func(b Batch) {
		t.Helper()
		if err := w.Write(ctx, b); err != nil {
			t.Fatal(err)
		}
	}
	// check: the post stands once, under its page's time, as many comments
	// as there are, each once, and all of them counted.
	check := func(n int64, comments int) {
		t.Helper()
		var posts, stored, own, distinct int
		var collected *int64
		var index time.Time
		if err := db.QueryRow(ctx, `SELECT (SELECT count(*) FROM posts WHERE media_pk = $1), (SELECT count(*) FROM comments WHERE media_pk = $1),
			(SELECT count(*) FROM comments WHERE media_pk = $1 AND taken_at = i.taken_at),
			(SELECT count(DISTINCT comment_pk) FROM comments WHERE media_pk = $1),
			(SELECT comments_collected FROM posts WHERE media_pk = $1 AND taken_at = i.taken_at), i.taken_at
			FROM post_index i WHERE media_pk = $1`, pk(n)).Scan(&posts, &stored, &own, &distinct, &collected, &index); err != nil {
			t.Fatal(err)
		}
		if posts != 1 || !index.Equal(page) || stored != comments || own != comments || distinct != comments ||
			(collected == nil && comments > 0) || (collected != nil && *collected != int64(comments)) {
			t.Errorf("post %d: %d rows at %s; %d comments, %d under its time, %d different, %s counted; want 1 at %s and %d",
				n, posts, index, stored, own, distinct, show(collected), page, comments)
		}
	}

	// The second page of comments and a later refresh, each with its own time.
	write(Batch{Posts: []*igv1.Post{post(1, page, t0)}, Comments: []*igv1.Comment{comment(1, 11, page, t0, "a")}})
	write(Batch{Comments: []*igv1.Comment{comment(1, 12, pkAt, t0, "b"), comment(1, 13, pkAt, t0, "c")}})
	check(1, 3)
	write(Batch{Comments: []*igv1.Comment{comment(1, 11, page, t0.Add(time.Hour), "a"), comment(1, 12, page, t0.Add(time.Hour), "b, edited"),
		comment(1, 14, page, t0.Add(time.Hour), "d")}})
	check(1, 4)

	// Comments stored before their post, under both times.
	write(Batch{Comments: []*igv1.Comment{comment(2, 21, pkAt, t0, "a"), comment(2, 22, page, t0, "b")}})
	write(Batch{Posts: []*igv1.Post{post(2, page, t0)}})
	check(2, 2)

	// What is stored under the wrong time already (before 27 December 2026)
	// is moved when it is read again: an edit is an edit, not a second row.
	write(Batch{Posts: []*igv1.Post{post(3, page, t0)}, Comments: []*igv1.Comment{comment(3, 31, page, t0, "a"), comment(3, 32, page, t0, "b")}})
	if _, err := db.Exec(ctx, `UPDATE comments SET taken_at = $2 WHERE media_pk = $1`, pk(3), pkAt); err != nil {
		t.Fatal(err)
	}
	write(Batch{Comments: []*igv1.Comment{comment(3, 31, page, t0.Add(time.Hour), "a, edited"), comment(3, 32, pkAt, t0.Add(time.Hour), "b")}})
	check(3, 2)
	var edits, versions int
	if err := db.QueryRow(ctx, `SELECT edit_count, (SELECT count(*) FROM comment_edits WHERE comment_pk = 31) FROM comments WHERE comment_pk = 31`).
		Scan(&edits, &versions); err != nil || edits != 1 || versions != 1 {
		t.Errorf("a moved comment's edit: count %d, %d earlier texts, %v; want 1 and 1", edits, versions, err)
	}

	// Walled at first (known from the grid only), then open.
	walled := post(4, pkAt, t0)
	walled.Status, walled.StatusReason, walled.CommentCount, walled.PlayCount = igv1.PostStatus_POST_STATUS_UNAVAILABLE, "login_wall", nil, nil
	write(Batch{Posts: []*igv1.Post{walled}})
	write(Batch{Comments: []*igv1.Comment{comment(4, 41, pkAt, t0, "a")}})
	write(Batch{Posts: []*igv1.Post{post(4, page, t0.Add(time.Hour))}})
	check(4, 1)

	// The reels tab's counts and a post found gone reach the stored post,
	// though both know its time from its pk only.
	write(Batch{Metrics: []*igv1.PostMetrics{{Obs: obs(t0.Add(2*time.Hour), "m"), MediaPk: pk(4), OwnerPk: owner, TakenAt: timestamppb.New(pkAt),
		CapturedAt: timestamppb.New(t0.Add(2 * time.Hour)), PlayCount: i64(99), CommentCount: i64(5)}}})
	gone := post(4, pkAt, t0.Add(3*time.Hour))
	gone.Status, gone.StatusReason = igv1.PostStatus_POST_STATUS_UNAVAILABLE, "not_found"
	write(Batch{Posts: []*igv1.Post{gone}})
	var plays, comments int64
	var reason string
	if err := db.QueryRow(ctx, `SELECT play_count, comment_count, status_reason FROM posts WHERE media_pk = $1`, pk(4)).
		Scan(&plays, &comments, &reason); err != nil || plays != 99 || comments != 5 || reason != "not_found" {
		t.Errorf("counts from the reels tab %d, %d, then %q, %v; want 99, 5, not_found", plays, comments, reason, err)
	}

	// A deletion marks a comment that stands twice in both its rows, and
	// counts it once.
	write(Batch{Posts: []*igv1.Post{post(5, page, t0)}, Comments: []*igv1.Comment{comment(5, 51, page, t0, "a"), comment(5, 52, page, t0, "b")}})
	cols := strings.Join(commentCols[1:], ", ")
	if _, err := db.Exec(ctx, `INSERT INTO comments (taken_at, `+cols+`) SELECT $1::timestamptz, `+cols+` FROM comments WHERE comment_pk = 51`, pkAt); err != nil {
		t.Fatal(err)
	}
	del := comment(5, 51, page, t0.Add(time.Hour), "")
	n, err := MarkDeleted(ctx, db, []*igv1.Comment{del})
	var visible, left int
	if err := db.QueryRow(ctx, `SELECT count(*) FILTER (WHERE comment_pk = 51 AND status = 'visible'),
		(SELECT comments_collected FROM posts WHERE media_pk = $1) FROM comments WHERE media_pk = $1`, pk(5)).Scan(&visible, &left); err != nil {
		t.Fatal(err)
	}
	if err != nil || n != 1 || visible != 0 || left != 1 {
		t.Errorf("deleted %d (%v); %d of its rows visible, %d comments counted; want 1, 0 and 1", n, err, visible, left)
	}
}

func show(n *int64) string {
	if n == nil {
		return "none"
	}
	return strconv.FormatInt(*n, 10)
}
