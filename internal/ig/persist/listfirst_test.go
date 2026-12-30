package persist

import (
	"context"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	igv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/ig/v1"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/owed"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/testenv"
)

// A post known from its account's list is stored visible and marked, without
// counts but those the reels tab gave. Its page moves it to its exact time in
// the same row and takes the mark off, and what is owed with it, but only as
// far as the page goes: the comments are the crawler's to report. A list says
// nothing new of a stored post.
func TestListOnlyPosts(t *testing.T) {
	db := testenv.PostgresIG(t)
	ctx := context.Background()
	w := &Writer{DB: testenv.AsComponent(t, db, "persister")}
	crawler := testenv.AsComponent(t, db, "crawler")
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	const owner, photo, reel = int64(5201), int64(3_100_000_000_000_000_011), int64(3_100_000_000_000_000_012)
	seen := time.Date(2026, 12, 30, 18, 0, 0, 0, time.UTC)
	byPK := time.Date(2026, 11, 30, 23, 59, 30, 123_000_000, time.UTC)
	exact := time.Date(2026, 12, 1, 0, 0, 10, 0, time.UTC) // another month: another partition
	post := func(pk int64, at, taken time.Time, listOnly bool) *igv1.Post {
		p := &igv1.Post{Obs: obs(at, at.String()), MediaPk: pk, Shortcode: map[int64]string{photo: "L1", reel: "L2"}[pk], OwnerPk: owner,
			TakenAt: timestamppb.New(taken), MediaType: igv1.MediaType_MEDIA_TYPE_PHOTO, Caption: "a caption", ListOnly: listOnly}
		if !listOnly {
			p.LikeCount, p.CommentCount = i64(12), i64(3)
		}
		return p
	}
	must(owed.Add(ctx, crawler, []owed.Post{{MediaPK: photo, UserPK: owner, OwnerPK: owner, Shortcode: "L1", TakenAt: byPK, Due: seen},
		{MediaPK: reel, UserPK: owner, OwnerPK: owner, Shortcode: "L2", TakenAt: byPK, Due: seen}}))
	must(w.Write(ctx, Batch{Metrics: []*igv1.PostMetrics{{Obs: obs(seen, "m"), MediaPk: reel, OwnerPk: owner, TakenAt: timestamppb.New(byPK),
		CapturedAt: timestamppb.New(seen), PlayCount: i64(700), LikeCount: i64(30), CommentCount: i64(4)}}}))
	must(w.Write(ctx, Batch{Posts: []*igv1.Post{post(photo, seen, byPK, true), post(reel, seen, byPK, true)}}))
	check := func(what string, pk int64, taken time.Time, reason string, likes, comments *int64, pageRead, settled bool) {
		t.Helper()
		var n int
		var at time.Time
		var status, why string
		var l, c *int64
		var page, done bool
		must(db.QueryRow(ctx, `SELECT count(*) OVER (), p.taken_at, p.status, coalesce(p.status_reason, ''), p.like_count, p.comment_count,
				o.page_at IS NOT NULL, o.settled_at IS NOT NULL
			FROM posts p JOIN post_index i USING (media_pk, taken_at) JOIN post_pages o USING (media_pk) WHERE p.media_pk = $1`, pk).
			Scan(&n, &at, &status, &why, &l, &c, &page, &done))
		var rows int
		must(db.QueryRow(ctx, `SELECT count(*) FROM posts WHERE media_pk = $1`, pk).Scan(&rows))
		if n != 1 || rows != 1 || !at.Equal(taken) || status != "visible" || why != reason || show(l) != show(likes) || show(c) != show(comments) ||
			page != pageRead || done != settled {
			t.Errorf("%s: %d rows, at %s, %s %q, likes %s, comments %s, page read %v, settled %v", what, rows, at, status, why, show(l), show(c), page, done)
		}
	}
	check("a photo from the list", photo, byPK, "list_only", nil, nil, false, false)
	check("a reel from the list", reel, byPK, "list_only", i64(30), i64(4), false, false)
	must(w.Write(ctx, Batch{Posts: []*igv1.Post{post(photo, seen.Add(24*time.Hour), exact, false)}}))
	check("its page", photo, exact, "", i64(12), i64(3), true, false)
	must(w.Write(ctx, Batch{Posts: []*igv1.Post{post(photo, seen.Add(25*time.Hour), byPK, true)}}))
	check("the list again", photo, exact, "", i64(12), i64(3), true, false)
	must(owed.CommentsRead(ctx, crawler, photo))
	check("its comments", photo, exact, "", i64(12), i64(3), true, true)
	// The other way round: the comments are read, and the page is stored after.
	must(owed.CommentsRead(ctx, crawler, reel))
	check("comments first", reel, byPK, "list_only", i64(30), i64(4), false, false)
	must(w.Write(ctx, Batch{Posts: []*igv1.Post{post(reel, seen.Add(24*time.Hour), exact, false)}}))
	check("then the page", reel, exact, "", i64(12), i64(3), true, true)
	var edits int
	must(db.QueryRow(ctx, `SELECT count(*) FROM post_edits`).Scan(&edits))
	if edits != 0 {
		t.Errorf("%d edits recorded, want none", edits)
	}
}

// Posts that an account on list first had stored without their comments are
// owed their page by igsctl pages owe, and only those.
func TestOweUnread(t *testing.T) {
	db := testenv.PostgresIG(t)
	ctx := context.Background()
	if _, err := db.Exec(ctx, `INSERT INTO profile_schedule (profile_ref, user_pk, tier, interval_seconds, next_run_at, options) VALUES
		('u:a', 1, 'warm', 10800, now(), '{"list_first": true, "include_comments": false}'), ('u:b', 2, 'warm', 10800, now(), '{}'),
		('u:c', 3, 'hot', 2700, now(), '{"list_first": true}')`); err != nil {
		t.Fatal(err)
	}
	w := &Writer{DB: db}
	now := time.Now().UTC().Truncate(time.Second)
	post := func(pk, owner int64, comments int64, seen time.Time) *igv1.Post {
		return &igv1.Post{Obs: obs(seen, "h"), MediaPk: pk, Shortcode: "U" + show(&pk), OwnerPk: owner, TakenAt: timestamppb.New(now.Add(-48 * time.Hour)),
			MediaType: igv1.MediaType_MEDIA_TYPE_PHOTO, CommentCount: &comments}
	}
	if err := w.Write(ctx, Batch{Posts: []*igv1.Post{post(1, 1, 5, now), post(2, 1, 0, now), post(3, 1, 5, now.Add(-100*time.Hour)),
		post(4, 2, 5, now), post(5, 3, 5, now), post(6, 1, 5, now), post(7, 1, 5, now)}}); err != nil {
		t.Fatal(err)
	}
	if err := w.Write(ctx, Batch{Comments: []*igv1.Comment{{Obs: obs(now, "c"), CommentPk: 61, MediaPk: 6, OwnerPk: 1, PostTakenAt: timestamppb.New(now.Add(-48 * time.Hour)),
		CreatedAt: timestamppb.New(now), Text: "x"}}}); err != nil {
		t.Fatal(err)
	}
	for i, want := range []int64{2, 2, 0} { // counted, owed, nothing left
		posts, accounts, err := owed.Unread(ctx, db, now.Add(-72*time.Hour), i > 0)
		if err != nil || posts != want || accounts != min(want, 1) {
			t.Errorf("run %d: %d posts of %d accounts, %v; want %d", i, posts, accounts, err, want)
		}
	}
	var open int
	if err := db.QueryRow(ctx, `SELECT count(*) FROM post_pages WHERE media_pk IN (1, 7) AND settled_at IS NULL AND page_at IS NOT NULL AND next_try_at <= now()`).Scan(&open); err != nil || open != 2 {
		t.Errorf("%d pages owed, %v; want 2", open, err)
	}
}
