package e2e

import (
	"context"
	"slices"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/common/v1"
	igstaskv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/igs/task/v1"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/fakeig"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/dispatch"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/stage"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/redisx"
)

// missingWorld is an account of n posts, two of them pinned, read in full,
// and the visits the tests of deleted posts make to it.
type missingWorld struct {
	*Stack
	p *fakeig.Profile
}

func startMissing(t *testing.T, n, reelsOnly int, spacing time.Duration) *missingWorld {
	t.Helper()
	sp := spec()
	sp.Profiles, sp.PostsPerProfile, sp.PostSpacing, sp.MaxComments, sp.Highlights, sp.GatedEvery = 1, n, spacing, 2, 0, 0
	w := &missingWorld{Stack: Start(t, Options{Spec: sp, Faults: fakeig.Faults{MaxPageSize: 12}})}
	w.p = w.World.Profiles()[0]
	if reelsOnly > 0 {
		if _, err := w.World.HideFromGrid(w.p.Username, reelsOnly); err != nil {
			t.Fatal(err)
		}
	}
	w.visit(t, "first read", full, map[string]int64{"posts": int64(n), "posts_missing": 0})
	if got := count(t, w.Stack, `SELECT count(*) FROM posts WHERE status = 'visible'`); got != n {
		t.Fatalf("%d posts stored, want %d", got, n)
	}
	return w
}

func (w *missingWorld) visit(t *testing.T, what string, mode commonv1.CrawlMode, want map[string]int64) {
	t.Helper()
	job := w.Crawl(t, w.p.Username, mode, w.Limits(), nil)
	c := w.Wait(t, 3*time.Minute, job)[job].Counters
	for k, n := range want {
		if c[k] != n {
			t.Errorf("%s: %s = %d, want %d (counters %v)", what, k, c[k], n, c)
		}
	}
}

func (w *missingWorld) must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// status is how a post is stored, and whether everything about it still is.
func (w *missingWorld) status(t *testing.T, x *fakeig.Post, want string) {
	t.Helper()
	var st, reason string
	var comments int
	w.must(t, w.DB.QueryRow(context.Background(), `SELECT status, coalesce(status_reason, ''),
		(SELECT count(*) FROM comments c WHERE c.media_pk = p.media_pk AND c.status = 'visible' AND c.text IS NOT NULL)
		FROM posts p WHERE media_pk = $1 AND caption IS NOT NULL`, x.PK).Scan(&st, &reason, &comments))
	if st != want || (st == "unavailable") != (reason == "not_found") || comments != len(x.Comments) {
		t.Errorf("post %d: %s (%s) with %d of its %d comments, want %s", x.PK, st, reason, comments, len(x.Comments), want)
	}
}

// at returns the account's post at place i of its grid, pinned ones left out.
func (w *missingWorld) at(i int) *fakeig.Post { return w.p.Grid()[len(w.p.Pinned)+i] }

// week puts the last read of the whole list a week back.
func (w *missingWorld) week(t *testing.T) {
	t.Helper()
	tag, err := w.DB.Exec(context.Background(), `UPDATE crawl_cursors SET last_full_at = now() - interval '169 hours'
		WHERE scope_type = 'profile_list' AND scope_id = $1`, w.p.PK)
	if err != nil || tag.RowsAffected() != 1 {
		t.Fatalf("the whole list's last read: %v %v", tag, err)
	}
}

func (w *missingWorld) loads(t *testing.T) int {
	t.Helper()
	n, err := w.Jobs.LookLoads(context.Background(), time.Now())
	w.must(t, err)
	return n
}

// A post its account's list no longer shows is marked once its own page is
// gone, and one whose page is there stays as it is.
func TestDeletedPosts(t *testing.T) {
	ctx := context.Background()
	w := startMissing(t, 45, 3, 4*time.Hour)
	none := map[string]int64{"posts_missing": 0, "posts_missing_later": 0, "page_loads": 0, "pages_fetched": 1}
	w.visit(t, "nothing deleted", incremental, none)

	deleted, hidden, empty, private := w.at(1), w.at(3), w.at(4), w.at(5)
	w.must(t, w.World.DeletePost(deleted.PK))
	w.must(t, w.World.Unlist(hidden.PK))
	w.must(t, w.World.Unlist(empty.PK))
	w.must(t, w.World.SetPostPage(empty.PK, fakeig.PageEmpty)) // looked at until it's sure
	w.must(t, w.World.Unlist(private.PK))
	w.must(t, w.World.SetPostPage(private.PK, fakeig.PagePrivate))
	w.visit(t, "four posts gone from the first page", incremental, map[string]int64{"pages_fetched": 1, "posts": 0,
		"posts_missing": 4, "posts_missing_gone": 2, "posts_missing_shown": 1, "posts_private": 1, "comment_pages": 0})
	w.status(t, deleted, "unavailable")
	w.status(t, empty, "unavailable")
	w.status(t, hidden, "visible")
	w.status(t, private, "visible")
	// One each, and three for the empty page: these tests have one exit, so
	// no second one can confirm it.
	if n := w.loads(t); n != 6 {
		t.Errorf("%d page loads taken from the day's, want 6", n)
	}
	w.visit(t, "the same, a visit later", incremental, none)

	// A reel only the reels tab shows is looked for there.
	reel := w.p.Reels()[0]
	if !reel.ReelsOnly {
		t.Fatal("the newest reel is in the grid")
	}
	w.must(t, w.World.DeletePost(reel.PK))
	w.visit(t, "a reel gone from the reels tab", incremental, map[string]int64{"posts_missing": 1, "posts_missing_gone": 1})
	w.status(t, reel, "unavailable")

	// Without the reels tab nothing is known of the reels only it shows.
	lim := w.Limits()
	lim.IncludeReels = false
	job := w.Crawl(t, w.p.Username, incremental, lim, nil)
	if c := w.Wait(t, 3*time.Minute, job)[job].Counters; c["posts_missing"] != 0 {
		t.Errorf("a visit without the reels tab looked for %d posts", c["posts_missing"])
	}

	// Older posts are found by the weekly read of the whole list, the
	// oldest one too.
	grid := w.p.Grid()
	older, oldest := grid[len(grid)-8], grid[len(grid)-1]
	w.must(t, w.World.DeletePost(older.PK))
	w.must(t, w.World.DeletePost(oldest.PK))
	w.visit(t, "between two weekly reads", incremental, none)
	w.week(t)
	w.visit(t, "weekly read", incremental, map[string]int64{"grid_full_passes": 1, "pages_fetched": 3, "posts": 0,
		"posts_missing": 2, "posts_missing_gone": 2})
	w.status(t, older, "unavailable")
	w.status(t, oldest, "unavailable")
	w.visit(t, "after the weekly read", incremental, none)

	// A list that breaks off proves nothing, however often.
	next := w.at(0)
	w.must(t, w.World.DeletePost(next.PK))
	w.must(t, w.World.SetEmptyLists(w.p.Username, -1, true))
	w.visit(t, "broken list", incremental, map[string]int64{"posts_missing": 0, "timelines_truncated": 1})
	w.must(t, w.World.SetEmptyLists(w.p.Username, 0, false))

	// The day's page loads are a limit for all visits together.
	day := redisx.KeyPrefix + "missingloads:" + time.Now().UTC().Format("20060102")
	w.must(t, w.Redis.Set(ctx, day, stage.MissingLoadsPerDay-1, time.Hour).Err())
	w.visit(t, "the day's page loads used up", incremental, map[string]int64{"posts_missing": 0, "posts_missing_later": 1, "page_loads": 0})
	w.status(t, next, "visible")
	w.must(t, w.Redis.Del(ctx, day).Err())
	w.visit(t, "the next day", incremental, map[string]int64{"posts_missing": 1, "posts_missing_gone": 1})
	w.status(t, next, "unavailable")

	if n := count(t, w.Stack, `SELECT count(*) FROM posts`); n != 45 {
		t.Errorf("%d posts stored, want all 45", n)
	}
}

// Many posts deleted at once are found over the next visits, at most
// MaxMissingPerVisit each, and with an empty list, which may be Instagram's
// doing, MaxMissingEmpty.
func TestManyPostsDeleted(t *testing.T) {
	w := startMissing(t, 40, 0, 4*time.Hour)
	for range 25 {
		w.must(t, w.World.DeletePost(w.at(2).PK))
	}
	gone := func(want int) {
		t.Helper()
		if n := count(t, w.Stack, `SELECT count(*) FROM posts WHERE status = 'unavailable' AND status_reason = 'not_found'`); n != want {
			t.Errorf("%d posts marked, want %d", n, want)
		}
	}
	w.visit(t, "25 deleted", incremental, map[string]int64{"posts_missing": stage.MaxMissingPerVisit, "posts_missing_later": 5})
	gone(20)
	w.visit(t, "the rest", incremental, map[string]int64{"posts_missing": 5, "posts_missing_later": 0})
	gone(25)
	// Posts whose page is there don't keep the visits from the others.
	left := w.p.Grid()
	slices.SortFunc(left, func(a, b *fakeig.Post) int { return b.TakenAt.Compare(a.TakenAt) })
	for i, x := range left {
		if i < stage.MaxMissingEmpty {
			w.must(t, w.World.Unlist(x.PK))
		} else {
			w.must(t, w.World.DeletePost(x.PK))
		}
	}
	w.visit(t, "an empty list", incremental, map[string]int64{"posts_missing": stage.MaxMissingEmpty, "posts_missing_shown": stage.MaxMissingEmpty})
	gone(25)
	w.visit(t, "an empty list again", incremental, map[string]int64{"posts_missing": stage.MaxMissingEmpty, "posts_missing_gone": stage.MaxMissingEmpty})
	gone(28)

	// Visits that opened pages at the same time still keep to the day's
	// limit: each load is taken from it.
	ctx := context.Background()
	day := redisx.KeyPrefix + "missingloads:" + time.Now().UTC().Format("20060102")
	w.must(t, w.Redis.Set(ctx, day, stage.MissingLoadsPerDay-2, time.Hour).Err())
	for i, want := range []bool{true, true, false, false} {
		if ok, err := w.Jobs.LookLoad(ctx, time.Now(), stage.MissingLoadsPerDay); err != nil || ok != want {
			t.Errorf("page load %d: %v %v, want %v", i, ok, err, want)
		}
	}
	if n := w.loads(t); n != stage.MissingLoadsPerDay {
		t.Errorf("%d page loads counted, want %d", n, stage.MissingLoadsPerDay)
	}
}

// The weekly read goes as far back as posts are stored and no further, and
// one that breaks off on the way compares nothing and is tried a day later.
func TestWholeListRead(t *testing.T) {
	ctx := context.Background()
	w := startMissing(t, 50, 0, 12*time.Hour)
	last := w.at(21)
	for _, table := range []string{"posts", "post_index"} {
		if _, err := w.DB.Exec(ctx, `DELETE FROM `+table+` WHERE taken_at < $1`, last.TakenAt); err != nil {
			t.Fatal(err)
		}
	}
	w.must(t, w.World.DeletePost(last.PK))
	w.must(t, w.World.DeletePost(w.at(4).PK))
	w.week(t)
	w.must(t, w.World.SetGridWall(w.p.Username, 24))
	w.visit(t, "walled on the way", incremental, map[string]int64{"grid_full_passes": 0, "timelines_truncated": 1, "posts_missing": 0})
	w.visit(t, "the next visit", incremental, map[string]int64{"grid_full_passes": 0, "timelines_truncated": 0, "pages_fetched": 1, "posts_missing": 1, "posts_missing_gone": 1})
	w.must(t, w.World.SetGridWall(w.p.Username, 0))
	if _, err := w.DB.Exec(ctx, `UPDATE crawl_cursors SET last_incremental_at = now() - interval '25 hours' WHERE scope_type = 'profile_list'`); err != nil {
		t.Fatal(err)
	}
	w.visit(t, "a day later", incremental, map[string]int64{"grid_full_passes": 1, "pages_fetched": 3, "posts": 0,
		"posts_missing": 1, "posts_missing_gone": 1})
	w.status(t, last, "unavailable")
	w.visit(t, "read for this week", incremental, map[string]int64{"grid_full_passes": 0, "pages_fetched": 1})
}

// A list that breaks off before a known post leaves a gap: the watermark is
// at its newest post by then, and the posts behind the break would look known
// to the next visits, until the weekly read.
func TestListBrokenOff(t *testing.T) {
	w := startMissing(t, 20, 0, 12*time.Hour)
	stored := func(what string, want int) {
		t.Helper()
		if n := count(t, w.Stack, `SELECT count(*) FROM posts WHERE status = 'visible'`); n != want {
			t.Fatalf("%s: %d posts stored, want %d", what, n, want)
		}
	}
	add := func(n int) {
		t.Helper()
		for range n { // photos: the reels tab shows a reel whatever the list does
			_, err := w.World.AddPhoto(w.p.Username, 0)
			w.must(t, err)
		}
	}
	add(30) // the first page has 12 posts, two of them pinned
	w.must(t, w.World.SetGridWall(w.p.Username, 12))
	w.visit(t, "walled before a known post", incremental, map[string]int64{"posts": 10, "timelines_truncated": 1, "grid_gaps": 1})
	stored("walled", 30)
	// Still walled: what is new on the first page is read, and the gap stays
	// where it began.
	add(1)
	w.visit(t, "walled again", incremental, map[string]int64{"posts": 1, "timelines_truncated": 1, "grid_gaps": 0, "grid_gaps_closed": 0})
	w.must(t, w.World.SetGridWall(w.p.Username, 0))
	w.visit(t, "read on", incremental, map[string]int64{"posts": 20, "posts_late": 20, "pages_fetched": 3, "grid_gaps_closed": 1})
	stored("read on", 51)
	w.visit(t, "closed", incremental, map[string]int64{"posts": 0, "pages_fetched": 1, "grid_gaps_closed": 0})

	// A gap nobody could close in a day is left to the weekly read.
	add(30)
	w.must(t, w.World.SetGridWall(w.p.Username, 12))
	w.visit(t, "walled another day", incremental, map[string]int64{"posts": 10, "grid_gaps": 1})
	if _, err := w.DB.Exec(context.Background(), `UPDATE crawl_cursors SET last_incremental_at = now() - interval '25 hours' WHERE scope_type = 'profile_gap'`); err != nil {
		t.Fatal(err)
	}
	w.visit(t, "a day later", incremental, map[string]int64{"posts": 0, "pages_fetched": 1, "timelines_truncated": 0})
	w.must(t, w.World.SetGridWall(w.p.Username, 0))
	w.week(t)
	w.visit(t, "the weekly read", incremental, map[string]int64{"posts": 20, "grid_full_passes": 1, "grid_gaps_closed": 1})
	stored("the weekly read", 81)
}

// A post the visit reads anyway, a refresh or a re-read, isn't looked for
// beside it when the list doesn't show it.
func TestMissingAndRefreshed(t *testing.T) {
	ctx := context.Background()
	w := startMissing(t, 20, 0, 4*time.Hour)
	x := w.at(3)
	w.must(t, w.World.DeletePost(x.PK))
	j, _, err := w.Dispatch.Create(ctx, dispatch.Request{Kind: dispatch.KindScheduled, Lane: igstaskv1.Lane_LANE_P1, Mode: "incremental",
		ProfileRef: "u:" + w.p.Username, Limits: w.Limits(), Posts: []dispatch.PostRoot{{Scope: &igstaskv1.PostScope{MediaPk: x.PK,
			Shortcode: x.Code, OwnerPk: w.p.PK, TakenAt: timestamppb.New(x.TakenAt), Permalink: w.Cfg.IG.BaseURL + "/p/" + x.Code + "/"}}}})
	w.must(t, err)
	if free, err := w.Jobs.Unnoted(ctx, "another visit", []int64{x.PK}); err != nil || len(free) != 0 {
		t.Errorf("the refreshed post isn't noted: %v %v", free, err)
	}
	c := w.Wait(t, 3*time.Minute, j.ID.String())[j.ID.String()].Counters
	if c["posts_missing"] != 0 || c["posts_unavailable"] != 1 || w.loads(t) != 0 {
		t.Errorf("counters %v and %d page loads for missing posts, want the refresh alone", c, w.loads(t))
	}
	w.status(t, x, "unavailable")
}
