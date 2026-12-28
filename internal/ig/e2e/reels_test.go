package e2e

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"testing"
	"time"

	commonv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/common/v1"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/fakeig"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/httpapi"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/api"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/dispatch"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/stage"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/redisx"
)

// A scheduled run reads the reels tab only ig.schedule.reels_window back.
// Once a profile's last full pass is ig.schedule.reels_full_every old, a
// scheduled run reads the tab back to the age limit again, so older reels'
// counts stay current too. A full run always reads it all.
func TestReelsWindow(t *testing.T) {
	s := Start(t, Options{Spec: spec(), Faults: fakeig.Faults{MaxPageSize: 12}})
	ctx := context.Background()
	lim := s.Limits()
	p := s.World.Profiles()[0]
	window := s.Cfg.IG.Schedule.ReelsWindow
	if window <= 0 || s.Cfg.IG.Schedule.ReelsFullEvery <= 0 {
		t.Fatalf("reels_window %s, reels_full_every %s: the defaults should set both", window, s.Cfg.IG.Schedule.ReelsFullEvery)
	}

	// A reel inside the window and one outside it (but inside the age
	// limit), each showing its counts and not pinned: the scheduled grid
	// never reads either again, so only the reels tab changes their likes.
	now := time.Now()
	var recent, old *fakeig.Post
	inWindow := 0
	for _, x := range p.Reels() {
		if x.TakenAt.After(now.Add(-window)) {
			inWindow++
		}
		if x.LikesHidden || x.Gated || slices.Contains(p.Pinned, x) {
			continue
		}
		switch {
		case recent == nil && x.TakenAt.After(now.Add(-window+time.Hour)):
			recent = x
		case old == nil && x.TakenAt.Before(now.Add(-window-24*time.Hour)):
			old = x
		}
	}
	if recent == nil || old == nil {
		t.Fatalf("the world has no reel inside (%v) or outside (%v) the %s window", recent != nil, old != nil, window)
	}
	all := len(p.Reels())

	job := s.Crawl(t, p.Username, full, lim, nil)
	st := s.Wait(t, 3*time.Minute, job)
	if got := st[job].Counters["reels_full_passes"]; got != 1 {
		t.Errorf("full run: %d full reels passes, want 1 (counters %v)", got, st[job].Counters)
	}
	if got := st[job].Counters["reels"]; got != int64(all) {
		t.Errorf("full run read %d reels, want all %d", got, all)
	}
	if got := st[job].Counters["posts_from_reels"]; got != 0 {
		t.Errorf("full run started %d reels again that the grid had started", got)
	}
	lastFull := reelsCursor(t, s, p.PK, "last_full_at")
	if lastFull.IsZero() {
		t.Fatal("full run: no last_full_at for the profile's reels")
	}

	// A scheduled run within the week: the window only.
	setLikes(t, s, recent.PK, 11111)
	setLikes(t, s, old.PK, 22222)
	job = s.Crawl(t, p.Username, incremental, lim, nil)
	st = s.Wait(t, 3*time.Minute, job)
	c := st[job].Counters
	if c["reels_full_passes"] != 0 {
		t.Errorf("scheduled run inside the week made a full pass (counters %v)", c)
	}
	if c["reels"] < int64(inWindow-1) || c["reels"] > int64(inWindow+1) || c["reels"] >= int64(all) {
		t.Errorf("scheduled run read %d reels, want the %d in the window (of %d)", c["reels"], inWindow, all)
	}
	if got := likes(t, s, recent.PK); got != 11111 {
		t.Errorf("reel inside the window: likes %d, want 11111", got)
	}
	if got := likes(t, s, old.PK); got == 22222 {
		t.Error("reel outside the window was read on a windowed run")
	}
	if reelsCursor(t, s, p.PK, "last_incremental_at").IsZero() {
		t.Error("scheduled run: no last_incremental_at for the profile's reels")
	}
	if !reelsCursor(t, s, p.PK, "last_full_at").Equal(lastFull) {
		t.Error("a windowed run moved last_full_at")
	}

	// A week after the last full pass, the scheduled run reads it all.
	if _, err := s.DB.Exec(ctx, `UPDATE crawl_cursors SET last_full_at = now() - make_interval(secs => $2)
		WHERE scope_type = 'profile_reels' AND scope_id = $1`, p.PK, (s.Cfg.IG.Schedule.ReelsFullEvery + time.Hour).Seconds()); err != nil {
		t.Fatal(err)
	}
	job = s.Crawl(t, p.Username, incremental, lim, nil)
	st = s.Wait(t, 3*time.Minute, job)
	c = st[job].Counters
	if c["reels_full_passes"] != 1 || c["reels"] != int64(all) {
		t.Errorf("scheduled run a week on: %d full passes and %d reels, want 1 and %d (counters %v)", c["reels_full_passes"], c["reels"], all, c)
	}
	if got := likes(t, s, old.PK); got != 22222 {
		t.Errorf("reel outside the window after the weekly full pass: likes %d, want 22222", got)
	}
	if at := reelsCursor(t, s, p.PK, "last_full_at"); !at.After(lastFull) {
		t.Errorf("weekly full pass: last_full_at %s, want after %s", at, lastFull)
	}
}

func setLikes(t *testing.T, s *Stack, pk, n int64) {
	t.Helper()
	if err := s.World.SetLikes(pk, n); err != nil {
		t.Fatal(err)
	}
}

func likes(t *testing.T, s *Stack, pk int64) int64 {
	t.Helper()
	var n int64
	if err := s.DB.QueryRow(context.Background(), `SELECT coalesce(like_count, -1) FROM posts WHERE media_pk = $1`, pk).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// reelsCursor reads a time column of the profile's reels cursor; zero when
// unset.
func reelsCursor(t *testing.T, s *Stack, pk int64, col string) time.Time {
	t.Helper()
	var at *time.Time
	err := s.DB.QueryRow(context.Background(), `SELECT `+col+` FROM crawl_cursors
		WHERE scope_type = 'profile_reels' AND scope_id = $1`, pk).Scan(&at)
	if err != nil || at == nil {
		return time.Time{}
	}
	return *at
}

// Reels that only the reels tab shows are read like any other post, at most
// stage.MaxReelsStarted a visit: page, comments and refreshes. The next
// visits take the rest; one whose page can't be read waits for a later full
// pass; and the grid's own reels are read once, from the grid.
func TestReelsOutsideTheGrid(t *testing.T) {
	const hidden = 25
	sp := spec()
	sp.Profiles, sp.PostsPerProfile, sp.PostSpacing, sp.MaxComments, sp.Highlights, sp.GatedEvery = 1, 110, 4*time.Hour, 6, 0, 0
	s := Start(t, Options{Spec: sp})
	lim := s.Limits()
	p := s.World.Profiles()[0]
	reels, err := s.World.HideFromGrid(p.Username, hidden)
	if err != nil {
		t.Fatal(err)
	}
	if len(reels) != hidden || len(p.Reels()) < hidden+5 {
		t.Fatalf("the world has %d reels, %d of them hidden from the grid", len(p.Reels()), len(reels))
	}
	gone := reels[2]
	if err := s.World.SetPostPage(gone.PK, fakeig.PageEmpty); err != nil {
		t.Fatal(err)
	}
	// read crawls the profile and checks how many reels it started.
	read := func(what string, mode commonv1.CrawlMode, want int64) {
		t.Helper()
		job := s.Crawl(t, p.Username, mode, lim, nil)
		if c := s.Wait(t, 3*time.Minute, job)[job].Counters; c["posts_from_reels"] != want {
			t.Errorf("%s: %d reels started from the reels tab, want %d (counters %v)", what, c["posts_from_reels"], want, c)
		}
	}
	stored := func(want int) {
		t.Helper()
		n := -1
		for deadline := time.Now().Add(20 * time.Second); n != want; time.Sleep(50 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("%d posts stored as found in the reels tab, want %d", n, want)
			}
			n = count(t, s, `SELECT count(*) FROM posts WHERE discovered_via = 'reels'`)
		}
	}

	read("first visit", full, stage.MaxReelsStarted)
	stored(stage.MaxReelsStarted - 1)
	if !reelsCursor(t, s, p.PK, "last_full_at").IsZero() {
		t.Error("the tab counts as read in full though reels were left over")
	}
	read("second visit", incremental, hidden-stage.MaxReelsStarted)
	stored(hidden - 1)
	if reelsCursor(t, s, p.PK, "last_full_at").IsZero() {
		t.Error("the tab doesn't count as read in full though every reel was started")
	}
	read("third visit, the whole tab", full, 0)

	for _, x := range reels {
		if x == gone {
			if n := count(t, s, `SELECT count(*) FROM posts WHERE media_pk = $1`, x.PK); n != 0 {
				t.Error("a reel whose page shows nothing was stored")
			}
			continue
		}
		comments(t, s, x.PK, len(x.Comments))
		if n := count(t, s, `SELECT count(*) FROM posts WHERE media_pk = $1 AND taken_at = $2 AND product_type = 'clips' AND status = 'visible'`, x.PK, x.TakenAt); n != 1 {
			t.Errorf("reel %d isn't stored as a visible reel of its own time", x.PK)
		}
	}
	if n := count(t, s, `SELECT count(*) FROM posts WHERE discovered_via = 'grid'`); n != len(p.Grid()) {
		t.Errorf("%d posts stored as the grid's, want %d", n, len(p.Grid()))
	}
	checkOneTime(t, s)

	// The page is back, and the week after which it is tried again is over.
	if err := s.World.SetPostPage(gone.PK, ""); err != nil {
		t.Fatal(err)
	}
	if n, err := s.Redis.Del(context.Background(), fmt.Sprintf("%sstarted:%d", redisx.KeyPrefix, gone.PK)).Result(); err != nil || n != 1 {
		t.Fatalf("the reel wasn't noted as started (%d, %v)", n, err)
	}
	read("a week later", full, 1)
	stored(hidden)
	comments(t, s, gone.PK, len(gone.Comments))
}

// An account whose grid comes back empty has its reels read from the reels
// tab; a scheduled refresh reads them again and they stay the reels tab's.
func TestReelsOfAnAccountWithoutAGrid(t *testing.T) {
	sp := spec()
	sp.Profiles, sp.PostsPerProfile, sp.Highlights, sp.GatedEvery = 1, 12, 0, 0
	s := Start(t, Options{Spec: sp, Exits: 3})
	s.StartScheduler()
	p := s.World.Profiles()[0]
	if err := s.World.SetEmptyLists(p.Username, 2, false); err != nil {
		t.Fatal(err)
	}
	var reg struct {
		BackfillJob *dispatch.Job `json:"backfill_job"`
	}
	if code := s.Do(t, s.Key(t, api.ScopeProfilesWrite, httpapi.ScopeDataRead), "POST", "/v1/profiles",
		map[string]any{"profile": p.Username}, &reg); code != http.StatusCreated {
		t.Fatalf("register: %d", code)
	}
	if st := s.WaitStatus(t, reg.BackfillJob.ID.String(), 2*time.Minute); st != "completed" {
		t.Fatalf("backfill %s", st)
	}
	reel := p.Reels()[0]
	for _, x := range p.Reels() {
		comments(t, s, x.PK, len(x.Comments))
	}
	want := len(p.Reels())
	if all, reels := count(t, s, `SELECT count(*) FROM posts`), count(t, s, `SELECT count(*) FROM posts WHERE discovered_via = 'reels'`); all != want || reels != want {
		t.Errorf("%d posts stored, %d of them as the reels tab's, want the %d reels", all, reels, want)
	}

	// The reel's refresh: its new comments are read, and it stays what it is.
	if err := s.World.SetEmptyLists(p.Username, -1, false); err != nil {
		t.Fatal(err)
	}
	before := len(reel.Comments)
	if err := s.World.AddComments(reel.PK, 3); err != nil {
		t.Fatal(err)
	}
	if _, err := s.DB.Exec(context.Background(), `UPDATE post_refresh SET next_refresh_at = now()`); err != nil {
		t.Fatal(err)
	}
	visit(t, s)
	comments(t, s, reel.PK, before+3)
	if n := count(t, s, `SELECT count(*) FROM posts WHERE discovered_via = 'reels'`); n != want {
		t.Errorf("%d posts are the reels tab's after a refresh, want %d", n, want)
	}
}
