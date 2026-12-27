package e2e

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/abdullah95k/securebrand-microservices-igs/internal/httpapi"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/api"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/dispatch"
)

// visit makes the only scheduled profile due and waits for its run.
func visit(t *testing.T, s *Stack) {
	t.Helper()
	if st := s.WaitStatus(t, startVisit(t, s), 2*time.Minute); st != "completed" {
		t.Fatalf("scheduled run %s", st)
	}
}

// startVisit makes the only scheduled profile due and returns its run's job.
func startVisit(t *testing.T, s *Stack) string {
	t.Helper()
	ctx := context.Background()
	var last, job string
	if err := s.DB.QueryRow(ctx, `UPDATE profile_schedule SET next_run_at = now() RETURNING last_job_id::text`).Scan(&last); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(30 * time.Second); job == "" || job == last; time.Sleep(50 * time.Millisecond) {
		_ = s.DB.QueryRow(ctx, `SELECT coalesce(last_job_id::text, '') FROM profile_schedule`).Scan(&job)
		if time.Now().After(deadline) {
			t.Fatal("the planner started no scheduled run")
		}
	}
	return job
}

// The reels tab shows a reel's new comment count on every visit, before the
// reel's own comments are read again. That must not make the new comments
// look read: the next refresh collects them.
func TestReelCommentsAfterItsCountGrew(t *testing.T) {
	s := Start(t, Options{Spec: spec()})
	s.StartScheduler()
	ctx := context.Background()
	p := s.World.Profiles()[2]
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
	var reel, before int64
	if err := s.DB.QueryRow(ctx, `SELECT r.media_pk, p.comment_count FROM post_refresh r JOIN posts p ON p.media_pk = r.media_pk
		WHERE p.comment_count > 0 AND p.product_type = 'clips' ORDER BY r.taken_at DESC LIMIT 1`).Scan(&reel, &before); err != nil {
		t.Fatal(err)
	}
	stored := count(t, s, `SELECT count(*) FROM comments WHERE media_pk = $1`, reel)
	if err := s.World.AddComments(reel, 3); err != nil {
		t.Fatal(err)
	}
	visit(t, s) // the reel isn't due: only the reels tab shows it
	for deadline := time.Now().Add(20 * time.Second); count(t, s, `SELECT comment_count FROM posts WHERE media_pk = $1`, reel) <= int(before); time.Sleep(50 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the reels tab did not update the reel's comment count")
		}
	}
	if n := count(t, s, `SELECT count(*) FROM comments WHERE media_pk = $1`, reel); n != stored {
		t.Fatalf("%d comments stored before the refresh, want %d", n, stored)
	}
	if _, err := s.DB.Exec(ctx, `UPDATE post_refresh SET next_refresh_at = now() WHERE media_pk = $1`, reel); err != nil {
		t.Fatal(err)
	}
	visit(t, s)
	comments(t, s, reel, stored+3)

	// On the hot tier a new post's comments are read again at each check
	// that finds more of them, and only then.
	if _, err := dispatch.SetPlacement(ctx, s.DB, s.Cfg, []string{"u:" + p.Username}, dispatch.Placement{Tier: dispatch.TierHot, Interval: time.Hour}); err != nil {
		t.Fatal(err)
	}
	posts, err := s.World.AddPosts(p.Username, 1, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	fresh := posts[0]
	visit(t, s)
	n := len(fresh.Comments)
	comments(t, s, fresh.PK, n)
	for range 2 {
		n += 2
		if err := s.World.AddComments(fresh.PK, 2); err != nil {
			t.Fatal(err)
		}
		visit(t, s)
		comments(t, s, fresh.PK, n)
	}
	visit(t, s)
	if u := count(t, s, `SELECT coalesce((counters->>'posts_unchanged')::int, 0) FROM jobs ORDER BY created_at DESC LIMIT 1`); u == 0 {
		t.Error("a check without new comments read them again")
	}
	checkOneTime(t, s)
}

// comments waits until want of a post's comments are stored.
func comments(t *testing.T, s *Stack, post int64, want int) {
	t.Helper()
	n := -1
	for deadline := time.Now().Add(10 * time.Second); n != want; time.Sleep(50 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("%d comments of post %d stored, want %d", n, post, want)
		}
		n = count(t, s, `SELECT count(*) FROM comments WHERE media_pk = $1`, post)
	}
}
