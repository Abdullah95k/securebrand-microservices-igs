package e2e

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"
	"google.golang.org/protobuf/proto"

	igv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/ig/v1"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/fakeig"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/httpapi"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/api"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/dispatch"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/topics"
)

// Post pages without their post:
//   - one that says there is no such post, on two exits, ends the post as
//     unavailable (not_found) without failing the job; it is published
//     once, with its stored type, however often it is refreshed, and is
//     visible again once its page is back;
//   - so does Instagram's error page, seen again later on another exit;
//   - a private account's page makes it unavailable (private), at one look;
//   - one of another shape is drift, counted once for its post however
//     often it is tried, and its page is kept with the failures.
func TestUnreadablePosts(t *testing.T) {
	s := Start(t, Options{Spec: spec(), Exits: 3, RawCapture: true})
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
	var reel, other int64
	if err := s.DB.QueryRow(ctx, `SELECT r.media_pk FROM post_refresh r JOIN posts p ON p.media_pk = r.media_pk
		WHERE p.product_type = 'clips' ORDER BY r.taken_at DESC LIMIT 1`).Scan(&reel); err != nil {
		t.Fatal(err)
	}
	if err := s.DB.QueryRow(ctx, `SELECT media_pk FROM post_refresh WHERE media_pk <> $1 ORDER BY taken_at DESC LIMIT 1`, reel).
		Scan(&other); err != nil {
		t.Fatal(err)
	}
	due := func(pk int64) {
		t.Helper()
		if _, err := s.DB.Exec(ctx, `UPDATE post_refresh SET next_refresh_at = CASE WHEN media_pk = $1 THEN now()
			ELSE now() + interval '1 day' END`, pk); err != nil {
			t.Fatal(err)
		}
	}
	page := func(pk int64, page string) {
		t.Helper()
		if err := s.World.SetPostPage(pk, page); err != nil {
			t.Fatal(err)
		}
	}
	status := func(want, reason string) {
		t.Helper()
		var st, why string
		for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(100 * time.Millisecond) {
			if err := s.DB.QueryRow(ctx, `SELECT status, coalesce(status_reason, '') FROM posts WHERE media_pk = $1`, reel).
				Scan(&st, &why); err != nil {
				t.Fatal(err)
			}
			if st == want && why == reason {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("reel %s (%s), want %s (%s)", st, why, want, reason)
			}
		}
	}
	parsed := func(outcome string) float64 {
		v, _, _ := sample("igs_parse_total", map[string]string{"query": "post", "outcome": outcome})
		return v
	}
	held := func(what string) float64 {
		v, _, _ := sample("igs_post_page_unread_total", map[string]string{"held": what})
		return v
	}
	drift, retries, gone, empty, noPost := parsed("drift"), parsed("drift_retry"), parsed("gone"), held("empty"), held("no_post")
	private, notAvailable, heldPrivate := parsed("private"), held("not_available"), held("private")

	// Gone: two refreshes find it so (visit wants each job completed).
	page(reel, fakeig.PageEmpty)
	for range 2 {
		due(reel)
		visit(t, s)
		status("unavailable", "not_found")
	}
	if d, g, e := parsed("drift")-drift, parsed("gone")-gone, held("empty")-empty; d != 0 || g != 2 || e != 1 {
		t.Errorf("a gone post: %v drift, %v gone, %v empty; want 0, 2 (one a refresh), 1", d, g, e)
	}

	// Back again.
	page(reel, "")
	due(reel)
	visit(t, s)
	status("visible", "")

	// Instagram's error page: gone at the second look, which a later try
	// takes; the next refresh needs one look and publishes nothing.
	loads := func() float64 {
		v, _, _ := sample("igs_tasks_total", map[string]string{"stage": "post", "outcome": "retry"})
		return v
	}
	tries := loads()
	page(reel, fakeig.PageNotAvailable)
	for range 2 {
		due(reel)
		visit(t, s)
		status("unavailable", "not_found")
	}
	if d, g, n, r := parsed("drift")-drift, parsed("gone")-gone, held("not_available")-notAvailable, loads()-tries; d != 0 || g != 4 || n != 1 || r != 1 {
		t.Errorf("an error page: %v drift, %v gone, %v not_available, %v retries; want 0, 4 (2 from before), 1, 1", d, g, n, r)
	}

	// The account went private: one look, and one more event for the new
	// reason.
	page(reel, fakeig.PagePrivate)
	for range 2 {
		due(reel)
		visit(t, s)
		status("unavailable", "private")
	}
	if d, p, n, r := parsed("drift")-drift, parsed("private")-private, held("private")-heldPrivate, loads()-tries; d != 0 || p != 2 || n != 1 || r != 1 {
		t.Errorf("a private post: %v drift, %v private, %v held, %v retries; want 0, 2, 1, 1 (from before)", d, p, n, r)
	}
	events := map[string]int{}
	for _, r := range s.ReadTopic(t, topics.Post, 2*time.Second) {
		var m igv1.Post
		if err := proto.Unmarshal(r.Value, &m); err != nil {
			t.Fatal(err)
		}
		if m.MediaPk != reel || m.Status != igv1.PostStatus_POST_STATUS_UNAVAILABLE {
			continue
		}
		events[m.StatusReason]++
		if m.ProductType != "clips" || !strings.Contains(m.Permalink, "/reel/") {
			t.Errorf("gone reel published as %q, %q, %q", m.StatusReason, m.ProductType, m.Permalink)
		}
	}
	if len(events) != 2 || events["not_found"] != 2 || events["private"] != 1 {
		t.Errorf("published %v; want not_found twice (gone twice, with a visible time between) and private once", events)
	}

	// Back again.
	page(reel, "")
	due(reel)
	visit(t, s)
	status("visible", "")

	// Another shape: drift, tried 5 times, counted once.
	page(other, fakeig.PageReshaped)
	due(other)
	job := startVisit(t, s)
	if st := s.WaitStatus(t, job, 2*time.Minute); st != "failed" && st != "partial" {
		t.Errorf("a job with an unreadable post: %s, want failed (nothing else read) or partial", st)
	}
	if d, r, n := parsed("drift")-drift, parsed("drift_retry")-retries, held("no_post")-noPost; d != 1 || r != 4 || n != 1 {
		t.Errorf("an unreadable post: %v drift, %v retries, %v no_post; want 1, 4, 1", d, r, n)
	}
	s.stop("crawler") // the sink flushes on stop
	pages := 0
	for obj := range s.S3.ListObjects(ctx, s.Cfg.S3.RawBucket, minio.ListObjectsOptions{Prefix: s.Cfg.S3.RawKeepPrefix + "post_page/", Recursive: true}) {
		if obj.Err != nil {
			t.Fatal(obj.Err)
		}
		pages++
	}
	if pages != 1 {
		t.Errorf("%d objects of unreadable post pages kept, want 1", pages)
	}
}
