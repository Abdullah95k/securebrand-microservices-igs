package e2e

import (
	"context"
	"testing"
	"time"

	commonv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/common/v1"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/fakeig"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/redisx"
)

// A post's upload can begin before the newest known post's and end after
// it: it stands above that one in the list and looks older. A scheduled
// visit reads it, and the new posts below it, once.
func TestPostPublishedLate(t *testing.T) {
	sp := spec()
	sp.Profiles, sp.PostsPerProfile, sp.PostSpacing, sp.MaxComments, sp.Highlights, sp.GatedEvery = 1, 30, 4*time.Hour, 3, 0, 0
	s := Start(t, Options{Spec: sp, Faults: fakeig.Faults{MaxPageSize: 12}})
	lim := s.Limits()
	p := s.World.Profiles()[0]
	pinned := len(p.Pinned)

	visit := func(what string, mode commonv1.CrawlMode, posts, late, pages int64) {
		t.Helper()
		job := s.Crawl(t, p.Username, mode, lim, nil)
		c := s.Wait(t, 3*time.Minute, job)[job].Counters
		if c["posts"] != posts || c["posts_late"] != late {
			t.Errorf("%s: %d posts started, %d of them late, want %d and %d (counters %v)", what, c["posts"], c["posts_late"], posts, late, c)
		}
		if pages > 0 && c["pages_fetched"] != pages {
			t.Errorf("%s: %d pages of the list read, want %d", what, c["pages_fetched"], pages)
		}
	}
	photo := func(early time.Duration) *fakeig.Post {
		t.Helper()
		x, err := s.World.AddPhoto(p.Username, early)
		if err != nil {
			t.Fatal(err)
		}
		return x
	}
	visit("first read", full, 30, 0, 0)
	visit("nothing new", incremental, 0, 0, 1)

	// Among the first three it passes for a pinned post.
	photo(6 * time.Hour)
	visit("a late post first in the list", incremental, 1, 1, 1)

	// Further down it was taken for the newest known post, where the visit
	// stopped: the one below it was lost once the next visit knew a newer.
	// (The reels tab would bring a reel back, but not a photo.)
	photo(0)
	photo(7 * time.Hour)
	if _, err := s.World.AddPosts(p.Username, 3, time.Hour); err != nil {
		t.Fatal(err)
	}
	visit("a late post with new ones around it", incremental, 5, 1, 1)
	visit("all known again", incremental, 0, 0, 1)

	// Stored posts are known without the note of who started them, which
	// lasts six days and which posts read before it was kept don't have.
	keys, err := s.Redis.Keys(context.Background(), redisx.KeyPrefix+"started:*").Result()
	if err != nil || len(keys) == 0 {
		t.Fatalf("%d posts noted as started (%v)", len(keys), err)
	}
	if err := s.Redis.Del(context.Background(), keys...).Err(); err != nil {
		t.Fatal(err)
	}
	visit("known without the notes", incremental, 0, 0, 1)

	// One whose page shows nothing isn't started by every visit.
	gone := photo(6 * time.Hour)
	if err := s.World.SetPostPage(gone.PK, fakeig.PageEmpty); err != nil {
		t.Fatal(err)
	}
	visit("a late post without a page", incremental, 1, 1, 1)
	visit("the same, a visit later", incremental, 0, 0, 1)

	want := len(p.Posts) - 1
	n := -1
	for deadline := time.Now().Add(20 * time.Second); n != want && time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		n = count(t, s, `SELECT count(*) FROM posts WHERE status = 'visible'`)
	}
	if n != want {
		t.Errorf("%d posts stored, want %d", n, want)
	}
	for _, x := range p.Posts {
		var at time.Time
		err := s.DB.QueryRow(context.Background(), `SELECT taken_at FROM posts WHERE media_pk = $1`, x.PK).Scan(&at)
		if (err != nil) != (x == gone) || err == nil && !at.Equal(x.TakenAt) {
			t.Errorf("post %d of %s: stored with %s (%v)", x.PK, x.TakenAt, at, err)
		}
	}
	if n := count(t, s, `SELECT count(*) FROM posts WHERE is_pinned`); n != pinned {
		t.Errorf("%d posts stored as pinned, want %d", n, pinned)
	}
}
