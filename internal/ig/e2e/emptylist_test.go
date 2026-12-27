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

// An account whose list of posts comes back empty is asked for once more
// through another exit before that counts:
//   - one empty answer costs nothing: every post is read;
//   - so does one with an error beside it;
//   - the same answer from two exits ends the list, as "empty", or, with
//     the error, as cut short, which leaves the job partial;
//   - and once the list shows its posts, the next scheduled visit reads
//     them all: no new first read is needed.
func TestEmptyListIsAskedAgain(t *testing.T) {
	for _, tc := range []struct {
		name      string
		empty     int // answers that come back empty; -1: all
		withError bool
		status    string
		reason    string
		looks     int64 // requests for the list's start
	}{
		{"once", 1, false, "completed", "end", 2},
		{"once with an error", 1, true, "completed", "end", 2},
		{"always", -1, false, "completed", "empty", 2},
		{"always with an error", -1, true, "partial", "error", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := Start(t, Options{Spec: spec(), Exits: 3})
			s.StartScheduler()
			ctx := context.Background()
			p := s.World.Profiles()[2]
			if err := s.World.SetEmptyLists(p.Username, tc.empty, tc.withError); err != nil {
				t.Fatal(err)
			}
			var reg struct {
				BackfillJob *dispatch.Job `json:"backfill_job"`
			}
			if code := s.Do(t, s.Key(t, api.ScopeProfilesWrite, httpapi.ScopeDataRead), "POST", "/v1/profiles",
				map[string]any{"profile": p.Username}, &reg); code != http.StatusCreated {
				t.Fatalf("register: %d", code)
			}
			job := reg.BackfillJob.ID.String()
			if st := s.WaitStatus(t, job, 2*time.Minute); st != tc.status {
				t.Fatalf("backfill %s, want %s", st, tc.status)
			}
			check := func(reason string, wantPosts bool) {
				t.Helper()
				var got string
				var posts, newest int
				if err := s.DB.QueryRow(ctx, `SELECT coalesce(truncated_reason, ''), count(newest_seen_at) OVER () FROM crawl_cursors
					WHERE scope_type = 'profile_grid' AND scope_id = $1`, p.PK).Scan(&got, &newest); err != nil {
					t.Fatal(err)
				}
				if got != reason || (newest == 1) != wantPosts {
					t.Errorf("the list ended as %q (posts seen: %v), want %q (%v)", got, newest == 1, reason, wantPosts)
				}
				for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(100 * time.Millisecond) {
					if err := s.DB.QueryRow(ctx, `SELECT count(*) FROM posts WHERE owner_pk = $1 AND highlight_id IS NULL`, p.PK).Scan(&posts); err != nil {
						t.Fatal(err)
					}
					if (posts > 0) == wantPosts || time.Now().After(deadline) {
						break
					}
				}
				if (posts > 0) != wantPosts {
					t.Errorf("%d posts stored", posts)
				}
			}
			check(tc.reason, tc.empty > 0)
			if n := s.Fake.QueryCount(gridFirstQuery); n != tc.looks {
				t.Errorf("the list was asked for %d times, want %d", n, tc.looks)
			}
			if tc.empty > 0 {
				return
			}
			if err := s.World.SetEmptyLists(p.Username, 0, false); err != nil {
				t.Fatal(err)
			}
			visit(t, s)
			check("end", true)
		})
	}
}

// A list that is empty whenever more is asked for than a browser asks for is
// read to its end in the browser's page size, over several segments, and so
// are the account's reels.
func TestEmptyListIsReadInSmallPages(t *testing.T) {
	s := Start(t, Options{Spec: spec(), Exits: 3})
	s.StartScheduler()
	p := s.World.Profiles()[2]
	if err := s.World.SetEmptyAbove(p.Username, 12); err != nil {
		t.Fatal(err)
	}
	var reg struct {
		BackfillJob *dispatch.Job `json:"backfill_job"`
	}
	if code := s.Do(t, s.Key(t, api.ScopeProfilesWrite, httpapi.ScopeDataRead), "POST", "/v1/profiles",
		map[string]any{"profile": p.Username}, &reg); code != http.StatusCreated {
		t.Fatalf("register: %d", code)
	}
	job := reg.BackfillJob.ID.String()
	if st := s.WaitStatus(t, job, 2*time.Minute); st != "completed" {
		t.Fatalf("backfill %s", st)
	}
	var posts, reels int
	if err := s.DB.QueryRow(context.Background(), `SELECT (counters->>'posts')::int, (counters->>'reels')::int FROM jobs WHERE job_id = $1`, job).
		Scan(&posts, &reels); err != nil {
		t.Fatal(err)
	}
	if posts != len(p.Grid()) || posts <= 2*12 || reels != len(p.Reels()) || reels == 0 {
		t.Errorf("%d posts and %d reels read, want %d and %d", posts, reels, len(p.Grid()), len(p.Reels()))
	}
	if n := s.Fake.QueryCount(gridFirstQuery); n != 2 {
		t.Errorf("the list was asked for %d times, want 2", n)
	}
}

const gridFirstQuery = "PolarisLoggedOutDesktopWWWProfilePostsTabContentQuery"
