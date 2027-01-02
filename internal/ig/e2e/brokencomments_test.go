package e2e

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/abdullah95k/securebrand-microservices-igs/internal/fakeig"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/httpapi"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/api"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/dispatch"
)

// A list of comments that comes back without them isn't taken for its end:
//   - a page that counts comments and holds none has them read by query;
//   - an answer with an error beside an empty list is asked for once more
//     through another exit, and every comment is read;
//   - the same answer from two exits ends the read as cut short: the post is
//     truncated, not complete, and what was read before stays.
func TestBrokenComments(t *testing.T) {
	s := Start(t, Options{Spec: spec(), Exits: 3})
	s.StartScheduler()
	ctx := context.Background()
	p := s.World.Profiles()[2]
	var long []*fakeig.Post
	for _, x := range p.Posts {
		if len(x.Comments) > fakeig.CommentPageSize+2 && !x.Gated {
			long = append(long, x)
		}
	}
	if len(long) < 4 {
		t.Fatalf("%d posts with more than a page of comments", len(long))
	}
	cases := []struct {
		name      string
		left      int
		withError bool
		inPage    bool
		state     string
		all       bool
	}{
		{"none in the page", 0, false, true, "complete", true},
		{"none in the page, and an error once", 1, true, true, "complete", true},
		{"an error once behind the page", 1, true, false, "complete", true},
		{"an error each time", -1, true, false, "truncated", false},
	}
	for i, tc := range cases {
		if err := s.World.SetBrokenComments(long[i].PK, tc.left, 0, tc.withError, tc.inPage); err != nil {
			t.Fatal(err)
		}
	}
	var reg struct {
		BackfillJob *dispatch.Job `json:"backfill_job"`
	}
	if code := s.Do(t, s.Key(t, api.ScopeProfilesWrite, httpapi.ScopeDataRead), "POST", "/v1/profiles",
		map[string]any{"profile": p.Username}, &reg); code != http.StatusCreated {
		t.Fatalf("register: %d", code)
	}
	if st := s.WaitStatus(t, reg.BackfillJob.ID.String(), 2*time.Minute); st != "partial" {
		t.Errorf("backfill %s, want partial: one post's comments are cut short", st)
	}
	for i, tc := range cases {
		want := len(long[i].Comments)
		if !tc.all {
			want = fakeig.CommentPageSize
		}
		var state string
		var stored int
		for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(100 * time.Millisecond) {
			if err := s.DB.QueryRow(ctx, `SELECT comments_state, (SELECT count(*) FROM comments c WHERE c.media_pk = p.media_pk)
				FROM posts p WHERE media_pk = $1`, long[i].PK).Scan(&state, &stored); err != nil {
				t.Fatal(err)
			}
			if (state == tc.state && stored == want) || time.Now().After(deadline) {
				break
			}
		}
		if state != tc.state || stored != want {
			t.Errorf("%s: %s with %d comments, want %s with %d", tc.name, state, stored, tc.state, want)
		}
	}
	var broken int
	if err := s.DB.QueryRow(ctx, `SELECT coalesce((counters->>'comment_lists_broken')::int, 0) FROM jobs WHERE job_id = $1`, reg.BackfillJob.ID).Scan(&broken); err != nil {
		t.Fatal(err)
	}
	if broken != 3 {
		t.Errorf("%d broken lists counted, want 3", broken)
	}
}
