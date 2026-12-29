package e2e

import (
	"context"
	"net/http"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	igv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/ig/v1"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/fakeig"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/httpapi"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/api"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/dispatch"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/topics"
)

// A visit that reads only an account's posts (its profile is read once a
// day) finds the account gone: two exits say so, the account is marked
// unavailable once, and nothing counts as an answer igs can't read. When
// the account is back, the next visits read it again. A list igs can't read
// counts once a visit, however often it is tried.
func TestAccountGoneBetweenProfileReads(t *testing.T) {
	s := Start(t, Options{Spec: spec(), Exits: 3})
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
	parsed := func(outcome string) float64 {
		v, _, _ := sample("igs_parse_total", map[string]string{"query": "grid", "outcome": outcome})
		return v
	}
	status := func(want string) {
		t.Helper()
		got := ""
		for deadline := time.Now().Add(10 * time.Second); got != want; time.Sleep(50 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("the account is stored as %q, want %q", got, want)
			}
			if err := s.DB.QueryRow(ctx, `SELECT status FROM profiles WHERE user_pk = $1`, p.PK).Scan(&got); err != nil {
				t.Fatal(err)
			}
		}
	}
	found := func() int {
		return count(t, s, `SELECT count(*) FROM jobs WHERE (counters->>'profiles_unavailable')::int > 0`)
	}
	status("active")

	drift, retried, gone, looks := parsed("drift"), parsed("drift_retry"), parsed("gone"), s.Fake.QueryCount(gridFirstQuery)
	profiles := s.Fake.QueryCount(fakeig.OpProfile)
	if err := s.World.SetGone(p.Username, true); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 2; i++ {
		// As for an account its daily profile read finds gone.
		if st := s.WaitStatus(t, startVisit(t, s), time.Minute); st != "failed" {
			t.Errorf("visit %d of the gone account: %s, want failed", i, st)
		}
		status("unavailable")
		if n := found(); n != i {
			t.Errorf("%d visits found the account gone, want %d", n, i)
		}
	}
	if n := s.Fake.QueryCount(fakeig.OpProfile) - profiles; n != 0 {
		t.Fatalf("the visits read the profile %d times: this tests the visits that don't", n)
	}
	if d, r, g, n := parsed("drift")-drift, parsed("drift_retry")-retried, parsed("gone")-gone, s.Fake.QueryCount(gridFirstQuery)-looks; d != 0 || r != 0 || g != 4 || n != 4 {
		t.Errorf("two visits: %v drift, %v drift_retry, %v gone, %d requests for the list; want 0, 0, 4, 4", d, r, g, n)
	}

	events := 0
	for _, r := range s.ReadTopic(t, topics.Profile, 2*time.Second) {
		var m igv1.Profile
		if err := proto.Unmarshal(r.Value, &m); err != nil {
			t.Fatal(err)
		}
		if m.Status == igv1.ProfileStatus_PROFILE_STATUS_UNAVAILABLE {
			events++
		}
	}
	if events != 1 {
		t.Errorf("%d events say the account is gone, want 1", events)
	}

	if err := s.World.SetGone(p.Username, false); err != nil {
		t.Fatal(err)
	}
	added, err := s.World.AddPosts(p.Username, 1, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	visit(t, s)
	comments(t, s, added[0].PK, len(added[0].Comments))

	// An answer with the account and without its list is one igs can't read:
	// tried again and again, counted once.
	drift, retried, gone = parsed("drift"), parsed("drift_retry"), parsed("gone")
	if err := s.World.SetListReshaped(p.Username, true); err != nil {
		t.Fatal(err)
	}
	s.WaitStatus(t, startVisit(t, s), time.Minute)
	if d, r, g := parsed("drift")-drift, parsed("drift_retry")-retried, parsed("gone")-gone; d != 1 || r < 2 || g != 0 {
		t.Errorf("an unreadable list: %v drift, %v drift_retry, %v gone; want 1, at least 2, 0", d, r, g)
	}
}
