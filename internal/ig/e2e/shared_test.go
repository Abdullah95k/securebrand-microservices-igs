package e2e

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	igv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/ig/v1"
	igstaskv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/igs/task/v1"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/config"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/fakeig"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/discovery"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/dispatch"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/igtest"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/shared"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/scrape/ratelimit"
)

// sharedKeeper is the keeper of a stack's shared addresses, as the leader
// scheduler runs it.
func sharedKeeper(s *Stack, n int) *shared.Keeper {
	return &shared.Keeper{DB: s.dbs["scheduler"], Store: shared.NewStore(s.Redis, s.Cfg.Kafka.TopicPrefix),
		Rests: ratelimit.NewExitRests(s.Redis, s.Cfg.Kafka.TopicPrefix), N: n, Rules: shared.Agreed}
}

// through is how many requests went out through the addresses whose name
// starts with prefix (exit: the regular ones, shared).
func through(s *Stack, prefix string) int {
	n := 0
	for x, st := range s.Fake.ExitStats() {
		if strings.HasPrefix(x, prefix) {
			n += st.Requests
		}
	}
	return n
}

// refuseShared answers the next times requests of every shared address 429.
func refuseShared(s *Stack, n, times int) {
	for i := 1; i <= n; i++ {
		s.Fake.RefuseExit(igtest.SharedName(i), times)
	}
}

// toRefuse is how many of these refusals are still to come.
func toRefuse(s *Stack) int {
	n := 0
	for x, st := range s.Fake.ExitStats() {
		if strings.HasPrefix(x, "shared") {
			n += st.Refuse
		}
	}
	return n
}

// The shared addresses (ig.shared) have a queue, places and rules of their
// own, and nothing crosses over in either direction. A task that one of them
// refuses doesn't move: it goes on through the same address once that has
// rested. A second refusal leaves it to the next visit.
func TestSharedAddresses(t *testing.T) {
	const n = 3
	sp := fakeig.DefaultSpec()
	s := Start(t, Options{Spec: sp, Exits: 3, Shared: n})
	ctx := context.Background()
	s.StartScheduler()
	create := func(r dispatch.Request) string {
		t.Helper()
		r.Lane, r.Limits = igstaskv1.Lane_LANE_SHARED, s.Limits()
		if r.Mode == "" {
			r.Mode = "full"
		}
		j, _, err := s.Dispatch.Create(ctx, r)
		if err != nil {
			t.Fatal(err)
		}
		return j.ID.String()
	}
	people := s.World.Profiles()
	check := func(name string) string {
		t.Helper()
		id := create(dispatch.Request{Kind: dispatch.KindDiscovery, ProfileRef: "u:" + name, Vet: true})
		if _, err := s.DB.Exec(ctx, `INSERT INTO discovery_candidates (username, tags, priority, status, vet_job_id, attempts) VALUES ($1, 3, 10, 'vetting', $2, 1)
			ON CONFLICT (username) DO UPDATE SET vet_job_id = $2, vet = NULL, vet_after = NULL, attempts = 1`, name, id); err != nil {
			t.Fatal(err)
		}
		return id
	}

	// Nobody applies the stop rules yet: the work waits in its queue.
	waiting := create(dispatch.Request{Kind: dispatch.KindBackfill, ProfileRef: "u:" + people[0].Username, RefreshProfile: true})
	time.Sleep(2 * time.Second)
	if got := through(s, ""); got != 0 {
		t.Fatalf("%d requests went out before anyone applied the stop rules", got)
	}
	k := sharedKeeper(s, n)
	if err := k.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if st := s.WaitStatus(t, waiting, time.Minute); st != "completed" {
		t.Errorf("the first read through the shared addresses ended %s", st)
	}
	if got := count(t, s, `SELECT count(*) FROM posts WHERE owner_pk = $1`, people[0].PK); got < len(people[0].Posts) {
		t.Errorf("%d posts stored, want at least %d", got, len(people[0].Posts))
	}
	if r, sh := through(s, "exit"), through(s, "shared"); r != 0 || sh == 0 {
		t.Errorf("a shared task sent %d requests through the regular addresses and %d through the shared ones", r, sh)
	}
	// A regular crawl stays with the regular addresses.
	before := through(s, "shared")
	s.Wait(t, time.Minute, s.Crawl(t, people[1].Username, full, s.Limits(), nil))
	if r, sh := through(s, "exit"), through(s, "shared")-before; r == 0 || sh != 0 {
		t.Errorf("a regular crawl sent %d requests through the regular addresses and %d through the shared ones", r, sh)
	}
	regular := through(s, "exit")

	// Every shared address refuses its next request: a check is refused once,
	// waits and goes on through the same address. The other two refusals
	// are never met, as it didn't move.
	refuseShared(s, n, 1)
	id := check("cand_a")
	s.World.AddProfile(fakeig.ProfileSpec{Username: "cand_a", FullName: "A", Bio: "a candidate", Followers: 100, Captions: []string{"hello"}})
	if st := s.WaitStatus(t, id, time.Minute); st != "completed" {
		t.Errorf("a check refused once ended %s", st)
	}
	if got := toRefuse(s); got != n-1 {
		t.Errorf("%d refusals left, want %d: the refused check moved to another address", got, n-1)
	}
	if got := count(t, s, `SELECT count(*) FROM discovery_candidates WHERE username = 'cand_a' AND vet IS NOT NULL AND vet_after IS NULL`); got != 1 {
		t.Error("a check refused once brought no result")
	}

	// Refused again and again: the check is left and asked again after a
	// day, without that counting as one of its tries.
	refuseShared(s, n, 1000)
	s.World.AddProfile(fakeig.ProfileSpec{Username: "cand_b", FullName: "B", Bio: "a candidate", Followers: 100, Captions: []string{"hello"}})
	s.WaitStatus(t, check("cand_b"), time.Minute)
	if got := 1000*n - toRefuse(s); got != 2 {
		t.Errorf("the check was refused %d times before it was left, want 2", got)
	}
	if got := count(t, s, `SELECT count(*) FROM discovery_candidates WHERE username = 'cand_b' AND vet IS NULL AND attempts = 0
		AND vet_after BETWEEN now() + interval '23 hours' AND now() + interval '25 hours'`); got != 1 {
		t.Error("a check refused twice isn't asked again after a day")
	}

	// So is a post's page: it is owed, with the regular addresses' pages.
	p := people[2].Posts[0]
	lost := create(dispatch.Request{Kind: dispatch.KindRefresh, ProfileRef: "u:" + people[2].Username, PostsOnly: true, Posts: []dispatch.PostRoot{{
		Scope: &igstaskv1.PostScope{MediaPk: p.PK, Shortcode: p.Code, OwnerPk: people[2].PK, TakenAt: timestamppb.New(p.TakenAt),
			DiscoveredVia: igv1.DiscoveredVia_DISCOVERED_VIA_GRID}, Mode: full}}})
	s.WaitStatus(t, lost, time.Minute)
	if got := count(t, s, `SELECT count(*) FROM post_pages WHERE media_pk = $1 AND settled_at IS NULL AND next_try_at > now() + interval '23 hours'`, p.PK); got != 1 {
		t.Error("a post refused twice isn't owed")
	}
	// And a first read ends as partial: the account's next visit reads it.
	first := create(dispatch.Request{Kind: dispatch.KindBackfill, ProfileRef: "u:" + people[2].Username, RefreshProfile: true})
	if st := s.WaitStatus(t, first, time.Minute); st != "partial" {
		t.Errorf("a first read refused twice ended %s, want partial", st)
	}
	if got := through(s, "exit"); got != regular {
		t.Errorf("refused shared work sent %d requests through the regular addresses", got-regular)
	}
	if got := count(t, s, `SELECT count(*) FROM jobs WHERE status = 'failed'`); got != 0 {
		t.Errorf("%d jobs failed", got)
	}

	// The counts the stop rules go by.
	deadline := time.Now().Add(10 * time.Second)
	for {
		day, err := k.Store.Day(ctx, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		var all shared.Counts
		for _, c := range day {
			all.Answers += c.Answers
			all.Refused += c.Refused
		}
		if all.Refused == 7 && all.Answers == int64(through(s, "shared")) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("counted %+v; %d requests went out, 7 of them refused", all, through(s, "shared"))
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// With discovery in ig.shared.work the checks go out through the shared
// addresses alone, a minute's part of pages_per_hour at a time; with beside
// every second one stays with the regular addresses. First reads go the
// same ways, a client's account's never.
func TestSharedWork(t *testing.T) {
	sp := fakeig.DefaultSpec()
	s := Start(t, Options{Spec: sp, Exits: 2, Shared: 2, Config: func(c *config.Config) {
		c.IG.Discovery = config.IGDiscovery{Enabled: true, Sources: []string{"tags"}, Threshold: 4, MinPriority: 2, VetInFlight: 10,
			Interval: time.Hour, FlushEvery: time.Second, HoldWhenBehind: true, HoldRestingShare: 0.5, ExitShare: 0.1}
		c.IG.Shared.Work, c.IG.Shared.PagesPerHour = []string{config.SharedDiscovery, config.SharedFirstRead}, 180
	}})
	ctx := context.Background()
	store := shared.NewStore(s.Redis, s.Cfg.Kafka.TopicPrefix)
	rests := ratelimit.NewExitRests(s.Redis, s.Cfg.Kafka.TopicPrefix)
	v := &discovery.Vetter{DB: s.DB, Dispatch: s.Dispatch, Cfg: s.Cfg, Rests: rests, Shared: store, SharedAddresses: 2}
	if _, err := s.DB.Exec(ctx, `INSERT INTO discovery_candidates (username, tags, priority, vet_after)
		SELECT 'cand_' || i, 3, 100 - i, CASE WHEN i = 1 THEN now() + interval '1 day' END FROM generate_series(1, 30) i`); err != nil {
		t.Fatal(err)
	}
	lanes := func() (sharedJobs, regular int) {
		t.Helper()
		return count(t, s, `SELECT count(*) FROM jobs WHERE kind = 'discovery' AND lane = 4`), count(t, s, `SELECT count(*) FROM jobs WHERE kind = 'discovery' AND lane = 3`)
	}
	tick := func(what string, wantShared, wantRegular int) {
		t.Helper()
		if err := v.Tick(ctx); err != nil {
			t.Fatal(err)
		}
		if err := v.SharedTick(ctx); err != nil {
			t.Fatal(err)
		}
		if a, b := lanes(); a != wantShared || b != wantRegular {
			t.Errorf("%s: %d checks on the shared addresses and %d on the regular ones, want %d and %d", what, a, b, wantShared, wantRegular)
		}
	}
	tick("nobody applies the stop rules", 0, 0)
	k := sharedKeeper(s, 2)
	if err := k.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	// 180 an hour are 3 a minute; at most 2 open for each address. The
	// name that was left yesterday waits for its day.
	s.stop("crawler")
	tick("a minute", 3, 0)
	tick("four open", 4, 0)
	if got := count(t, s, `SELECT count(*) FROM discovery_candidates WHERE username = 'cand_1' AND status = 'new'`); got != 1 {
		t.Error("a name left to a later day was checked at once")
	}
	done := func() {
		t.Helper()
		if _, err := s.DB.Exec(ctx, `UPDATE jobs SET status = 'completed', finished_at = now() WHERE kind = 'discovery'`); err != nil {
			t.Fatal(err)
		}
	}
	done()
	// The regular addresses' schedule is late: nothing to the shared ones.
	if _, err := s.DB.Exec(ctx, `INSERT INTO profile_schedule (profile_ref, interval_seconds, next_run_at) VALUES ('u:late_01', 10800, now() - interval '4 hours')`); err != nil {
		t.Fatal(err)
	}
	tick("the schedule is late", 7, 0)
	done()
	s.Cfg.IG.Shared.Beside = true
	tick("beside, the schedule is late", 9, 0)
	done()
	if _, err := s.DB.Exec(ctx, `DELETE FROM profile_schedule WHERE profile_ref = 'u:late_01'`); err != nil {
		t.Fatal(err)
	}
	// Every second one from here on: the turn goes on from the tick before.
	tick("beside", 10, 2)
	done()
	// More than half of the shared addresses rest: no check, on either.
	for _, x := range []string{"shared#1", "shared#2"} {
		if err := rests.Publish(ctx, x, time.Now().Add(time.Hour)); err != nil {
			t.Fatal(err)
		}
	}
	tick("the shared addresses rest", 10, 2)

	// First reads.
	s.Cfg.IG.Shared.Beside = false
	client, err := dispatch.SystemClient(ctx, s.DB, "igsctl")
	if err != nil {
		t.Fatal(err)
	}
	register := func(ref, tier string) string {
		t.Helper()
		r, err := s.Dispatch.Register(ctx, s.Cfg, dispatch.Registration{ClientID: client, Ref: ref, Tier: tier, Enabled: true})
		if err != nil || r.Backfill == nil {
			t.Fatalf("register: %v", err)
		}
		return r.Backfill.Lane
	}
	if l := register("u:new_a", "warm"); l != "shared" {
		t.Errorf("a first read went to %s, want shared", l)
	}
	if l := register("u:client_a", "hot"); l != "p2" {
		t.Errorf("a client's first read went to %s, want p2", l)
	}
	s.Cfg.IG.Shared.Beside = true
	var got []string
	for _, c := range "abcdefghijklmnop" {
		got = append(got, register("u:beside_"+string(c), "warm"))
	}
	if !slices.Contains(got, "shared") || !slices.Contains(got, "p2") {
		t.Errorf("beside: first reads went to %v, want both", got)
	}
}
