package shared

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/abdullah95k/securebrand-microservices-igs/internal/scrape/detect"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/scrape/proxy"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/scrape/ratelimit"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/testenv"
)

// day1 is midday, so that an hour more or less stays in the same UTC day.
var day1 = time.Date(2027, 1, 10, 12, 0, 0, 0, time.UTC)

type world struct {
	*Keeper
	t     *testing.T
	now   time.Time
	rests map[string]time.Time
	loads map[string]int64
}

func (w *world) Load(context.Context) (map[string]time.Time, error) { return w.rests, nil }
func (w *world) Publish(_ context.Context, exit string, until time.Time) error {
	if until.After(w.rests[exit]) {
		w.rests[exit] = until
	}
	return nil
}
func (w *world) Day(context.Context, time.Time) (map[string]int64, error) { return w.loads, nil }

func start(t *testing.T, n int) *world {
	w := &world{t: t, now: day1, rests: map[string]time.Time{}, loads: map[string]int64{}}
	w.Keeper = &Keeper{DB: testenv.PostgresIG(t), Store: NewStore(testenv.Redis(t), testenv.TopicPrefix()), Rests: w, N: n, Rules: Agreed,
		Pages: w, PageLimit: 800, Now: func() time.Time { return w.now }}
	return w
}

// tick judges, d after the last time, and returns why the group is stopped.
func (w *world) tick(d time.Duration) string {
	w.t.Helper()
	w.now = w.now.Add(d)
	if err := w.Tick(context.Background()); err != nil {
		w.t.Fatal(err)
	}
	st, err := w.Store.State(context.Background())
	if err != nil {
		w.t.Fatal(err)
	}
	return st.Stopped
}

func (w *world) did(n int, c Counts) {
	w.t.Helper()
	if err := w.Store.add(context.Background(), w.now, map[int]Counts{n: c}); err != nil {
		w.t.Fatal(err)
	}
}

func (w *world) stops() []Stop {
	w.t.Helper()
	list, err := Stops(context.Background(), w.DB, time.Time{})
	if err != nil {
		w.t.Fatal(err)
	}
	return list
}

// One address: out for a day past 10 % refusals, 20 % without a connection
// or 12 hours of rest; the third time in two weeks it stays out until it is
// switched on again.
func TestAddressStops(t *testing.T) {
	ctx := context.Background()
	w := start(t, 10)
	w.did(1, Counts{Answers: 49, Refused: 20})       // too few to judge
	w.did(2, Counts{Answers: 100, Refused: 10})      // 10 % is allowed
	w.did(3, Counts{Answers: 100, Refused: 11})      // more isn't
	w.did(4, Counts{Answers: 80, NoConnection: 20})  // 20 % is allowed
	w.did(5, Counts{Answers: 79, NoConnection: 21})  // more isn't
	w.did(6, Counts{Answers: 1000, NoConnection: 9}) // well
	if why := w.tick(0); why != "" {
		t.Fatalf("the group stopped: %s", why)
	}
	got := w.stops()
	if len(got) != 2 || got[0].Exit != 3 || got[0].Reason != Refusals || got[1].Exit != 5 || got[1].Reason != NoConnection {
		t.Fatalf("stops %+v", got)
	}
	if got[0].Until == nil || !got[0].Until.Equal(w.now.Add(24*time.Hour)) || got[0].Refused != 11 {
		t.Errorf("first stop %+v, want a day", got[0])
	}
	for _, x := range []string{"shared#3", "shared#5"} {
		if !w.rests[x].Equal(w.now.Add(stopFor)) {
			t.Errorf("%s rests until %v", x, w.rests[x])
		}
	}
	// It stays out minute by minute, and isn't stopped twice for one day's
	// counts once it is back on that day.
	w.tick(time.Minute)
	if !w.rests["shared#3"].Equal(w.now.Add(stopFor)) || len(w.stops()) != 2 {
		t.Errorf("after a minute: rest until %v, %d stops", w.rests["shared#3"], len(w.stops()))
	}
	if n, err := Lift(ctx, w.DB, 3); err != nil || n != 1 {
		t.Fatalf("lifted %d, %v", n, err)
	}
	w.tick(time.Minute)
	if len(w.stops()) != 2 {
		t.Error("stopped again for the counts it was stopped for")
	}
	w.did(3, Counts{Answers: 50, Refused: 6})
	w.tick(time.Minute)
	if got := w.stops(); len(got) != 3 || got[2].Exit != 3 || got[2].Until == nil {
		t.Fatalf("new refusals after it was switched on: %+v", got)
	}

	// Two more bad days: the third stop in two weeks that wasn't lifted has
	// no end.
	for i := range 2 {
		w.now = w.now.Add(25 * time.Hour)
		w.did(3, Counts{Answers: 100, Refused: 50})
		w.tick(0)
		got := w.stops()
		if last := got[len(got)-1]; last.Exit != 3 || (last.Until == nil) != (i == 1) {
			t.Fatalf("bad day %d: %+v", i+2, last)
		}
	}
	w.tick(30 * 24 * time.Hour)
	if !w.rests["shared#3"].Equal(w.now.Add(stopFor)) {
		t.Error("an address that stays out came back")
	}
}

// Rest counts only after refusals: not for the day's page loads, and not
// while the address is stopped.
func TestAddressRestsTooLong(t *testing.T) {
	w := start(t, 10)
	w.now = day1.Truncate(24 * time.Hour)
	w.tick(0)
	w.rests["shared#1"] = w.now.Add(100 * time.Hour)
	w.rests["shared#2"] = w.now.Add(100 * time.Hour)
	w.rests["isp#3"] = w.now.Add(100 * time.Hour)
	w.loads["shared#2"] = 800
	for range 12*60 - 1 {
		w.tick(time.Minute)
	}
	if got := w.stops(); len(got) != 0 {
		t.Fatalf("stopped before half a day of rest: %+v", got)
	}
	w.tick(time.Minute)
	w.tick(time.Minute)
	got := w.stops()
	if len(got) != 1 || got[0].Exit != 1 || got[0].Reason != Resting {
		t.Fatalf("stops %+v, want shared#1 for its rest", got)
	}
	day, err := w.Store.Day(context.Background(), w.now)
	if err != nil {
		t.Fatal(err)
	}
	if day[2].Rest != 0 || day[3].Rest != 0 {
		t.Errorf("rest counted for the day's page loads or for another group: %+v", day)
	}
}

// The group: six hours past 5 % refusals in the last 500 answers, or with
// fewer than half of the addresses at work for ten minutes; the second time
// in a week it stays off until it is switched on.
func TestGroupStops(t *testing.T) {
	ctx := context.Background()
	w := start(t, 10)
	spread := func(answers, refused int64) {
		for n := 1; n <= 10; n++ {
			w.did(n, Counts{Answers: answers / 10, Refused: refused / 10})
		}
	}
	spread(490, 40)
	if why := w.tick(0); why != "" {
		t.Fatalf("stopped on fewer than 500 answers: %s", why)
	}
	w.now = w.now.Add(time.Hour)
	spread(500, 20)
	if why := w.tick(0); why != "" {
		t.Fatalf("stopped at 4 %% of the last 500: %s", why)
	}
	w.now = w.now.Add(time.Hour)
	spread(500, 30)
	if why := w.tick(0); why != Refusals {
		t.Fatalf("6 %% of the last 500: %q", why)
	}
	got := w.stops()
	if len(got) != 1 || got[0].Exit != 0 || got[0].Until == nil || !got[0].Until.Equal(w.now.Add(6*time.Hour)) || got[0].Answers != 500 {
		t.Fatalf("stops %+v", got)
	}
	if why := w.tick(5 * time.Hour); why != Refusals {
		t.Errorf("after five hours: %q", why)
	}
	// What it was stopped for doesn't count again.
	if why := w.tick(61 * time.Minute); why != "" {
		t.Errorf("after six hours: %q", why)
	}
	// Six of ten addresses rest.
	for n := 1; n <= 6; n++ {
		w.rests[Exit(n)] = w.now.Add(time.Hour)
	}
	w.tick(time.Minute)
	if why := w.tick(9 * time.Minute); why != "" {
		t.Errorf("nine minutes with four addresses: %q", why)
	}
	if why := w.tick(time.Minute); why != Addresses {
		t.Errorf("ten minutes with four addresses: %q", why)
	}
	got = w.stops()
	if last := got[len(got)-1]; last.Exit != 0 || last.Until != nil {
		t.Errorf("second stop in a week: %+v, want one without an end", last)
	}
	if why := w.tick(20 * 24 * time.Hour); why != Addresses {
		t.Errorf("it came back by itself: %q", why)
	}
	if n, err := Lift(ctx, w.DB, 0); err != nil || n != 2 {
		t.Errorf("lifted %d stops, %v, want both", n, err)
	}
	if why := w.tick(time.Minute); why != "" {
		t.Errorf("switched on: %q", why)
	}
}

// Switched off by hand, the group stays off until it is switched on, and
// that counts as no stop of the rules. The report says so.
func TestSwitchedOffByHand(t *testing.T) {
	ctx := context.Background()
	w := start(t, 10)
	w.did(3, Counts{Answers: 7, Refused: 1})
	report := func() Report {
		t.Helper()
		r, err := Status(ctx, w.DB, w.Store, w.now)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	if r := report(); r.Used || r.Why == "" {
		t.Errorf("before the keeper's first word: %+v", r)
	}
	if why := w.tick(0); why != "" {
		t.Fatalf("stopped: %q", why)
	}
	if r := report(); !r.Used || r.Today[3].Answers != 7 || r.Today[3].Refused != 1 || len(r.Stops) != 0 {
		t.Errorf("in use: %+v", r)
	}
	if err := Off(ctx, w.DB); err != nil {
		t.Fatal(err)
	}
	if why := w.tick(time.Minute); why != Manual {
		t.Errorf("switched off: %q", why)
	}
	if r := report(); r.Used || r.Why != Manual || len(r.Stops) != 1 {
		t.Errorf("switched off: %+v", r)
	}
	if why := w.tick(20 * 24 * time.Hour); why != Manual {
		t.Errorf("it came back by itself: %q", why)
	}
	if n, err := Lift(ctx, w.DB, 0); err != nil || n != 1 {
		t.Errorf("lifted %d stops, %v, want 1", n, err)
	}
	if why := w.tick(time.Minute); why != "" {
		t.Errorf("switched on: %q", why)
	}
}

// The crawlers use the addresses only while the keeper says that they may,
// and its word is fresh.
func TestGate(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rdb := testenv.Redis(t)
	s := NewStore(rdb, testenv.TopicPrefix())
	free := true
	g := &Gate{Store: s, Free: func(tier string) bool { return tier == "shared" && free }, Every: 10 * time.Millisecond}
	go func() { _ = g.Run(ctx) }()
	is := func(want bool, when string) {
		t.Helper()
		for range 200 {
			if g.Open() == want {
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
		t.Fatalf("%s: open %v, want %v", when, !want, want)
	}
	time.Sleep(50 * time.Millisecond)
	if g.Open() {
		t.Fatal("open though nobody said so")
	}
	if _, err := s.State(ctx); !errors.Is(err, ErrNoRules) {
		t.Errorf("no word: %v", err)
	}
	if err := s.setState(ctx, State{At: time.Now()}); err != nil {
		t.Fatal(err)
	}
	is(true, "allowed")
	if !g.Acquire(ctx) {
		t.Error("no place though it is open")
	}
	if err := s.setState(ctx, State{Stopped: Refusals}); err != nil {
		t.Fatal(err)
	}
	is(false, "stopped")
	short, stop := context.WithTimeout(ctx, 50*time.Millisecond)
	defer stop()
	if g.Acquire(short) {
		t.Error("a place while the group is stopped")
	}
	if ttl := rdb.TTL(ctx, s.key+"state").Val(); ttl <= 0 || ttl > stateFor {
		t.Errorf("the keeper's word holds for %v", ttl)
	}
}

func TestCounter(t *testing.T) {
	ctx := context.Background()
	c := &Counter{Store: NewStore(testenv.Redis(t), testenv.TopicPrefix())}
	at := func(tier string, n int) proxy.Endpoint { return proxy.Endpoint{Tier: tier, Index: n} }
	for _, cl := range []detect.Class{detect.OK, detect.RateLimited, detect.LoginWall, detect.Checkpoint, detect.ContentUnavailable, detect.Transport} {
		c.Observe(at("shared", 2), cl)
		c.Observe(at("isp", 2), cl)
	}
	if err := c.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	c.Observe(at("shared", 2), detect.OK)
	if err := c.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	day, err := c.Store.Day(ctx, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if want := (Counts{Answers: 6, Refused: 3, NoConnection: 1}); len(day) != 1 || day[2] != want {
		t.Errorf("counted %+v, want %+v for address 2 alone", day, want)
	}
	if a, r, err := c.Store.Last(ctx, time.Now(), time.Time{}, 500); err != nil || a != 6 || r != 3 {
		t.Errorf("the group's last answers: %d, %d refused, %v", a, r, err)
	}
	var _ Rests = (*ratelimit.ExitRests)(nil)
	var _ PageLoads = (*ratelimit.PageLoads)(nil)
}
