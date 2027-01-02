package shared

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/metrics"
)

// Why an address, or the group, is stopped (shared_stops.reason).
const (
	Refusals     = "refusals"      // too many answers were refusals
	NoConnection = "no_connection" // too many requests got no answer
	Resting      = "resting"       // it rested more than half of the day
	Addresses    = "addresses"     // fewer than half of the group's addresses work
	Manual       = "manual"        // the group was switched off by hand (igsctl shared off)
)

// Rules are when the addresses stop (agreed with the platform on 2 January
// 2027, REQ-033).
type Rules struct {
	// An address is judged by its UTC day, from Least answers or requests
	// on. It is out for Out when more than MaxRefused of its answers were
	// refusals, more than MaxNoConnection of its requests got no answer, or
	// it rested longer than MaxRest. The StayOut-th time within StayOutIn it
	// stays out.
	Least           int64
	MaxRefused      float64
	MaxNoConnection float64
	MaxRest         time.Duration
	Out             time.Duration
	StayOut         int
	StayOutIn       time.Duration
	// The group stops for GroupOut when more than GroupMaxRefused of its
	// last GroupLeast answers were refusals, or fewer than half of its
	// addresses work for GroupFew. The GroupStayOut-th time within
	// GroupStayOutIn it stays off.
	GroupLeast      int64
	GroupMaxRefused float64
	GroupFew        time.Duration
	GroupOut        time.Duration
	GroupStayOut    int
	GroupStayOutIn  time.Duration
}

const day = 24 * time.Hour

// Agreed are the rules in force.
var Agreed = Rules{Least: 50, MaxRefused: 0.10, MaxNoConnection: 0.20, MaxRest: 12 * time.Hour, Out: day, StayOut: 3, StayOutIn: 14 * day,
	GroupLeast: 500, GroupMaxRefused: 0.05, GroupFew: 10 * time.Minute, GroupOut: 6 * time.Hour, GroupStayOut: 2, GroupStayOutIn: 7 * day}

// judge says why an address is to stop by its counts, or "".
func (r Rules) judge(c Counts) string {
	requests := c.Answers + c.NoConnection
	switch {
	case c.Answers >= r.Least && float64(c.Refused) > r.MaxRefused*float64(c.Answers):
		return Refusals
	case requests >= r.Least && float64(c.NoConnection) > r.MaxNoConnection*float64(requests):
		return NoConnection
	case time.Duration(c.Rest)*time.Second > r.MaxRest:
		return Resting
	}
	return ""
}

// DB is a pool or a transaction on schema ig.
type DB interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

// Rests are the exit rests every process shares (ratelimit.ExitRests).
type Rests interface {
	Load(ctx context.Context) (map[string]time.Time, error)
	Publish(ctx context.Context, exit string, until time.Time) error
}

// PageLoads are the day's page loads by exit (ratelimit.PageLoads).
type PageLoads interface {
	Day(ctx context.Context, now time.Time) (map[string]int64, error)
}

// Every is how often the keeper judges.
const Every = time.Minute

// stopFor is how far ahead a stopped address's rest is set, minute by
// minute: it ends by itself that soon once the stop is over or lifted.
const stopFor = 15 * time.Minute

// Keeper applies the stop rules, on the leader scheduler.
type Keeper struct {
	DB    DB
	Store *Store
	Rests Rests
	// Pages and PageLimit tell a rest for the day's page loads from one after
	// a refusal; nil or 0 without that limit.
	Pages     PageLoads
	PageLimit int
	// N is how many addresses are in use.
	N     int
	Rules Rules
	Now   func() time.Time // tests

	last time.Time // the tick before
	few  time.Time // since when fewer than half of the addresses work
}

// Stop is a row of shared_stops. Exit 0 is the whole group.
type Stop struct {
	Exit    int        `json:"address"`
	Reason  string     `json:"reason"`
	Started time.Time  `json:"since"`
	Until   *time.Time `json:"until,omitempty"` // nil: until it is lifted
	Lifted  *time.Time `json:"lifted,omitempty"`
	Counts
}

func (s Stop) open(now time.Time) bool {
	return s.Lifted == nil && (s.Until == nil || s.Until.After(now))
}

// over is when the stop ended.
func (s Stop) over() time.Time {
	if s.Lifted != nil {
		return *s.Lifted
	}
	if s.Until != nil {
		return *s.Until
	}
	return time.Time{}
}

// Stops are the stops since since and those still open, oldest first.
func Stops(ctx context.Context, db DB, since time.Time) ([]Stop, error) {
	rows, err := db.Query(ctx, `SELECT exit, reason, started_at, until, lifted_at, answers, refused, no_connection, rest_seconds FROM shared_stops
		WHERE started_at >= $1 OR (lifted_at IS NULL AND (until IS NULL OR until > now())) ORDER BY started_at, id`, since)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (Stop, error) {
		var s Stop
		return s, r.Scan(&s.Exit, &s.Reason, &s.Started, &s.Until, &s.Lifted, &s.Answers, &s.Refused, &s.NoConnection, &s.Rest)
	})
}

// Lift ends the stops of address exit (0: the group) at once. Those of the
// weeks before count no more either: it starts anew.
func Lift(ctx context.Context, db DB, exit int) (int64, error) {
	tag, err := db.Exec(ctx, `UPDATE shared_stops SET lifted_at = now() WHERE exit = $1 AND lifted_at IS NULL`, exit)
	return tag.RowsAffected(), err
}

// Off stops the group until it is switched on again (Lift).
func Off(ctx context.Context, db DB) error {
	_, err := db.Exec(ctx, `INSERT INTO shared_stops (exit, reason) VALUES (0, $1)`, Manual)
	return err
}

// Report is what igsctl shared status prints: numbers, no address.
type Report struct {
	// Used says whether the keeper lets the group be used, and Why not.
	Used bool   `json:"used"`
	Why  string `json:"why,omitempty"`
	// Today are the addresses' counts of the UTC day, by number.
	Today map[int]Counts `json:"today"`
	// Stops are those of the last two weeks and the open ones.
	Stops []Stop `json:"stops"`
}

// Status gathers the report.
func Status(ctx context.Context, db DB, s *Store, now time.Time) (Report, error) {
	var r Report
	st, err := s.State(ctx)
	switch {
	case err != nil && !errors.Is(err, ErrNoRules):
		return r, err
	case err != nil:
		r.Why = err.Error()
	case st.Stopped != "":
		r.Why = st.Stopped
	default:
		r.Used = true
	}
	if r.Today, err = s.Day(ctx, now); err != nil {
		return r, err
	}
	r.Stops, err = Stops(ctx, db, now.Add(-14*day))
	return r, err
}

// Tick judges once.
func (k *Keeper) Tick(ctx context.Context) error {
	now := time.Now()
	if k.Now != nil {
		now = k.Now()
	}
	stops, err := Stops(ctx, k.DB, now.Add(-max(k.Rules.StayOutIn, k.Rules.GroupStayOutIn, 2*day)))
	if err != nil {
		return fmt.Errorf("shared addresses: stops: %w", err)
	}
	rests, err := k.Rests.Load(ctx)
	if err != nil {
		return fmt.Errorf("shared addresses: rests: %w", err)
	}
	loads := map[string]int64{}
	if k.Pages != nil && k.PageLimit > 0 {
		if loads, err = k.Pages.Day(ctx, now); err != nil {
			return fmt.Errorf("shared addresses: page loads: %w", err)
		}
	}
	// The time since the last tick is added to what rests now.
	step := min(now.Sub(k.last), 2*Every)
	if k.last.IsZero() {
		step = 0
	}
	k.last = now

	stopped, resting, full := map[int]bool{}, map[int]bool{}, map[int]bool{}
	rested := map[int]Counts{}
	for _, s := range stops {
		if s.open(now) {
			stopped[s.Exit] = true
		}
	}
	for exit, until := range rests {
		n := number(exit)
		if n == 0 || n > k.N || !until.After(now) || stopped[n] {
			continue
		}
		if k.PageLimit > 0 && loads[exit] >= int64(k.PageLimit) {
			full[n] = true
			continue
		}
		resting[n] = true
		if s := int64(step.Seconds()); s > 0 {
			rested[n] = Counts{Rest: s}
		}
	}
	if len(rested) > 0 {
		if err := k.Store.add(ctx, now, rested); err != nil {
			return fmt.Errorf("shared addresses: count rests: %w", err)
		}
	}
	counts, err := k.Store.Day(ctx, now)
	if err != nil {
		return fmt.Errorf("shared addresses: counts: %w", err)
	}
	for n := 1; n <= k.N; n++ {
		if stopped[n] {
			continue
		}
		c := counts[n]
		before := 0
		for _, s := range stops {
			if s.Exit != n {
				continue
			}
			if s.Started.UTC().Truncate(day).Equal(now.UTC().Truncate(day)) {
				c = counts[n].less(s.Counts) // what it was stopped for today isn't held against it twice
			}
			if s.Lifted == nil && now.Sub(s.Started) < k.Rules.StayOutIn {
				before++
			}
		}
		why := k.Rules.judge(c)
		if why == "" {
			continue
		}
		var until *time.Time
		if before+1 < k.Rules.StayOut {
			u := now.Add(k.Rules.Out)
			until = &u
		}
		if err := k.stop(ctx, Stop{Exit: n, Reason: why, Started: now, Until: until, Counts: counts[n]}); err != nil {
			return err
		}
		stopped[n] = true
		delete(resting, n)
	}
	why, err := k.group(ctx, now, stops, stopped, len(resting))
	if err != nil {
		return err
	}
	for n := range stopped {
		if n > 0 && n <= k.N {
			if err := k.Rests.Publish(ctx, Exit(n), now.Add(stopFor)); err != nil {
				return fmt.Errorf("shared addresses: rest a stopped one: %w", err)
			}
		}
	}
	if err := k.Store.setState(ctx, State{Stopped: why, At: now}); err != nil {
		return fmt.Errorf("shared addresses: state: %w", err)
	}
	out := k.out(stopped)
	metrics.SharedAddresses.WithLabelValues("stopped").Set(float64(out))
	metrics.SharedAddresses.WithLabelValues("resting").Set(float64(len(resting) + len(full)))
	metrics.SharedAddresses.WithLabelValues("usable").Set(float64(k.N - out - len(resting) - len(full)))
	for _, r := range []string{Refusals, Addresses, Manual} {
		v := 0.0
		if r == why {
			v = 1
		}
		metrics.SharedStopped.WithLabelValues(r).Set(v)
	}
	return nil
}

// out counts the addresses in use that are stopped.
func (k *Keeper) out(stopped map[int]bool) int {
	out := 0
	for n := range stopped {
		if n > 0 && n <= k.N {
			out++
		}
	}
	return out
}

// group judges the group and returns why it is stopped, "" when it isn't.
func (k *Keeper) group(ctx context.Context, now time.Time, stops []Stop, stopped map[int]bool, resting int) (string, error) {
	var since time.Time
	before := 0
	for _, s := range stops {
		if s.Exit != 0 {
			continue
		}
		if s.open(now) {
			k.few = time.Time{}
			return s.Reason, nil
		}
		since = s.over()
		if s.Lifted == nil && now.Sub(s.Started) < k.Rules.GroupStayOutIn {
			before++
		}
	}
	answers, refused, err := k.Store.Last(ctx, now, since, k.Rules.GroupLeast)
	if err != nil {
		return "", fmt.Errorf("shared addresses: last answers: %w", err)
	}
	if 2*(k.N-k.out(stopped)-resting) >= k.N {
		k.few = time.Time{}
	} else if k.few.IsZero() {
		k.few = now
	}
	why := ""
	switch {
	case answers >= k.Rules.GroupLeast && float64(refused) > k.Rules.GroupMaxRefused*float64(answers):
		why = Refusals
	case !k.few.IsZero() && now.Sub(k.few) >= k.Rules.GroupFew:
		why = Addresses
	default:
		return "", nil
	}
	var until *time.Time
	if before+1 < k.Rules.GroupStayOut {
		u := now.Add(k.Rules.GroupOut)
		until = &u
	}
	k.few = time.Time{}
	return why, k.stop(ctx, Stop{Reason: why, Started: now, Until: until, Counts: Counts{Answers: answers, Refused: refused}})
}

func (k *Keeper) stop(ctx context.Context, s Stop) error {
	if _, err := k.DB.Exec(ctx, `INSERT INTO shared_stops (exit, reason, started_at, until, answers, refused, no_connection, rest_seconds)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`, s.Exit, s.Reason, s.Started, s.Until, s.Answers, s.Refused, s.NoConnection, s.Rest); err != nil {
		return fmt.Errorf("shared addresses: stop: %w", err)
	}
	scope, name := "address", Exit(s.Exit)
	if s.Exit == 0 {
		scope, name = "group", "all"
	}
	metrics.SharedStops.WithLabelValues(scope, s.Reason).Inc()
	until := "switched on again"
	if s.Until != nil {
		until = s.Until.UTC().Format(time.RFC3339)
	}
	slog.Warn("shared addresses: stopped", "which", name, "why", s.Reason, "until", until, "answers", s.Answers, "refused", s.Refused,
		"no_connection", s.NoConnection, "rested", time.Duration(s.Rest)*time.Second)
	return nil
}
