// Package shared runs the second group of proxy addresses (ig.shared; the
// owner, 2 January 2027, D-233): 100 addresses other customers use too. The
// crawlers count what each address answers (Counter), the leader scheduler
// judges the counts once a minute (Keeper), and the crawlers start work on
// the addresses only while it says that they may (Gate): without the rules
// at work the addresses aren't used.
//
// An address is named by its number in the file, never by what it is.
package shared

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/abdullah95k/securebrand-microservices-igs/internal/config"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/redisx"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/scrape/detect"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/scrape/proxy"
)

// Exit is address n's name among the exits.
func Exit(n int) string { return config.SharedTier + "#" + strconv.Itoa(n) }

// number is the address an exit's name stands for; 0 for another tier's.
func number(exit string) int {
	n, err := strconv.Atoi(strings.TrimPrefix(exit, config.SharedTier+"#"))
	if err != nil || n < 1 {
		return 0
	}
	return n
}

// Counts are what one address did in a UTC day.
type Counts struct {
	Answers      int64 `json:"answers"`       // responses of any kind
	Refused      int64 `json:"refused"`       // those that were a rate limit, a checkpoint or a login page
	NoConnection int64 `json:"no_connection"` // requests without a response
	Rest         int64 `json:"rest_seconds"`  // rested after refusals; not for the day's page loads, nor stopped
}

func (c Counts) less(b Counts) Counts {
	return Counts{Answers: max(c.Answers-b.Answers, 0), Refused: max(c.Refused-b.Refused, 0),
		NoConnection: max(c.NoConnection-b.NoConnection, 0), Rest: max(c.Rest-b.Rest, 0)}
}

// slice is the step of the group's own counts, which the rule for the whole
// group goes back by.
const slice = 10 * time.Minute

// Store keeps the counts and the keeper's word in Valkey, under the topic
// prefix like the other fleet-wide keys.
type Store struct {
	rdb *redis.Client
	key string
}

// NewStore is a Store under ns.
func NewStore(rdb *redis.Client, ns string) *Store {
	return &Store{rdb: rdb, key: redisx.KeyPrefix + ns + "shared:"}
}

func (s *Store) day(t time.Time) string { return s.key + "day:" + t.UTC().Format("20060102") }
func (s *Store) slice(t time.Time) string {
	return s.key + "slice:" + strconv.FormatInt(t.Truncate(slice).Unix(), 10)
}

func (s *Store) add(ctx context.Context, now time.Time, by map[int]Counts) error {
	var all Counts
	_, err := s.rdb.TxPipelined(ctx, func(p redis.Pipeliner) error {
		day := s.day(now)
		for n, c := range by {
			for field, v := range map[string]int64{"answers": c.Answers, "refused": c.Refused, "no_connection": c.NoConnection, "rest": c.Rest} {
				if v > 0 {
					p.HIncrBy(ctx, day, strconv.Itoa(n)+"|"+field, v)
				}
			}
			all.Answers += c.Answers
			all.Refused += c.Refused
		}
		p.Expire(ctx, day, 72*time.Hour)
		if all.Answers > 0 {
			k := s.slice(now)
			p.HIncrBy(ctx, k, "answers", all.Answers)
			p.HIncrBy(ctx, k, "refused", all.Refused)
			p.Expire(ctx, k, 26*time.Hour)
		}
		return nil
	})
	return err
}

// Day returns each address's counts of now's UTC day.
func (s *Store) Day(ctx context.Context, now time.Time) (map[int]Counts, error) {
	m, err := s.rdb.HGetAll(ctx, s.day(now)).Result()
	if err != nil {
		return nil, err
	}
	out := map[int]Counts{}
	for f, v := range m {
		num, field, _ := strings.Cut(f, "|")
		n, err := strconv.Atoi(num)
		x, err2 := strconv.ParseInt(v, 10, 64)
		if err != nil || err2 != nil {
			continue
		}
		c := out[n]
		switch field {
		case "answers":
			c.Answers = x
		case "refused":
			c.Refused = x
		case "no_connection":
			c.NoConnection = x
		case "rest":
			c.Rest = x
		}
		out[n] = c
	}
	return out, nil
}

// Last returns the group's latest answers, at least least of them where
// there are as many: slice by slice back from now, to since or a day.
func (s *Store) Last(ctx context.Context, now, since time.Time, least int64) (answers, refused int64, err error) {
	var keys []string
	for t := now.Truncate(slice); now.Sub(t) < 24*time.Hour && !t.Before(since); t = t.Add(-slice) {
		keys = append(keys, s.slice(t))
	}
	if len(keys) == 0 {
		return 0, 0, nil
	}
	got := make([]*redis.SliceCmd, len(keys))
	if _, err := s.rdb.Pipelined(ctx, func(p redis.Pipeliner) error {
		for i, k := range keys {
			got[i] = p.HMGet(ctx, k, "answers", "refused")
		}
		return nil
	}); err != nil {
		return 0, 0, err
	}
	for _, g := range got {
		var c struct {
			Answers int64 `redis:"answers"`
			Refused int64 `redis:"refused"`
		}
		if err := g.Scan(&c); err != nil {
			return 0, 0, err
		}
		answers, refused = answers+c.Answers, refused+c.Refused
		if answers >= least {
			break
		}
	}
	return answers, refused, nil
}

// State is the keeper's word on the whole group.
type State struct {
	// Stopped is why the group is stopped, "" while it may be used.
	Stopped string    `json:"stopped,omitempty"`
	At      time.Time `json:"at"`
}

// stateFor is how long the keeper's word holds: a scheduler that is gone
// longer has nobody judging the addresses, and they wait.
const stateFor = 5 * time.Minute

func (s *Store) setState(ctx context.Context, st State) error {
	b, err := json.Marshal(st)
	if err != nil {
		return err
	}
	return s.rdb.Set(ctx, s.key+"state", b, stateFor).Err()
}

// ErrNoRules means no keeper said anything in the last minutes.
var ErrNoRules = errors.New("shared addresses: no scheduler applies their stop rules")

// State reads the keeper's word; ErrNoRules without one.
func (s *Store) State(ctx context.Context) (State, error) {
	var st State
	b, err := s.rdb.Get(ctx, s.key+"state").Bytes()
	if errors.Is(err, redis.Nil) {
		return st, ErrNoRules
	}
	if err != nil {
		return st, err
	}
	return st, json.Unmarshal(b, &st)
}

// Counter counts the answers of the shared addresses on a crawler
// (proxy.Pool.OnAnswer).
type Counter struct {
	Store *Store

	mu sync.Mutex
	by map[int]Counts
}

// Observe counts one request's outcome; other tiers' are left out.
func (c *Counter) Observe(ep proxy.Endpoint, cl detect.Class) {
	if ep.Tier != config.SharedTier || ep.Index < 1 {
		return
	}
	var x Counts
	switch {
	case cl == detect.Transport:
		x.NoConnection = 1
	case cl.Blocking():
		x.Answers, x.Refused = 1, 1
	default:
		x.Answers = 1
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.addLocked(map[int]Counts{ep.Index: x})
}

func (c *Counter) addLocked(by map[int]Counts) {
	if c.by == nil {
		c.by = map[int]Counts{}
	}
	for n, x := range by {
		y := c.by[n]
		c.by[n] = Counts{Answers: y.Answers + x.Answers, Refused: y.Refused + x.Refused, NoConnection: y.NoConnection + x.NoConnection, Rest: y.Rest + x.Rest}
	}
}

// Flush writes what was counted since the last flush; what can't be written
// waits for the next.
func (c *Counter) Flush(ctx context.Context) error {
	c.mu.Lock()
	by := c.by
	c.by = nil
	c.mu.Unlock()
	if len(by) == 0 {
		return nil
	}
	err := c.Store.add(ctx, time.Now(), by)
	if err != nil {
		c.mu.Lock()
		c.addLocked(by)
		c.mu.Unlock()
	}
	return err
}

// Run flushes every two seconds until ctx ends, and once more then.
func (c *Counter) Run(ctx context.Context) error {
	t := time.NewTicker(2 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			fctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			_ = c.Flush(fctx)
			return nil
		case <-t.C:
			_ = c.Flush(ctx)
		}
	}
}
