package jobs

import (
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/redisx"
)

// What a profile's lists showed, kept while its job runs, and the notes of
// the stored posts they no longer show: how a visit finds deleted posts
// (internal/ig/stage/missing.go).

// Listed is one list of posts as a job read it.
type Listed struct {
	// Posts in the list's order; Pinned are those that stand first for
	// being pinned, whatever their time.
	Posts, Pinned []int64
	// Ended: the list was read to its last entry. Otherwise the read
	// stopped behind the last of Posts.
	Ended bool
	// Empty: it had no entry at all.
	Empty bool
}

const (
	listEnded   = "end"
	listStopped = "stop"
	listEmpty   = "empty"
	pinnedMark  = "p"
	// listTTL outlasts a job's retries; once compared, a list is kept for
	// a run again after a crash.
	listTTL  = 24 * time.Hour
	listKept = time.Hour
)

// AddListed records a page of the job's list. The first page starts it
// again; a later one is dropped if the pages before it are lost, so a list
// with a hole is never taken for one that was read.
func (t *Tracker) AddListed(ctx context.Context, job, list string, first bool, pinned func(int) bool, posts ...int64) error {
	k := key(job, "listed:"+list)
	vals := make([]any, len(posts))
	for i, p := range posts {
		v := strconv.FormatInt(p, 10)
		if pinned(i) {
			v = pinnedMark + v
		}
		vals[i] = v
	}
	pipe := t.r.TxPipeline()
	if first {
		pipe.Del(ctx, k)
	}
	if len(vals) > 0 {
		if first {
			pipe.RPush(ctx, k, vals...)
		} else {
			pipe.RPushX(ctx, k, vals...)
		}
	}
	pipe.PExpire(ctx, k, listTTL)
	_, err := pipe.Exec(ctx)
	return err
}

// DropListed forgets the job's list.
func (t *Tracker) DropListed(ctx context.Context, job, list string) error {
	return t.r.Del(ctx, key(job, "listed:"+list)).Err()
}

// EndListed marks the job's list as read as far as it had to be, or, with
// ended, to its last entry.
func (t *Tracker) EndListed(ctx context.Context, job, list string, ended bool) error {
	mark := listStopped
	if ended {
		mark = listEnded
	}
	return t.r.RPushX(ctx, key(job, "listed:"+list), mark).Err()
}

// EmptyListed records that the job's list has no entry.
func (t *Tracker) EmptyListed(ctx context.Context, job, list string) error {
	k := key(job, "listed:"+list)
	pipe := t.r.TxPipeline()
	pipe.Del(ctx, k)
	pipe.RPush(ctx, k, listEmpty)
	pipe.PExpire(ctx, k, listTTL)
	_, err := pipe.Exec(ctx)
	return err
}

// ReadListed returns the job's list. ok is false when it wasn't read, broke
// off or is lost.
func (t *Tracker) ReadListed(ctx context.Context, job, list string) (l Listed, ok bool, err error) {
	k := key(job, "listed:"+list)
	pipe := t.r.TxPipeline()
	all := pipe.LRange(ctx, k, 0, -1)
	pipe.PExpire(ctx, k, listKept)
	if _, err := pipe.Exec(ctx); err != nil {
		return l, false, err
	}
	for _, v := range all.Val() {
		l.Empty = v == listEmpty
		l.Ended = l.Empty || v == listEnded
		if ok = l.Ended || v == listStopped; ok {
			continue
		}
		to := &l.Posts
		if v[:1] == pinnedMark {
			to, v = &l.Pinned, v[1:]
		}
		pk, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return Listed{}, false, err
		}
		*to = append(*to, pk)
	}
	return l, ok, nil
}

const missing = "missing:"

// Look reserves posts a list no longer shows for who, as Claim does: a post
// is looked for by one visit, and not again before ttl has passed.
func (t *Tracker) Look(ctx context.Context, who string, ttl time.Duration, posts ...int64) ([]bool, error) {
	return t.claim(ctx, missing, who, ttl, posts)
}

// Unnoted are those of the posts that nobody but who has reserved.
func (t *Tracker) Unnoted(ctx context.Context, who string, posts []int64) ([]int64, error) {
	if len(posts) == 0 {
		return nil, nil
	}
	pipe := t.r.Pipeline()
	held := make([]*redis.StringCmd, len(posts))
	for i, p := range posts {
		held[i] = pipe.Get(ctx, missingKey(p))
	}
	_, _ = pipe.Exec(ctx) // a post without a note is an error there; each answer says so itself
	var out []int64
	for i, h := range held {
		switch err := h.Err(); {
		case errors.Is(err, redis.Nil):
		case err != nil:
			return nil, err
		case h.Val() != who:
			continue
		}
		out = append(out, posts[i])
	}
	return out, nil
}

// Looked keeps a post from being looked for again before ttl has passed; 0
// lets the next visit look.
func (t *Tracker) Looked(ctx context.Context, post int64, ttl time.Duration) error {
	if ttl <= 0 {
		return t.r.Del(ctx, missingKey(post)).Err()
	}
	return t.r.Set(ctx, missingKey(post), "looked", ttl).Err()
}

func missingKey(post int64) string {
	return redisx.KeyPrefix + missing + strconv.FormatInt(post, 10)
}

var lookLoadScript = redis.NewScript(`
local n = tonumber(redis.call('GET', KEYS[1]) or '0')
if n >= tonumber(ARGV[1]) then
  return 0
end
redis.call('INCR', KEYS[1])
redis.call('PEXPIRE', KEYS[1], 172800000)
return 1
`)

// LookLoad takes one of the limit page loads that all visits together may
// spend on missing posts on now's UTC day; false when none is left.
func (t *Tracker) LookLoad(ctx context.Context, now time.Time, limit int) (bool, error) {
	n, err := lookLoadScript.Run(ctx, t.r, []string{lookDay(now)}, limit).Int64()
	return n == 1, err
}

// LookLoads is how many of them are taken.
func (t *Tracker) LookLoads(ctx context.Context, now time.Time) (int, error) {
	n, err := t.r.Get(ctx, lookDay(now)).Int()
	if errors.Is(err, redis.Nil) {
		return 0, nil
	}
	return n, err
}

func lookDay(now time.Time) string {
	return redisx.KeyPrefix + "missingloads:" + now.UTC().Format("20060102")
}
