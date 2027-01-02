package stage

import (
	"context"
	"log/slog"
	"maps"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	igv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/ig/v1"
	igstaskv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/igs/task/v1"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/config"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/crawl/jobs"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/owed"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/metrics"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/scrape/detect"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/scrape/session"
)

// The shared addresses (ig.shared) take their tasks from a lane of their
// own, and a task of that lane uses no other address. One that Instagram
// refuses there doesn't move: it waits for the end of the rest and goes on
// through the same address, and when it is refused a second time it is left
// to the next visit. (The regular addresses go on as they always did:
// ig.block_hops.)

// holdLimit is how long a refused task waits for its address. It is longer
// than the longest rest after a refusal; an address that is stopped
// (package shared) is out for a day, and its tasks don't wait for that.
const holdLimit = 3 * time.Hour

// maxRefusals is how often an address may refuse a task's stream.
const maxRefusals = 2

// postLater is when the page of a post left behind is next read: with the
// regular addresses' other owed pages.
const postLater = 24 * time.Hour

func onShared(t *igstaskv1.Task) bool { return t.Lane == igstaskv1.Lane_LANE_SHARED }

// sharedIdentity is a visitor for a task of the shared lane: on any shared
// address, or on the one that refused the task before.
func (d *Deps) sharedIdentity(ctx context.Context, t *igstaskv1.Task) (*session.Identity, error) {
	if x := t.GetHold().GetExit(); x != "" {
		return d.Pool.AcquireAt(ctx, config.SharedTier, x)
	}
	return d.Pool.Acquire(ctx, config.SharedTier)
}

// refused notes on o's task that id's address refused it: how often that
// was, and until when it waits. A request that wasn't sent, as another
// task's refusal rests the address, is no refusal.
func (d *Deps) refused(id *session.Identity, o Outcome) {
	if o.Unsent || o.Next == nil {
		return
	}
	now := time.Now()
	wait := d.Cfg.IG.RateLimitRest
	switch o.Class {
	case detect.Checkpoint:
		wait = d.Cfg.IG.CheckpointRest
	case detect.LoginWall:
		wait = d.Cfg.IG.PageWallRest
	}
	x := id.Endpoint.Exit()
	until := now.Add(wait)
	if end := d.Proxies.RestEnd(x); end.After(until) {
		until = end
	}
	o.Next.Hold = &igstaskv1.Hold{Refusals: o.Next.GetHold().GetRefusals() + 1, Exit: x, Until: timestamppb.New(until), Since: timestamppb.New(now)}
}

// holdLeft is how long t has yet to wait for its address; over is true when
// it waits no more: the address is no longer in use, or out for too long.
func (d *Deps) holdLeft(t *igstaskv1.Task) (left time.Duration, over bool) {
	h := t.GetHold()
	if h.GetExit() == "" {
		return 0, false
	}
	now := time.Now()
	until := h.GetUntil().AsTime()
	if end := d.Proxies.RestEnd(h.Exit); end.After(until) {
		until = end
	}
	if limit := h.GetSince().AsTime().Add(holdLimit); !d.Proxies.Has(config.SharedTier, h.Exit) || now.After(limit) || until.After(limit) {
		return 0, true
	}
	return max(until.Sub(now), 0), false
}

// pauseFor is the retry topic for a wait of left.
func pauseFor(left time.Duration) string {
	if left > time.Minute {
		return "5m"
	}
	return "30s"
}

// sharedOutcome is what becomes of a shared task's run: a first refusal has
// it wait, without that counting as a failed try; a second leaves it.
func (d *Deps) sharedOutcome(ctx context.Context, t *igstaskv1.Task, o Outcome) Outcome {
	switch o.Result {
	case Continue:
		// Its address answered: the rest of the stream goes on wherever
		// there is room. How often it was refused stays.
		if h := o.Next.GetHold(); h != nil {
			h.Exit, h.Until, h.Since = "", nil, nil
		}
		return o
	case Retry:
	default:
		return o
	}
	h := o.Next.GetHold()
	refused := h.GetRefusals() > t.GetHold().GetRefusals()
	if refused && h.Refusals >= maxRefusals {
		return d.leave(ctx, t, o.Counters)
	}
	if refused || o.Unsent || o.Park {
		o.Park = true
		left, _ := d.holdLeft(o.Next)
		o.Delay = pauseFor(left)
		if h.GetExit() != "" {
			o.Next.Attempt = t.Attempt // bounded by holdLimit
		}
	}
	return o
}

// leave ends a shared task that isn't tried again now. What it read is
// stored; the rest is left to the next visit, with the regular addresses:
//   - a check of a new name goes back among the names to check, after a day;
//   - a first read ends its job as partial, and the account's next visit on
//     the schedule reads it;
//   - a post's page is owed (post_pages), from a day later on.
func (d *Deps) leave(ctx context.Context, t *igstaskv1.Task, c map[string]int64) Outcome {
	c = maps.Clone(c)
	if c == nil {
		c = map[string]int64{}
	}
	kind := "first_read"
	switch t.Kind {
	case igstaskv1.Kind_KIND_PROFILE:
		sc := t.GetProfile()
		if !sc.GetVet() {
			c["timelines_truncated"]++
			break
		}
		kind = "check"
		if d.DB == nil {
			break
		}
		// The refusal is the address's, not the name's: it counts as no try.
		if _, err := d.DB.Exec(ctx, `UPDATE discovery_candidates SET vet_after = now() + interval '1 day', attempts = greatest(attempts - 1, 0)
			WHERE username = lower($1)`, sc.Username); err != nil {
			return retry(t, t.Cursor, "30s", "leave a check: "+err.Error(), c)
		}
	case igstaskv1.Kind_KIND_POST:
		kind = "post"
		sc := t.GetPost()
		if sc.Missing || d.DB == nil {
			break // a later visit's list asks again
		}
		if sc.TakenAt == nil {
			sc.TakenAt = timestampFromPK(sc.MediaPk)
		}
		if err := owed.Add(ctx, d.DB, []owed.Post{{MediaPK: sc.MediaPk, UserPK: sc.OwnerPk, OwnerPK: sc.OwnerPk, Shortcode: sc.Shortcode,
			MediaType: sc.MediaType, ProductType: sc.ProductType, FromReels: sc.DiscoveredVia == igv1.DiscoveredVia_DISCOVERED_VIA_REELS,
			TakenAt: sc.TakenAt.AsTime(), Due: time.Now().Add(postLater)}}); err != nil {
			return retry(t, t.Cursor, "30s", "leave a post: "+err.Error(), c)
		}
		c["posts_truncated"]++
		if _, err := d.Jobs.SetPost(ctx, t.JobId, sc.MediaPk, sc.TakenAt.Seconds, sc.ReportedCommentCount, jobs.PostTruncated); err != nil {
			slog.Warn("shared addresses: post state not recorded", "err", err)
		}
	}
	c["left_to_next_visit"]++
	metrics.SharedLeft.WithLabelValues(kind).Inc()
	slog.Info("shared addresses: left to the next visit", "kind", kind, "job", t.JobId, "task", t.TaskId, "exit", t.GetHold().GetExit())
	return done(c)
}
