package stage

import (
	"context"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/common/v1"
	igstaskv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/igs/task/v1"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/config"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/task"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/scrape/detect"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/scrape/proxy"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/scrape/session"
)

// What becomes of a shared task that an address refused: how long it waits
// for it, when it waits no more, and what a run's outcome makes of it.
func TestSharedHold(t *testing.T) {
	proxies, err := proxy.New(config.Proxy{}.WithShared([]string{"http://u:p@203.0.113.10:1", "http://u:p@203.0.113.10:2"}))
	if err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{}
	cfg.IG.RateLimitRest, cfg.IG.CheckpointRest, cfg.IG.PageWallRest = 10*time.Minute, 20*time.Minute, 30*time.Minute
	d := &Deps{Cfg: cfg, Proxies: proxies}
	ctx := context.Background()
	fresh := func() *igstaskv1.Task {
		tk := task.NewProfile("j", igstaskv1.Lane_LANE_SHARED, commonv1.CrawlMode_CRAWL_MODE_FULL, "u:x", 0, nil, &igstaskv1.ProfileScope{Username: "x"})
		tk.Attempt = 4
		return tk
	}
	id := &session.Identity{Endpoint: proxy.Endpoint{Tier: config.SharedTier, Index: 2, URL: "http://u:p@203.0.113.10:2"}}
	blocked := func(tk *igstaskv1.Task, c detect.Class, why string) Outcome {
		o := classOutcome(tk, c, why, "cursor", nil)
		if hops := 0; d.failover(ctx, "profile", &id, o, &hops) {
			t.Fatal("a shared task moved to another address")
		}
		return d.sharedOutcome(ctx, tk, o)
	}
	about := func(h *igstaskv1.Hold, want time.Duration) bool {
		left := time.Until(h.Until.AsTime())
		return left > want-time.Minute && left <= want
	}

	for c, want := range map[detect.Class]time.Duration{detect.RateLimited: 10 * time.Minute, detect.Checkpoint: 20 * time.Minute, detect.LoginWall: 30 * time.Minute} {
		tk := fresh()
		o := blocked(tk, c, "refused")
		h := o.Next.GetHold()
		if o.Result != Retry || !o.Park || o.Delay != "5m" || h.GetRefusals() != 1 || h.GetExit() != "shared#2" || !about(h, want) || o.Next.Attempt != 4 {
			t.Errorf("%v: %+v", c, o)
		}
		if left, over := d.holdLeft(o.Next); over || left < want-time.Minute {
			t.Errorf("%v: %v left, over %v", c, left, over)
		}
	}
	// The address rests longer than that: it waits for the address.
	proxies.Rest(id.Endpoint, time.Hour)
	first := blocked(fresh(), detect.RateLimited, "refused").Next
	if !about(first.Hold, time.Hour) {
		t.Errorf("waits until %v", first.Hold.Until.AsTime())
	}
	// A request that wasn't sent is no refusal.
	if o := blocked(fresh(), detect.RateLimited, session.ErrExitResting.Error()); o.Next.Hold != nil || !o.Park || o.Delay != "30s" {
		t.Errorf("not sent: %+v", o)
	}
	// Answered since: it goes on anywhere, and the count stays. The second
	// refusal ends it.
	next := d.sharedOutcome(ctx, first, Outcome{Result: Continue, Next: task.Continuation(first, "later")}).Next
	if next.Hold.Exit != "" || next.Hold.Refusals != 1 {
		t.Errorf("after an answer: %+v", next.Hold)
	}
	if left, over := d.holdLeft(next); left != 0 || over {
		t.Errorf("after an answer: %v, %v", left, over)
	}
	o := blocked(next, detect.LoginWall, "refused")
	if o.Result != Done || o.Counters["left_to_next_visit"] != 1 || o.Counters["timelines_truncated"] != 1 {
		t.Errorf("a second refusal: %+v", o)
	}
	// It doesn't wait for ever, nor for an address that isn't used any more.
	old := task.Retry(first, "")
	old.Hold.Since = timestamppb.New(time.Now().Add(-holdLimit - time.Minute))
	if _, over := d.holdLeft(old); !over {
		t.Error("still waits after three hours")
	}
	out := task.Retry(first, "")
	proxies.Rest(id.Endpoint, 4*time.Hour)
	if _, over := d.holdLeft(out); !over {
		t.Error("waits for an address that is stopped for longer")
	}
	gone := task.Retry(first, "")
	gone.Hold.Exit = "shared#3"
	if _, over := d.holdLeft(gone); !over {
		t.Error("waits for an address that isn't used any more")
	}
	if task.Replay(first, time.Now()).Hold != nil {
		t.Error("a replayed task still waits")
	}
}
