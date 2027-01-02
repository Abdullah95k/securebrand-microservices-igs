package discovery

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"time"

	igstaskv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/igs/task/v1"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/config"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/shared"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/metrics"
)

// With discovery among ig.shared.work the name checks, and the hashtag and
// place pages, go out through the shared addresses: SharedTick starts them,
// and Tick starts none. They take nothing of the regular addresses, so a
// late schedule doesn't hold them, and ig.discovery.exit_share doesn't
// bound them: the group's own number of page loads does.

const (
	// SharedEvery is how often SharedTick runs.
	SharedEvery = time.Minute
	// sharedOpen is how many checks an address may have open at once.
	sharedOpen = 2
	// sharedResting is the share of resting addresses above which no check
	// starts.
	sharedResting = 0.5
)

// Why no check starts on the shared addresses (igs_shared_held{reason});
// with HoldExitsResting and HoldRestsUnknown.
const (
	holdStopped = "stopped"  // their stop rules stopped the group
	holdNoRules = "no_rules" // nobody applies the stop rules, or the address file is unusable
)

// SharedState is the word of the shared addresses' keeper (shared.Store).
type SharedState interface {
	State(ctx context.Context) (shared.State, error)
}

func (v *Vetter) onShared() bool { return v.Cfg.IG.SharedWork(config.SharedDiscovery) }

// SharedTick starts checks on the shared addresses: a minute's part of
// ig.shared.pages_per_hour, and at most two open for each address. With
// ig.shared.beside every second one goes to the regular addresses, as long
// as these have room for discovery.
func (v *Vetter) SharedTick(ctx context.Context) error {
	if !v.onShared() {
		return nil
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	reason := v.holdShared(ctx)
	v.setSharedHeld(reason)
	if reason != "" {
		return nil
	}
	if err := v.pages(ctx, igstaskv1.Lane_LANE_SHARED); err != nil {
		return fmt.Errorf("discovery: pages: %w", err)
	}
	beside := v.Cfg.IG.Shared.Beside
	regular := ""
	if beside {
		var err error
		if regular, err = v.hold(ctx); err != nil {
			return fmt.Errorf("discovery: schedule check: %w", err)
		}
	}
	open := map[igstaskv1.Lane]int{}
	rows, err := v.DB.Query(ctx, `SELECT lane, count(*) FROM jobs WHERE kind = 'discovery' AND status IN ('queued', 'running', 'finalizing') GROUP BY lane`)
	if err != nil {
		return err
	}
	for rows.Next() {
		var lane int16
		var n int
		if err := rows.Scan(&lane, &n); err != nil {
			rows.Close()
			return err
		}
		open[igstaskv1.Lane(lane)] = n
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	// What a minute allows; parts of a check carry over, unused ones don't.
	minute := float64(v.Cfg.IG.Shared.PagesPerHour) * SharedEvery.Hours()
	v.allowed = min(v.allowed+minute, math.Ceil(minute))
	n := int(v.allowed)
	v.allowed -= float64(n)
	most := sharedOpen * v.SharedAddresses
	var lanes []igstaskv1.Lane
	for range n {
		lane := igstaskv1.Lane_LANE_SHARED
		if beside {
			v.turn++
			if v.turn%2 == 0 {
				lane = igstaskv1.Lane_LANE_P2
			}
		}
		if open[lane] >= most || (lane == igstaskv1.Lane_LANE_P2 && regular != "") {
			continue
		}
		open[lane]++
		lanes = append(lanes, lane)
	}
	if err := v.start(ctx, lanes, recheckSlots(most, v.Cfg.IG.Discovery.RecheckShare)); err != nil {
		return fmt.Errorf("discovery: start checks: %w", err)
	}
	return nil
}

// holdShared reports why no check starts on the shared addresses, or "".
func (v *Vetter) holdShared(ctx context.Context) string {
	if v.Shared == nil || v.SharedAddresses == 0 {
		return holdNoRules
	}
	st, err := v.Shared.State(ctx)
	switch {
	case err != nil:
		return holdNoRules
	case st.Stopped != "":
		return holdStopped
	case v.Rests == nil:
		return ""
	}
	rests, err := v.Rests.Load(ctx)
	if err != nil {
		slog.Warn("discovery: exit rests unreadable; checks wait", "err", err)
		return HoldRestsUnknown
	}
	if float64(restingIn(config.SharedTier, v.SharedAddresses, rests, time.Now())) > sharedResting*float64(v.SharedAddresses) {
		return HoldExitsResting
	}
	return ""
}

func (v *Vetter) setSharedHeld(reason string) {
	for _, r := range []string{holdStopped, holdNoRules, HoldExitsResting, HoldRestsUnknown} {
		val := 0.0
		if r == reason {
			val = 1
		}
		metrics.SharedHeld.WithLabelValues(r).Set(val)
	}
	if reason != v.sharedHeld {
		slog.Info("discovery: checks on the shared addresses", "held", reason, "was", v.sharedHeld)
		v.sharedHeld = reason
	}
}
