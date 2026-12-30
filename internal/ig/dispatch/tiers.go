package dispatch

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/abdullah95k/securebrand-microservices-igs/internal/config"
)

// Schedule tiers (architecture §8).
const (
	TierHot      = "hot"
	TierWarm     = "warm"
	TierLongTail = "long_tail"
	// TierQuiet holds adaptive profiles posting less than
	// ig.schedule.tiers.quiet_posts_per_week (D-055).
	TierQuiet = "quiet"
	// TierLow holds discovered accounts below the relevance threshold: the
	// planner starts their runs only while every other profile is on time
	// (owner's D-027, "kept but crawled last"). Never adaptive.
	TierLow = "low"
	// TierCustom is a profile given its own interval.
	TierCustom = "custom"
	// TierAuto asks for placement by posting rate (adaptive).
	TierAuto = "auto"
)

// LowTierAge is how far back a low-tier profile's runs read. The tier has no
// backfill (D-027), but its first run finds nothing read before and is a
// full one: without this bound it would read the whole year, on the
// scheduled lane. A profile that reaches the threshold leaves the tier and
// gets its backfill (discovery.Register).
const LowTierAge = 7 * 24 * time.Hour

// MaxInterval is the longest interval a profile may have.
const MaxInterval = 30 * 24 * time.Hour

// Placement is where a profile sits on the schedule.
type Placement struct {
	Tier     string
	Interval time.Duration
	// Adaptive profiles are moved between warm and long tail by their
	// posting rate.
	Adaptive bool
}

// Place resolves a requested tier ("", auto, hot, warm, long_tail) or
// interval to a placement. An interval without a tier (or with custom) is
// a custom placement; neither is auto: long tail until the posting rate
// says otherwise.
func Place(cfg *config.Config, tier string, interval time.Duration) (Placement, error) {
	sc := cfg.IG.Schedule
	switch tier {
	case "", TierAuto, TierCustom:
		if interval > 0 {
			if interval < sc.MinInterval || interval > MaxInterval {
				return Placement{}, fmt.Errorf("the interval must be between %s and %s", sc.MinInterval, MaxInterval)
			}
			return Placement{Tier: TierCustom, Interval: interval}, nil
		}
		if tier == TierCustom {
			return Placement{}, fmt.Errorf("tier custom needs an interval")
		}
		return Placement{Tier: TierLongTail, Interval: sc.TierInterval(TierLongTail), Adaptive: sc.Tiers.Auto}, nil
	case TierHot, TierWarm, TierLongTail, TierQuiet, TierLow:
		if interval > 0 {
			return Placement{}, fmt.Errorf("give a tier or an interval, not both")
		}
		return Placement{Tier: tier, Interval: sc.TierInterval(tier)}, nil
	}
	return Placement{}, fmt.Errorf("tier %q must be hot, warm, long_tail, quiet, low or auto", tier)
}

// ErrHotFull refuses a profile the hot tier has no room for
// (ig.schedule.tiers.hot_max).
var ErrHotFull = errors.New("the hot tier is full (ig.schedule.tiers.hot_max)")

// hotRoom is ErrHotFull when putting refs on the hot tier would exceed its
// cap. Those already on it need no room.
func hotRoom(ctx context.Context, db interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}, cfg *config.Config, refs []string) error {
	most := cfg.IG.Schedule.Tiers.HotMax
	if most <= 0 {
		return nil
	}
	var others int
	if err := db.QueryRow(ctx, `SELECT count(*) FROM profile_schedule WHERE tier = 'hot' AND profile_ref <> ALL($1)`, refs).Scan(&others); err != nil {
		return err
	}
	if others+len(refs) > most {
		return ErrHotFull
	}
	return nil
}

// SetPlacement moves the profiles to pl: a pin, a custom interval, or back
// to placement by posting rate (adaptive, re-placed at the next check).
// A shorter interval brings the next run forward. Profiles already placed so
// are left as they are. It returns how many it moved.
func SetPlacement(ctx context.Context, db *pgxpool.Pool, cfg *config.Config, refs []string, pl Placement) (int64, error) {
	if pl.Tier == TierHot {
		if err := hotRoom(ctx, db, cfg, refs); err != nil {
			return 0, err
		}
	}
	tag, err := db.Exec(ctx, `UPDATE profile_schedule SET tier = $2, interval_seconds = $3::int, adaptive = $4,
			tier_changed_at = CASE WHEN $4 THEN NULL ELSE now() END,
			next_run_at = least(next_run_at, now() + $3::int * interval '1 second')
		WHERE profile_ref = ANY($1) AND NOT (adaptive AND $4)
			AND (tier, interval_seconds, adaptive) IS DISTINCT FROM ($2, $3::int, $4)`, refs, pl.Tier, int(pl.Interval.Seconds()), pl.Adaptive)
	return tag.RowsAffected(), err
}

// SetEnabled pauses or resumes the profiles refs name. Resuming runs a
// profile at its next slot, not at once. It returns how many it changed.
func SetEnabled(ctx context.Context, db *pgxpool.Pool, refs []string, enabled bool) (int64, error) {
	tag, err := db.Exec(ctx, `UPDATE profile_schedule SET enabled = $2,
			next_run_at = CASE WHEN $2 THEN greatest(next_run_at, now() + make_interval(secs => interval_seconds * random() * 0.1)) ELSE next_run_at END
		WHERE profile_ref = ANY($1)`, refs, enabled)
	return tag.RowsAffected(), err
}

// SetListFirst puts the profiles refs name on "list first" (ig.list_first),
// or takes them off it, and returns how many it changed. Their other options
// stay. A post whose page is owed is read either way.
func SetListFirst(ctx context.Context, db *pgxpool.Pool, refs []string, on bool) (int64, error) {
	tag, err := db.Exec(ctx, `UPDATE profile_schedule SET options = CASE WHEN $2 THEN options || '{"list_first": true}' ELSE options - 'list_first' END
		WHERE profile_ref = ANY($1) AND options @> '{"list_first": true}' <> $2`, refs, on)
	return tag.RowsAffected(), err
}
