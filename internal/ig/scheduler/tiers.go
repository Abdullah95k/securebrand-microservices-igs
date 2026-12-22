package scheduler

import (
	"context"
	"log/slog"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/abdullah95k/securebrand-microservices-igs/internal/config"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/dispatch"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/metrics"
)

// Tierer places the profiles that are not pinned (adaptive) by their
// posting rate (ig.schedule.tiers): warm at warm_posts_per_day or more over
// auto_window, else long tail. Each is checked every auto_every, and as
// soon as its user pk is known (after its backfill). Pinned and custom
// profiles stay where they were put. Leader only.
type Tierer struct {
	DB  *pgxpool.Pool
	Cfg *config.Config
}

// TierBatch is how many profiles one tick places at most.
const TierBatch = 5000

// Tick places the adaptive profiles due a check and updates the tier
// gauges.
func (t *Tierer) Tick(ctx context.Context) error {
	sc := t.Cfg.IG.Schedule
	tc := sc.Tiers
	if tc.Auto {
		days := tc.AutoWindow.Hours() / 24
		tag, err := t.DB.Exec(ctx, `
			WITH d AS (
				SELECT profile_ref, user_pk FROM profile_schedule
				WHERE adaptive AND user_pk IS NOT NULL
					AND (tier_changed_at IS NULL OR tier_changed_at < now() - $1::int * interval '1 second')
				ORDER BY tier_changed_at NULLS FIRST LIMIT $2 FOR UPDATE SKIP LOCKED
			), r AS (
				SELECT d.profile_ref, (SELECT count(*) FROM post_index i
					WHERE i.owner_pk = d.user_pk AND i.taken_at > now() - $3::int * interval '1 second')::float8 / $4 AS ppd
				FROM d
			), p AS (
				SELECT profile_ref, ppd,
					CASE WHEN ppd >= $5 THEN $6 WHEN $10::float8 > 0 AND ppd * 7 < $10::float8 THEN $11 ELSE $7 END AS tier,
					CASE WHEN ppd >= $5 THEN $8::int WHEN $10::float8 > 0 AND ppd * 7 < $10::float8 THEN $12::int ELSE $9::int END AS secs
				FROM r
			)
			UPDATE profile_schedule s SET posts_per_day = p.ppd, tier = p.tier, interval_seconds = p.secs, tier_changed_at = now(),
				next_run_at = least(s.next_run_at, now() + p.secs * interval '1 second')
			FROM p WHERE s.profile_ref = p.profile_ref`,
			int(tc.AutoEvery.Seconds()), TierBatch, int(tc.AutoWindow.Seconds()), days, tc.WarmPostsPerDay,
			dispatch.TierWarm, dispatch.TierLongTail, int(sc.TierInterval(dispatch.TierWarm).Seconds()),
			int(sc.TierInterval(dispatch.TierLongTail).Seconds()), tc.QuietPostsPerWeek, dispatch.TierQuiet,
			int(sc.TierInterval(dispatch.TierQuiet).Seconds()))
		if err != nil {
			return err
		}
		if n := tag.RowsAffected(); n > 0 {
			slog.Debug("tiers: profiles placed", "count", n)
		}
	}
	if err := t.score(ctx); err != nil {
		return err
	}
	rows, err := t.DB.Query(ctx, `SELECT tier, count(*) FROM profile_schedule WHERE enabled GROUP BY tier`)
	if err != nil {
		return err
	}
	defer rows.Close()
	counts := map[string]float64{}
	for rows.Next() {
		var tier string
		var n int64
		if err := rows.Scan(&tier, &n); err != nil {
			return err
		}
		counts[tier] = float64(n)
	}
	for _, tier := range []string{dispatch.TierHot, dispatch.TierWarm, dispatch.TierLongTail, dispatch.TierQuiet, dispatch.TierLow, dispatch.TierCustom} {
		metrics.ProfilesByTier.WithLabelValues(tier).Set(counts[tier])
	}
	if err := rows.Err(); err != nil {
		return err
	}
	// Late: due for over an hour since its last check that got an answer (an
	// account that is gone was checked too), or since it went hot.
	var hot, late int
	if err := t.DB.QueryRow(ctx, `SELECT count(*), count(*) FILTER (WHERE s.enabled AND (s.paused_until IS NULL OR s.paused_until < now())
			AND greatest(s.created_at, s.tier_changed_at, (SELECT max(j.finished_at) FROM jobs j
				WHERE j.profile_ref = s.profile_ref AND j.created_at > now() - interval '7 days'
					AND (j.status IN ('completed', 'partial') OR (j.counters->>'profiles_unavailable')::bigint > 0)))
				< now() - make_interval(secs => s.interval_seconds + 3600))
		FROM profile_schedule s WHERE s.tier = 'hot'`).Scan(&hot, &late); err != nil {
		return err
	}
	metrics.HotProfiles.Set(float64(hot))
	metrics.HotProfilesLate.Set(float64(late))
	metrics.HotProfilesMax.Set(float64(tc.HotMax))
	return nil
}

// score keeps each enabled profile's account score (owner's D-027): reach
// (log10 of followers, 0 to about 9), relevance (discovery's score against
// the threshold, 0 to 6; an account never vetted counts as at the
// threshold, 3) and activity (log2 of 1 + posts a week). The planner starts
// due runs in score order.
func (t *Tierer) score(ctx context.Context) error {
	thr := t.Cfg.IG.Discovery.Threshold
	if thr <= 0 {
		thr = 1
	}
	_, err := t.DB.Exec(ctx, `
		WITH n AS (
			SELECT s.profile_ref,
				ln(1 + coalesce(p.follower_count, 0)::float8) / ln(10)
				+ 3 * least(coalesce((SELECT c.score FROM discovery_candidates c
						WHERE c.username = lower(substr(s.profile_ref, 3)) OR (s.user_pk IS NOT NULL AND c.user_pk = s.user_pk)
						ORDER BY c.decided_at DESC NULLS LAST LIMIT 1), $1::float8) / $1::float8, 2)
				+ ln(1 + 7 * coalesce(s.posts_per_day, 0)::float8) / ln(2) AS score
			FROM profile_schedule s LEFT JOIN profiles p ON p.user_pk = s.user_pk
			WHERE s.enabled
		)
		UPDATE profile_schedule s SET score = n.score FROM n
		WHERE s.profile_ref = n.profile_ref AND s.score IS DISTINCT FROM n.score`, thr)
	return err
}
