// Package scheduler runs igs's control loops (leader only): the planner
// that starts each registered profile's scheduled run (D2: every 3 hours,
// the profile itself daily) with the due comment refreshes of its recent
// posts, the finalizer that turns finished jobs terminal and publishes
// ig.job.v1, the reaper for stalled jobs, and partition maintenance.
package scheduler

import (
	"context"
	"encoding/json"
	"log/slog"
	"math"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/common/v1"
	igv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/ig/v1"
	igstaskv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/igs/task/v1"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/config"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/dispatch"
	plog "github.com/abdullah95k/securebrand-microservices-igs/internal/platform/log"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/metrics"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/scrape/ratelimit"
)

// Every runs fn every interval until ctx is done, logging errors.
func Every(ctx context.Context, name string, interval time.Duration, fn func(context.Context) error) error {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		if err := fn(ctx); err != nil && ctx.Err() == nil {
			slog.Warn("igs scheduler: loop failed", "loop", name, "err", err)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
	}
}

// Planner starts the scheduled runs of registered profiles. DB is a pool on
// schema ig. With Redis set, it reads the daily budget's state and
// stretches every run's interval as it says.
type Planner struct {
	DB       *pgxpool.Pool
	Dispatch *dispatch.Dispatcher
	Cfg      *config.Config
	Redis    *redis.Client

	// onTime: no other profile is behind, so the low tier may run.
	onTime bool
}

type due struct {
	ref      string
	userPK   *int64
	options  []byte
	maxAge   *int
	maxPosts *int64
	lastJob  *uuid.UUID
	refresh  bool
	interval int
	tier     string
}

// account names the profile in logs by its pk, never its username.
func (d due) account() slog.Attr {
	var pk int64
	if d.userPK != nil {
		pk = *d.userPK
	}
	return plog.Account(pk, d.ref)
}

// Tick takes every due profile, scheduler.planner_batch at a time, and
// starts its run, until none is due or the tick has run for
// scheduler.planner_interval: no number of profiles is too many for one
// tick to keep up with, short of the database. A failing profile backs
// off: its interval doubles per consecutive failure, up to 30 days. A hot
// one keeps its interval (D-088: clients' accounts are checked hourly, also
// right after an outage). What rests after a rate limit or a login wall is
// the exit, in the crawler, whichever account asks.
func (p *Planner) Tick(ctx context.Context) error {
	stretch := 1.0
	if p.Redis != nil && p.Cfg.IG.BudgetOn() {
		if st, err := ratelimit.LoadBudgetState(ctx, p.Redis, p.Cfg.Kafka.TopicPrefix); err == nil && st.Stretch > 1 {
			stretch = st.Stretch
		}
	}
	behind, err := Behind(ctx, p.DB, p.Cfg.IG.Schedule.MinInterval)
	if err != nil {
		return err
	}
	p.onTime = !behind
	batch := max(p.Cfg.Scheduler.PlannerBatch, 1)
	start := time.Now()
	for {
		n, err := p.batch(ctx, batch, stretch)
		if err != nil {
			return err
		}
		if n < batch || ctx.Err() != nil || time.Since(start) > p.Cfg.Scheduler.PlannerInterval {
			break
		}
	}
	var lag float64
	_ = p.DB.QueryRow(ctx, `SELECT coalesce(extract(epoch FROM now() - min(next_run_at)), 0) FROM profile_schedule
		WHERE enabled AND next_run_at <= now() AND tier <> 'low'`).Scan(&lag)
	metrics.ScheduleLag.WithLabelValues("ig").Set(math.Max(lag, 0))
	return nil
}

// Behind reports whether regular collection is behind: a profile outside
// the low tier, enabled and not paused, overdue by its own interval (and
// by floor), or a scheduled run still queued or running a full interval
// after it started. The low tier runs only while it is not (D-027), and
// discovery holds its vets.
func Behind(ctx context.Context, db *pgxpool.Pool, floor time.Duration) (bool, error) {
	var behind bool
	err := db.QueryRow(ctx, `SELECT EXISTS (
			SELECT 1 FROM profile_schedule
			WHERE enabled AND next_run_at < now() - $1::int * interval '1 second'
				AND next_run_at < now() - make_interval(secs => interval_seconds)
				AND (paused_until IS NULL OR paused_until < now()) AND tier <> 'low')
		OR EXISTS (
			SELECT 1 FROM jobs j JOIN profile_schedule s ON s.profile_ref = j.profile_ref AND s.last_job_id = j.job_id
			WHERE j.status IN ('queued', 'running', 'finalizing') AND j.kind = 'scheduled' AND s.tier <> 'low'
				AND j.created_at < now() - make_interval(secs => s.interval_seconds))`, int(floor.Seconds())).Scan(&behind)
	return behind, err
}

// batch starts the runs of up to n due profiles and returns how many were
// due. stretch multiplies each one's next interval (the budget's).
func (p *Planner) batch(ctx context.Context, n int, stretch float64) (int, error) {
	g := p.Cfg.IG.Schedule
	rows, err := p.DB.Query(ctx, `
		WITH d AS (
			SELECT profile_ref FROM profile_schedule
			WHERE enabled AND next_run_at <= now() AND (paused_until IS NULL OR paused_until < now())
				AND (tier <> 'low' OR $4)
			ORDER BY score DESC NULLS LAST, next_run_at LIMIT $1 FOR UPDATE SKIP LOCKED
		)
		UPDATE profile_schedule s SET
			next_run_at = now() + make_interval(secs => s.interval_seconds * $3::float8
				* CASE WHEN s.tier = 'hot' THEN 1 ELSE least(power(2, s.consecutive_failures), 2592000.0 / s.interval_seconds) END
				* (1 + (random() * 2 - 1) * $2)),
			last_run_at = now()
		FROM d WHERE s.profile_ref = d.profile_ref
		RETURNING s.profile_ref, s.user_pk, s.options, s.max_age_days, s.max_posts, s.last_job_id,
			coalesce(s.next_profile_read_at <= now(), true), s.interval_seconds, s.tier`,
		n, g.Jitter, stretch, p.onTime)
	if err != nil {
		return 0, err
	}
	list, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (due, error) {
		var d due
		return d, r.Scan(&d.ref, &d.userPK, &d.options, &d.maxAge, &d.maxPosts, &d.lastJob, &d.refresh, &d.interval, &d.tier)
	})
	if err != nil {
		return 0, err
	}
	for _, d := range list {
		if d.lastJob != nil {
			var st string
			if err := p.DB.QueryRow(ctx, `SELECT status FROM jobs WHERE job_id = $1`, *d.lastJob).Scan(&st); err == nil &&
				(st == "running" || st == "finalizing" || st == "cancelling") {
				continue // the previous run is still going: skip this slot
			}
		}
		var o dispatch.CrawlOptions
		if len(d.options) > 0 {
			_ = json.Unmarshal(d.options, &o)
		}
		if d.maxAge != nil && *d.maxAge > 0 {
			o.MaxAgeDays = d.maxAge
		}
		if d.maxPosts != nil {
			o.MaxPosts = d.maxPosts
		}
		lim, err := dispatch.Limits(p.Cfg, o)
		if err != nil {
			slog.Warn("planner: stored options rejected; using the defaults", d.account(), "err", err)
			lim, _ = dispatch.Limits(p.Cfg, dispatch.CrawlOptions{})
		}
		if age := int64(dispatch.LowTierAge.Seconds()); d.tier == dispatch.TierLow && (lim.MaxAgeSeconds == 0 || lim.MaxAgeSeconds > age) {
			lim.MaxAgeSeconds = age
		}
		if d.tier == dispatch.TierHot {
			lim.ListFirst = false // a client's account is read at once
		}
		var posts []dispatch.PostRoot
		var refreshed []int64
		// On list first each post's page is read once, by Pages, and not here.
		hot := d.tier == dispatch.TierHot && g.HotComments.EveryCheckFor > 0
		if d.userPK != nil && lim.IncludeComments && !lim.ListFirst && g.PostRefreshPerRun > 0 {
			if posts, refreshed, err = p.dueRefreshes(ctx, *d.userPK, hot, d.interval); err != nil {
				slog.Warn("planner: post refreshes", d.account(), "err", err)
				posts, refreshed = nil, nil
			}
		}
		var rechecked []recheck
		if d.userPK != nil && !lim.ListFirst && g.PostRecheckAfter > 0 && g.PostRecheckPerRun > 0 {
			rcs, err := p.dueRechecks(ctx, *d.userPK)
			if err != nil {
				slog.Warn("planner: post re-reads", d.account(), "err", err)
			}
			for _, r := range rcs {
				posts = append(posts, r.root)
				rechecked = append(rechecked, r)
			}
		}
		j, _, err := p.Dispatch.Create(ctx, dispatch.Request{Kind: dispatch.KindScheduled, Lane: igstaskv1.Lane_LANE_P1,
			Mode: "auto", ProfileRef: d.ref, Limits: lim, RefreshProfile: d.refresh, Posts: posts})
		if err != nil {
			slog.Warn("planner: dispatch failed", d.account(), "err", err)
			continue // the refreshes stay due
		}
		if _, err := p.DB.Exec(ctx, `UPDATE profile_schedule SET last_job_id = $2,
				next_profile_read_at = CASE WHEN $3 THEN now() + $4::int * interval '1 second' ELSE next_profile_read_at END
			WHERE profile_ref = $1`, d.ref, j.ID, d.refresh, int(g.ProfileRefresh.Seconds())); err != nil {
			return 0, err
		}
		if len(refreshed) > 0 {
			// The next refresh waits twice as long as the last: comments come
			// fast while a post is new and slow down after. A hot profile's
			// posts go by their age (dueRefreshes) and don't slow down; the
			// waits start from one interval if the profile leaves the tier.
			if _, err := p.DB.Exec(ctx, `UPDATE post_refresh SET last_refresh_at = now(),
					refreshes = refreshes + CASE WHEN $3 THEN 0 ELSE 1 END,
					next_refresh_at = now() + make_interval(secs => $2::int * CASE WHEN $3 THEN 1 ELSE power(2, least(refreshes, 10)) END)
				WHERE media_pk = ANY($1)`, refreshed, d.interval, hot); err != nil {
				return 0, err
			}
		}
		if len(rechecked) > 0 {
			taken := make([]time.Time, len(rechecked))
			pks := make([]int64, len(rechecked))
			for i, r := range rechecked {
				taken[i], pks[i] = r.taken, r.root.Scope.MediaPk
			}
			if _, err := p.DB.Exec(ctx, `UPDATE posts p SET rechecked_at = now()
				FROM unnest($1::timestamptz[], $2::bigint[]) AS d(taken, media)
				WHERE p.taken_at = d.taken AND p.media_pk = d.media`, taken, pks); err != nil {
				return 0, err
			}
		}
	}
	return len(list), nil
}

// recheck is a post due its 30-day re-read.
type recheck struct {
	root  dispatch.PostRoot
	taken time.Time
}

// dueRechecks returns the profile's posts due their one full re-read
// (ig.schedule.post_recheck_after old, for a week after that), newest
// first, at most post_recheck_per_run, as full post tasks: the page shows
// whether the post still exists, and every comment is read, so the job's
// end can tell which were deleted.
func (p *Planner) dueRechecks(ctx context.Context, userPK int64) ([]recheck, error) {
	g := p.Cfg.IG.Schedule
	after := int(g.PostRecheckAfter.Seconds())
	rows, err := p.DB.Query(ctx, `SELECT p.media_pk, i.shortcode, p.taken_at, p.permalink, p.comment_count, coalesce(p.discovered_via, '')
		FROM posts p JOIN post_index i ON i.media_pk = p.media_pk AND i.taken_at = p.taken_at
		WHERE p.owner_pk = $1 AND p.status = 'visible' AND p.kind <> 'highlight' AND p.rechecked_at IS NULL
		  AND p.taken_at <= now() - $2::int * interval '1 second'
		  AND p.taken_at > now() - ($2::int + 604800) * interval '1 second'
		ORDER BY p.taken_at DESC LIMIT $3`, userPK, after, g.PostRecheckPerRun)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []recheck
	for rows.Next() {
		var pk int64
		var code string
		var taken time.Time
		var link *string
		var count *int64
		var via string
		if err := rows.Scan(&pk, &code, &taken, &link, &count, &via); err != nil {
			return nil, err
		}
		sc := &igstaskv1.PostScope{MediaPk: pk, Shortcode: code, OwnerPk: userPK, TakenAt: timestamppb.New(taken), DiscoveredVia: foundIn(via)}
		if link != nil {
			sc.Permalink = *link
		}
		if count != nil {
			sc.ReportedCommentCount = *count
		}
		out = append(out, recheck{root: dispatch.PostRoot{Scope: sc, Mode: commonv1.CrawlMode_CRAWL_MODE_FULL}, taken: taken})
	}
	return out, rows.Err()
}

// foundIn keeps a post that only the reels tab shows known as such when it
// is read again; every other post is the grid's.
func foundIn(via string) igv1.DiscoveredVia {
	if via == "reels" {
		return igv1.DiscoveredVia_DISCOVERED_VIA_REELS
	}
	return igv1.DiscoveredVia_DISCOVERED_VIA_UNSPECIFIED
}

// dueRefreshes returns the profile's posts due a comment refresh (newest
// first, at most ig.schedule.post_refresh_per_run), as post tasks. Those of
// a hot profile, checked every interval seconds, are due by their age
// (ig.schedule.hot_comments); half an interval early counts as due, so a
// check just short of then_every isn't put off to the next.
func (p *Planner) dueRefreshes(ctx context.Context, userPK int64, hot bool, interval int) ([]dispatch.PostRoot, []int64, error) {
	g := p.Cfg.IG.Schedule
	rows, err := p.DB.Query(ctx, `SELECT r.media_pk, i.shortcode, i.taken_at, r.last_comment_count, p.permalink, p.comment_count, coalesce(p.discovered_via, '')
		FROM post_refresh r JOIN post_index i ON i.media_pk = r.media_pk
		LEFT JOIN posts p ON p.taken_at = i.taken_at AND p.media_pk = r.media_pk
		WHERE r.user_pk = $1 AND r.taken_at > now() - $2::int * interval '1 second'
			AND CASE WHEN NOT $4 THEN r.next_refresh_at <= now()
				WHEN r.taken_at > now() - $5::int * interval '1 second' THEN true
				ELSE coalesce(r.last_refresh_at <= now() + $8::int * interval '0.5 second'
					- CASE WHEN r.taken_at > now() - $6::int * interval '1 second' THEN $7::int ELSE 86400 END * interval '1 second', true) END
		ORDER BY r.taken_at DESC LIMIT $3`, userPK, int(g.PostRefreshWindow.Seconds()), g.PostRefreshPerRun, hot,
		int(g.HotComments.EveryCheckFor.Seconds()), int(g.HotComments.ThenFor.Seconds()), int(g.HotComments.ThenEvery.Seconds()), interval)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	var out []dispatch.PostRoot
	var pks []int64
	for rows.Next() {
		var pk int64
		var code string
		var taken time.Time
		var last, count *int64
		var link *string
		var via string
		if err := rows.Scan(&pk, &code, &taken, &last, &link, &count, &via); err != nil {
			return nil, nil, err
		}
		sc := &igstaskv1.PostScope{MediaPk: pk, Shortcode: code, OwnerPk: userPK, TakenAt: timestamppb.New(taken), DetailKnown: true, DiscoveredVia: foundIn(via)}
		if link != nil {
			sc.Permalink = *link
		}
		if count != nil {
			sc.ReportedCommentCount = *count
		}
		out = append(out, dispatch.PostRoot{Scope: sc})
		pks = append(pks, pk)
	}
	return out, pks, rows.Err()
}
