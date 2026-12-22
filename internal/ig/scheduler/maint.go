package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	coveragev1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/coverage/v1"

	igstaskv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/igs/task/v1"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/config"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/crawl/jobs"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/topics"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/kafka"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/metrics"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/store"
)

// Maintenance keeps schema ig's partitions ahead of time and applies the
// retention settings.
type Maintenance struct {
	DB  *pgxpool.Pool // schema ig
	Cfg *config.Config
}

// Tick creates missing partitions and drops expired ones and rows.
func (m *Maintenance) Tick(ctx context.Context) error {
	now := time.Now().UTC()
	n, err := store.IGLayout.EnsurePartitions(ctx, m.DB, now, store.PartitionWindow{
		MonthsBack: m.Cfg.IG.Limits.MaxAgeCapDays/30 + 1, MonthsAhead: max(m.Cfg.Scheduler.PartitionMonthsAhead, 1), DaysBack: 1, DaysAhead: 14})
	if err != nil {
		return err
	}
	if n > 0 {
		slog.Info("igs partitions created", "count", n)
	}
	ret := m.Cfg.Privacy.Retention
	for _, d := range []struct {
		table string
		days  int
	}{{"comments", ret.CommentsDays}, {"post_metrics", ret.MetricsDays}} {
		if d.days <= 0 {
			continue
		}
		dropped, err := store.DropPartitionsBefore(ctx, m.DB, d.table, now.AddDate(0, 0, -d.days))
		if err != nil {
			return err
		}
		if len(dropped) > 0 {
			slog.Info("igs retention: partitions dropped", "table", d.table, "partitions", dropped)
		}
	}
	if ret.JobsDays > 0 {
		if _, err := m.DB.Exec(ctx, `DELETE FROM jobs WHERE job_id IN (SELECT job_id FROM jobs
			WHERE finished_at < now() - make_interval(days => $1) LIMIT 5000)`, ret.JobsDays); err != nil {
			return err
		}
	}
	return nil
}

// Reaper ends jobs that stopped making progress: partial when tasks are
// still pending without activity, failed when their accounting state is
// gone. Like the finalizer, it publishes each one's ig.job.v1 and
// collection.coverage.v1.
type Reaper struct {
	DB       *pgxpool.Pool // schema ig
	Jobs     *jobs.Tracker
	Producer *kafka.Producer
	After    time.Duration
}

// Tick reaps stalled jobs.
func (r *Reaper) Tick(ctx context.Context) error {
	rows, err := r.DB.Query(ctx, `SELECT job_id FROM jobs WHERE status IN ('running','cancelling')
		AND created_at < now() - $1::int * interval '1 second' LIMIT 500`, int(r.After.Seconds()))
	if err != nil {
		return err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
	if err != nil {
		return err
	}
	for _, id := range ids {
		st, err := r.Jobs.Status(ctx, id.String())
		if err != nil {
			continue
		}
		var final, reason string
		switch {
		case st.Spawned == 0:
			final, reason = "failed", "job state lost"
		case st.Pending > 0 && time.Since(st.LastActivity) > r.After:
			final, reason = "partial", "stalled with pending tasks"
		default:
			continue
		}
		// A send that fails would fail for the rest too: they wait for the
		// next tick.
		if err := r.end(ctx, id, final, reason, st); err != nil {
			return fmt.Errorf("reap job %s: %w", id, err)
		}
	}
	return nil
}

// end closes one job and publishes its events in the same transaction: when
// the send fails, or the scheduler stops meanwhile, the job stays open and
// the next tick ends it again, with the same event IDs.
func (r *Reaper) end(ctx context.Context, id uuid.UUID, final, reason string, st jobs.Status) error {
	posts, err := r.Jobs.Posts(ctx, id.String())
	if err != nil {
		return err
	}
	comp, err := completeness(ctx, r.DB, posts, st.Counters)
	if err != nil {
		return err
	}
	eb, _ := json.Marshal(map[string]any{"message": reason, "pending_tasks": st.Pending})
	cb, _ := json.Marshal(st.Counters)
	now := time.Now().UTC()
	end := jobEnd{id: id.String(), status: final, finished: now, counters: st.Counters, comp: comp,
		stalled: &coveragev1.Reason{Class: "stalled", Count: max(st.Pending, 1), Detail: reason}}
	var lane int16
	ended := false
	err = pgx.BeginFunc(ctx, r.DB, func(tx pgx.Tx) error {
		err := tx.QueryRow(ctx, `UPDATE jobs SET status = $2, error = $3, counters = $4, finished_at = $5
			WHERE job_id = $1 AND status IN ('running','cancelling') RETURNING kind, lane, profile_ref, user_pk, created_at`,
			id, final, eb, cb, now).Scan(&end.kind, &lane, &end.ref, &end.userPK, &end.created)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil // ended meanwhile, by the finalizer or a cancellation
		}
		if err != nil {
			return err
		}
		if end.userPK == nil {
			end.userPK = profilePK(ctx, tx, end.ref)
		}
		ended = true
		return send(ctx, sendTimeout, func(ctx context.Context) error { return publishEnd(ctx, r.Producer, end) })
	})
	if err != nil {
		return err
	}
	if ended {
		metrics.Jobs.WithLabelValues(final, topics.LaneName(igstaskv1.Lane(lane))).Inc()
		slog.Warn("igs reaper: job ended", "job", id, "status", final, "reason", reason)
	}
	return nil
}
