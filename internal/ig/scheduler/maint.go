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
// collection.coverage.v1. It cancels nothing: a task that turns up later
// still runs, and what it reads is kept.
//
// A job whose tasks wait their turn in the queue shows no activity either
// (a batch of new accounts fills the backfill lane for hours), so one is
// ended only once its lane has no task left from its time, or after
// MaxWait, when the queue no longer keeps such a task.
type Reaper struct {
	DB       *pgxpool.Pool // schema ig
	Jobs     *jobs.Tracker
	Producer *kafka.Producer
	After    time.Duration
	MaxWait  time.Duration
}

// requeue is the most between a job's last activity and the moment its
// tasks are queued: a retry's 5 minutes, up to a quarter more, and the relay.
const requeue = 10 * time.Minute

// laneAt is a lane's queue up to a time.
type laneAt struct {
	lane igstaskv1.Lane
	at   time.Time
}

// waiting reports whether the lane may still hold a task of a job last
// active at last. seen keeps the answers of one tick, to the minute.
func (r *Reaper) waiting(ctx context.Context, lane igstaskv1.Lane, last time.Time, seen map[laneAt]bool) (bool, error) {
	k := laneAt{lane, last.Add(requeue).Truncate(time.Minute).Add(time.Minute)}
	if w, ok := seen[k]; ok {
		return w, nil
	}
	cl := r.Producer.Client()
	w := false
	for _, kind := range []igstaskv1.Kind{igstaskv1.Kind_KIND_PROFILE, igstaskv1.Kind_KIND_POST} {
		topic, _ := topics.TaskTopic(kind, lane)
		stage := "profile"
		if kind == igstaskv1.Kind_KIND_POST {
			stage = "post"
		}
		on, err := kafka.WaitingSince(ctx, cl, r.Producer.Topic(topics.CrawlerGroup(stage, lane)), k.at, r.Producer.Topic(topic))
		if err != nil {
			return false, err
		}
		w = w || on
	}
	if !w {
		var retries []string
		for _, t := range topics.RetryTopics {
			retries = append(retries, r.Producer.Topic(t))
		}
		on, err := kafka.WaitingSince(ctx, cl, r.Producer.Topic(topics.RetryGroup), k.at, retries...)
		if err != nil {
			return false, err
		}
		w = on
	}
	seen[k] = w
	return w, nil
}

// Tick reaps stalled jobs.
func (r *Reaper) Tick(ctx context.Context) error {
	rows, err := r.DB.Query(ctx, `SELECT job_id, lane FROM jobs WHERE status IN ('running','cancelling')
		AND created_at < now() - $1::int * interval '1 second' ORDER BY created_at LIMIT 2000`, int(r.After.Seconds()))
	if err != nil {
		return err
	}
	type open struct {
		ID   uuid.UUID
		Lane int16
	}
	list, err := pgx.CollectRows(rows, pgx.RowToStructByPos[open])
	if err != nil {
		return err
	}
	seen := map[laneAt]bool{}
	for _, j := range list {
		id := j.ID
		st, err := r.Jobs.Status(ctx, id.String())
		if err != nil {
			continue
		}
		var final, reason string
		switch {
		case st.Spawned == 0:
			final, reason = "failed", "job state lost"
		case st.Pending > 0 && time.Since(st.LastActivity) > r.After:
			if r.MaxWait <= 0 || time.Since(st.LastActivity) < r.MaxWait {
				queued, err := r.waiting(ctx, igstaskv1.Lane(j.Lane), st.LastActivity, seen)
				if err != nil {
					return fmt.Errorf("read the queues: %w", err)
				}
				if queued {
					continue
				}
			}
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
		// As the finalizer does: a new account's ID is first known here.
		if end.userPK != nil {
			if _, err := tx.Exec(ctx, `UPDATE jobs SET user_pk = $2 WHERE job_id = $1 AND user_pk IS NULL`, id, end.userPK); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `UPDATE profile_schedule SET user_pk = $2 WHERE last_job_id = $1 AND user_pk IS NULL`, id, end.userPK); err != nil {
				return err
			}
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
