package stage

import (
	"context"
	"encoding/base64"
	"fmt"
	"log/slog"
	"maps"
	"math/rand/v2"
	"runtime/debug"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	igstaskv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/igs/task/v1"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/crawl/checkpoint"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/crawl/jobs"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/task"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/topics"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/kafka"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/metrics"
)

// Worker runs stage tasks consumed from Kafka.
type Worker struct {
	D      *Deps
	Stages map[igstaskv1.Kind]Stage
	// MaxAttempts bounds retries since a task last advanced its checkpoint;
	// MaxTotalAttempts every retry (0: 10 × MaxAttempts).
	MaxAttempts      uint32
	MaxTotalAttempts uint32
	LeaseTTL         time.Duration
	// RetryScale shortens the retry delays (30s, 5m) by this factor; 0
	// keeps them. Tests only.
	RetryScale float64
}

var stageNames = map[igstaskv1.Kind]string{igstaskv1.Kind_KIND_PROFILE: "profile", igstaskv1.Kind_KIND_POST: "post"}

func stageName(k igstaskv1.Kind) string {
	if n := stageNames[k]; n != "" {
		return n
	}
	return "unknown"
}

// Handle implements kafka.Handler. A task whose run panics is
// dead-lettered, not retried: redelivering it would crash every pod.
func (w *Worker) Handle(ctx context.Context, rec *kgo.Record) (err error) {
	var t igstaskv1.Task
	if err := proto.Unmarshal(rec.Value, &t); err != nil {
		return w.deadLetterRaw(ctx, rec, "undecodable", err.Error())
	}
	defer func() {
		if p := recover(); p != nil {
			slog.Error("task panicked", "task", t.TaskId, "kind", t.Kind.String(), "panic", p, "stack", string(debug.Stack()))
			err = w.deadLetter(ctx, &t, "panic", fmt.Sprint(p), nil)
		}
	}()
	return w.Run(ctx, &t)
}

// Run processes one decoded task.
func (w *Worker) Run(ctx context.Context, t *igstaskv1.Task) error {
	d := w.D
	name := stageName(t.Kind)
	lane := topics.LaneName(t.Lane)
	st, ok := w.Stages[t.Kind]
	if !ok {
		return w.deadLetter(ctx, t, "no_stage", "no stage for kind "+t.Kind.String(), nil)
	}
	slog.Debug("task", "id", t.TaskId, "stage", name, "seq", t.Seq, "attempt", t.Attempt)
	if d.Jobs.Cancelled(ctx, t.JobId) {
		metrics.Tasks.WithLabelValues(name, lane, "cancelled").Inc()
		return w.finishTask(ctx, t, map[string]int64{"cancelled": 1}, false)
	}
	if isDone, err := d.Ckpt.IsDone(ctx, t.TaskId); err != nil {
		return err
	} else if isDone {
		_, err := d.Jobs.Done(ctx, t.JobId, t.TaskId, nil)
		return ignoreUnspawned(err)
	}
	if onShared(t) {
		// Refused before: it waits for the end of its address's rest, in the
		// retry topics, a few minutes at a time.
		if left, over := d.holdLeft(t); left > 0 && !over {
			metrics.Tasks.WithLabelValues(name, lane, "parked").Inc()
			return w.toRetry(ctx, t, pauseFor(left))
		}
	}
	lease, ok, err := d.Ckpt.Acquire(ctx, task.ScopeKey(t), t.LineageId, w.LeaseTTL)
	if err != nil {
		return err
	}
	if !ok {
		metrics.Tasks.WithLabelValues(name, lane, "lease_busy").Inc()
		return w.toRetry(ctx, t, "30s")
	}
	before, _, beforeErr := d.Ckpt.Load(ctx, t.LineageId, t.Seq)
	var out Outcome
	if next, ok := yielded(before); ok && beforeErr == nil {
		// An earlier run of this segment yielded and registered its
		// continuation, then failed to hand it over: hand over the same
		// one rather than read on (which could end the stream without it
		// and leave the registered continuation pending for good).
		out = Outcome{Result: Continue, Next: next, Counters: maps.Clone(before.Counters)}
	} else if _, over := d.holdLeft(t); onShared(t) && over {
		out = d.leave(ctx, t, before.Counters)
	} else {
		start := time.Now()
		out = st.Run(ctx, t)
		metrics.TaskSeconds.WithLabelValues(name).Observe(time.Since(start).Seconds())
		if onShared(t) {
			out = d.sharedOutcome(ctx, t, out)
		}
	}
	if out.Result == Continue && out.Next != nil {
		if err := w.recordYield(ctx, t, out); err != nil {
			lease.Release(ctx)
			return err
		}
	}
	lease.Release(ctx)

	switch out.Result {
	case Done:
		metrics.Tasks.WithLabelValues(name, lane, "done").Inc()
		if err := d.spawn(ctx, out.FollowUps...); err != nil {
			return err
		}
		return w.finish(ctx, t, out.Counters)
	case Continue:
		metrics.Tasks.WithLabelValues(name, lane, "yield").Inc()
		if err := d.spawn(ctx, append([]*igstaskv1.Task{out.Next}, out.FollowUps...)...); err != nil {
			return err
		}
		return w.finish(ctx, t, out.Counters)
	case Retry:
		next := out.Next
		after, _, afterErr := d.Ckpt.Load(ctx, t.LineageId, t.Seq)
		progressed := beforeErr == nil && afterErr == nil && (after.Cursor != before.Cursor || after.Pages > before.Pages)
		delay := retryPlan(t, next, out, progressed)
		if reason := w.exhausted(next); reason != "" {
			metrics.Tasks.WithLabelValues(name, lane, "failed").Inc()
			slog.Warn("task failed after retries", "stage", name, "job", t.JobId, "task", t.TaskId,
				"attempts", next.Attempt, "stalls", next.Stalls, "reason", out.Reason)
			return w.deadLetter(ctx, t, reason, out.Reason, out.Counters)
		}
		if afterErr == nil && t.JobId != "" {
			if cost := unsaved(costCounters(out.Counters), after.Counters); len(cost) > 0 {
				if err := d.Jobs.AddCounters(ctx, t.JobId, cost); err != nil {
					slog.Debug("jobs: retry counters", "job", t.JobId, "err", err)
				}
			}
		}
		outcome := "retry"
		if out.Park {
			outcome = "parked"
		}
		metrics.Tasks.WithLabelValues(name, lane, outcome).Inc()
		metrics.Retries.WithLabelValues(name, delay).Inc()
		slog.Debug("task retry", "stage", name, "task", t.TaskId, "attempt", next.Attempt, "stalls", next.Stalls,
			"delay", delay, "parked", out.Park, "reason", out.Reason)
		return w.toRetry(ctx, next, delay)
	default:
		metrics.Tasks.WithLabelValues(name, lane, "failed").Inc()
		return w.deadLetter(ctx, t, "permanent", out.Reason, out.Counters)
	}
}

var costKeys = []string{"requests", "wire_bytes", "blocked", "soft_errors", "transport_errors", "drift", "identity_hops"}

// retryPlan counts next's stalls and picks its retry topic. A run that
// moved its checkpoint forward starts counting again; a park (every exit
// resting) counts nothing. The first retry without progress waits 30
// seconds, later ones 5 minutes: with ig's default max_attempts of 5, a task
// that gets nowhere is dead-lettered after about 15 minutes, not 2.
func retryPlan(t, next *igstaskv1.Task, out Outcome, progressed bool) string {
	switch {
	case out.Park:
		next.Stalls = t.Stalls
	case progressed:
		next.Stalls = 0
	default:
		next.Stalls = t.Stalls + 1
	}
	if out.Delay == "5m" || next.Stalls >= 2 {
		return "5m"
	}
	return "30s"
}

func unsaved(c, saved map[string]int64) map[string]int64 {
	out := map[string]int64{}
	for k, v := range c {
		if d := v - saved[k]; d > 0 {
			out[k] = d
		}
	}
	return out
}

func costCounters(c map[string]int64) map[string]int64 {
	out := map[string]int64{}
	for _, k := range costKeys {
		if v := c[k]; v != 0 {
			out[k] = v
		}
	}
	return out
}

func (w *Worker) exhausted(next *igstaskv1.Task) string {
	total := w.MaxTotalAttempts
	if total == 0 {
		total = 10 * w.MaxAttempts
	}
	switch {
	case next.Stalls >= w.MaxAttempts:
		return "max_attempts"
	case next.Attempt >= total:
		return "max_total_attempts"
	}
	return ""
}

// DoneTTL is how long a finished task's id is remembered, so a redelivered
// record of it is skipped: longer than igs's task topics keep a record
// (24h for crawl tasks, 72h for backfills and media, configs/ig/topics.yaml), and well
// short of fbs's 7 days. The done markers are most of igs's Valkey keys.
const DoneTTL = 96 * time.Hour

// finish marks a task that ran to its end (done or yielded) done, drops
// its segment's checkpoint, and records it in job accounting.
func (w *Worker) finish(ctx context.Context, t *igstaskv1.Task, c map[string]int64) error {
	return w.finishTask(ctx, t, c, true)
}

// finishTask marks t done (dropping its checkpoint with drop) and records
// it in job accounting. A cancelled or dead-lettered task keeps its
// checkpoint for a DLQ replay of the same segment.
func (w *Worker) finishTask(ctx context.Context, t *igstaskv1.Task, c map[string]int64, drop bool) error {
	if err := w.D.Ckpt.Complete(ctx, t.TaskId, t.LineageId, t.Seq, DoneTTL, drop); err != nil {
		return err
	}
	_, err := w.D.Jobs.Done(ctx, t.JobId, t.TaskId, c)
	return ignoreUnspawned(err)
}

func (w *Worker) toRetry(ctx context.Context, t *igstaskv1.Task, delay string) error {
	topic, wait := topics.Retry30s, 30*time.Second
	if delay == "5m" {
		topic, wait = topics.Retry5m, 5*time.Minute
	}
	if w.RetryScale > 0 {
		wait = time.Duration(float64(wait) * w.RetryScale)
	}
	// Up to a quarter more, so tasks blocked together do not all come back
	// together.
	wait += rand.N(wait/4 + 1)
	orig, _ := topics.TaskTopic(t.Kind, t.Lane)
	notBefore := time.Now().Add(wait).UnixMilli()
	rec, err := w.D.Producer.Record(topic, task.ScopeKey(t), t,
		kgo.RecordHeader{Key: kafka.HeaderOrigTopic, Value: []byte(orig)},
		kgo.RecordHeader{Key: kafka.HeaderNotBefore, Value: []byte(strconv.FormatInt(notBefore, 10))})
	if err != nil {
		return err
	}
	// The reaper goes by the job's last activity to tell whether its tasks
	// are still queued: this one is queued anew.
	if err := w.D.Jobs.Touch(ctx, t.JobId); err != nil {
		slog.Debug("jobs: touch", "job", t.JobId, "err", err)
	}
	return w.D.Producer.ProduceSync(ctx, rec)
}

// deadLetter parks t on the DLQ with its (unprefixed) origin topic and
// finishes it in job accounting.
func (w *Worker) deadLetter(ctx context.Context, t *igstaskv1.Task, reason, detail string, c map[string]int64) error {
	metrics.DLQ.WithLabelValues(stageName(t.Kind), reason).Inc()
	orig, _ := topics.TaskTopic(t.Kind, t.Lane)
	rec, err := w.D.Producer.Record(topics.DLQ, task.ScopeKey(t), t,
		kgo.RecordHeader{Key: kafka.HeaderOrigTopic, Value: []byte(orig)},
		kgo.RecordHeader{Key: kafka.HeaderReason, Value: []byte(reason)},
		kgo.RecordHeader{Key: kafka.HeaderError, Value: []byte(truncate(detail, 1000))})
	if err != nil {
		return err
	}
	if err := w.D.Producer.ProduceSync(ctx, rec); err != nil {
		return err
	}
	c = maps.Clone(c)
	if c == nil {
		c = map[string]int64{}
	}
	c["tasks_failed"]++
	if t.Kind == igstaskv1.Kind_KIND_POST {
		_ = w.D.Jobs.UpdatePostState(ctx, t.JobId, t.GetPost().GetMediaPk(), jobs.PostFailed)
	}
	return w.finishTask(ctx, t, c, false)
}

func (w *Worker) deadLetterRaw(ctx context.Context, rec *kgo.Record, reason, detail string) error {
	metrics.DLQ.WithLabelValues("unknown", reason).Inc()
	out := &kgo.Record{Topic: w.D.Producer.Topic(topics.DLQ), Key: rec.Key, Value: rec.Value, Headers: []kgo.RecordHeader{
		{Key: kafka.HeaderOrigTopic, Value: []byte(strings.TrimPrefix(rec.Topic, w.D.Producer.Topic("")))},
		{Key: kafka.HeaderReason, Value: []byte(reason)},
		{Key: kafka.HeaderError, Value: []byte(truncate(detail, 1000))},
	}}
	return w.D.Producer.ProduceSync(ctx, out)
}

func ignoreUnspawned(err error) error {
	if err != nil {
		slog.Debug("jobs: done", "err", err)
	}
	return nil
}

// truncate cuts s to at most n bytes, on a character boundary.
func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

// saveCkpt saves a segment's resume point with its counters so far.
func (d *Deps) saveCkpt(ctx context.Context, t *igstaskv1.Task, st checkpoint.State, c map[string]int64) error {
	st.Counters = maps.Clone(c)
	return d.Ckpt.Save(ctx, t.LineageId, t.Seq, st)
}

// RetryRelay moves parked tasks back to their original topic once due.
type RetryRelay struct {
	Producer *kafka.Producer
}

func (r *RetryRelay) Handle(ctx context.Context, rec *kgo.Record) error {
	orig := kafka.HeaderValue(rec, kafka.HeaderOrigTopic)
	if orig == "" {
		return nil
	}
	if nb, err := strconv.ParseInt(kafka.HeaderValue(rec, kafka.HeaderNotBefore), 10, 64); err == nil {
		if wait := time.Until(time.UnixMilli(nb)); wait > 0 {
			t := time.NewTimer(wait)
			defer t.Stop()
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-t.C:
			}
		}
	}
	out := &kgo.Record{Topic: r.Producer.Topic(orig), Key: rec.Key, Value: rec.Value}
	for _, h := range rec.Headers {
		if h.Key == kafka.HeaderType || h.Key == kafka.HeaderContentType || h.Key == kafka.HeaderTraceParent {
			out.Headers = append(out.Headers, h)
		}
	}
	if err := r.Producer.ProduceSync(ctx, out); err != nil {
		return fmt.Errorf("retry relay: %w", err)
	}
	return nil
}

// nextKey holds, in a segment's checkpoint, the continuation it yielded.
const nextKey = "_next"

// recordYield saves the continuation in the segment's checkpoint before
// it is registered and produced, so that a run of the segment again hands
// over the same continuation (yielded).
func (w *Worker) recordYield(ctx context.Context, t *igstaskv1.Task, out Outcome) error {
	st, _, err := w.D.Ckpt.Load(ctx, t.LineageId, t.Seq)
	if err != nil {
		return err
	}
	b, err := proto.Marshal(out.Next)
	if err != nil {
		return err
	}
	if st.Extra == nil {
		st.Extra = map[string]string{}
	}
	st.Extra[nextKey] = base64.StdEncoding.EncodeToString(b)
	st.Counters = maps.Clone(out.Counters)
	return w.D.Ckpt.Save(ctx, t.LineageId, t.Seq, st)
}

// yielded returns the continuation a segment's checkpoint recorded.
func yielded(st checkpoint.State) (*igstaskv1.Task, bool) {
	enc := st.Extra[nextKey]
	if enc == "" {
		return nil, false
	}
	b, err := base64.StdEncoding.DecodeString(enc)
	if err != nil {
		return nil, false
	}
	var next igstaskv1.Task
	if proto.Unmarshal(b, &next) != nil || next.TaskId == "" {
		return nil, false
	}
	return &next, true
}
