package scheduler

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	dto "github.com/prometheus/client_model/go"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	coveragev1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/coverage/v1"

	commonv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/common/v1"
	igstaskv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/igs/task/v1"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/crawl/jobs"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/topics"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/kafka"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/metrics"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/redisx"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/testenv"
)

// jobsCounted is igs_jobs_total of a status, on the lane the tests' jobs use.
func jobsCounted(t *testing.T, status string) float64 {
	t.Helper()
	var m dto.Metric
	if err := metrics.Jobs.WithLabelValues(status, topics.LaneName(igstaskv1.Lane(1))).Write(&m); err != nil {
		t.Fatal(err)
	}
	return m.GetCounter().GetValue()
}

// A job the reaper ends appears once on ig.job.v1 and once on
// collection.coverage.v1, with class "stalled" and why, and is
// counted once in igs_jobs_total. While the events
// can't be sent the job stays open, and the next tick ends it.
func TestReaperPublishes(t *testing.T) {
	brokers := testenv.Kafka(t)
	db := testenv.PostgresIG(t)
	tracker := jobs.New(testenv.Redis(t))
	ctx := context.Background()
	cfg := kafka.ClientConfig{Brokers: brokers, ClientID: "reaper-test", TopicPrefix: testenv.TopicPrefix()}
	producer := func() *kafka.Producer {
		p, err := kafka.NewProducer(cfg)
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	stalled, lost, fresh := uuid.New(), uuid.New(), uuid.New()
	for id, age := range map[uuid.UUID]string{stalled: "1 hour", lost: "1 hour", fresh: "-1 hour"} {
		if _, err := db.Exec(ctx, `INSERT INTO jobs (job_id, kind, lane, mode, profile_ref, user_pk, params, status, created_at)
			VALUES ($1, 'scheduled', 1, 'incremental', 'id:42', 42, '{}', 'running', now() - $2::text::interval)`, id, age); err != nil {
			t.Fatal(err)
		}
	}
	// Two tasks, one done; then no activity for longer than After.
	if err := tracker.Spawn(ctx, stalled.String(), "a", "b"); err != nil {
		t.Fatal(err)
	}
	if _, err := tracker.Done(ctx, stalled.String(), "a", map[string]int64{"posts": 3, "blocked": 2}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(2100 * time.Millisecond) // the tracker keeps whole seconds
	statuses := func() map[uuid.UUID]string {
		out := map[uuid.UUID]string{}
		for _, id := range []uuid.UUID{stalled, lost, fresh} {
			var s string
			if err := db.QueryRow(ctx, `SELECT status FROM jobs WHERE job_id = $1`, id).Scan(&s); err != nil {
				t.Fatal(err)
			}
			out[id] = s
		}
		return out
	}

	partial, failed := jobsCounted(t, "partial"), jobsCounted(t, "failed")
	broken := producer()
	broken.Close()
	r := &Reaper{DB: db, Jobs: tracker, Producer: broken, After: time.Second}
	if err := r.Tick(ctx); err == nil {
		t.Error("a failed send gave no error")
	}
	for id, s := range statuses() {
		if s != "running" {
			t.Errorf("job %s is %s after a failed send, want still running", id, s)
		}
	}
	if p, f := jobsCounted(t, "partial")-partial, jobsCounted(t, "failed")-failed; p != 0 || f != 0 {
		t.Errorf("counted %v partial and %v failed for jobs still open", p, f)
	}

	good := producer()
	defer good.Close()
	r.Producer = good
	for range 2 { // the second tick finds nothing left to end
		if err := r.Tick(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if s := statuses(); s[stalled] != "partial" || s[lost] != "failed" || s[fresh] != "running" {
		t.Errorf("statuses %v", s)
	}
	if p, f := jobsCounted(t, "partial")-partial, jobsCounted(t, "failed")-failed; p != 1 || f != 1 {
		t.Errorf("counted %v partial and %v failed, want each job once", p, f)
	}

	cov, evs := map[string]*coveragev1.JobCoverage{}, map[string]*commonv1.JobEvent{}
	n := 0
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.ConsumeTopics(good.Topic(topics.Job), good.Topic(topics.CollectionCoverage)))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	for {
		pctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		fs := cl.PollFetches(pctx)
		cancel()
		if fs.NumRecords() == 0 {
			break
		}
		fs.EachRecord(func(rec *kgo.Record) {
			n++
			if rec.Topic == good.Topic(topics.Job) {
				m := &commonv1.JobEvent{}
				if err := proto.Unmarshal(rec.Value, m); err != nil {
					t.Error(err)
				}
				evs[string(rec.Key)] = m
				return
			}
			m := &coveragev1.JobCoverage{}
			if err := proto.Unmarshal(rec.Value, m); err != nil {
				t.Error(err)
			}
			cov[string(rec.Key)] = m
		})
	}
	if n != 4 {
		t.Errorf("%d records, want each job once on each topic", n)
	}
	for id, want := range map[uuid.UUID]struct {
		status coveragev1.JobStatus
		detail string
	}{
		stalled: {coveragev1.JobStatus_JOB_STATUS_PARTIAL, "stalled with pending tasks"},
		lost:    {coveragev1.JobStatus_JOB_STATUS_FAILED, "job state lost"},
	} {
		c, e := cov[id.String()], evs[id.String()]
		if c == nil || e == nil {
			t.Fatalf("job %s: coverage %v, event %v", id, c, e)
		}
		last := &coveragev1.Reason{}
		if len(c.Reasons) > 0 {
			last = c.Reasons[len(c.Reasons)-1]
		}
		if c.JobId != id.String() || c.JobCount != 1 || c.Status != want.status || c.SubjectId != "ig:account:42" ||
			c.Kind != coveragev1.JobKind_JOB_KIND_SCHEDULED || c.FinishedAt == nil ||
			last.Class != "stalled" || last.Count != 1 || last.Detail != want.detail {
			t.Errorf("coverage %+v", c)
		}
		if e.JobId != id.String() || e.SubjectId != 42 || len(e.Errors) != 1 || e.Errors[0] != want.detail || e.FinishedAt == nil {
			t.Errorf("event %+v", e)
		}
	}
	if c := cov[stalled.String()]; c.Counters["posts"] != 3 || len(c.Reasons) != 2 || c.Reasons[0].Class != "rate_limited" {
		t.Errorf("what the stalled job did collect: %+v", c)
	}
}

// A job whose tasks still wait in its lane's queue, or in a retry's, is not
// stalled: the first reads of a batch of new accounts wait for hours. It is
// once the queue has moved past its time, and after MaxWait in any case.
func TestReaperLeavesQueuedJobs(t *testing.T) {
	brokers := testenv.Kafka(t)
	db := testenv.PostgresIG(t)
	rdb := testenv.Redis(t)
	tracker := jobs.New(rdb)
	ctx := context.Background()
	p, err := kafka.NewProducer(kafka.ClientConfig{Brokers: brokers, ClientID: "reaper-test", TopicPrefix: testenv.TopicPrefix()})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	r := &Reaper{DB: db, Jobs: tracker, Producer: p, After: 30 * time.Minute, MaxWait: 24 * time.Hour}
	const p1, p2 = igstaskv1.Lane_LANE_P1, igstaskv1.Lane_LANE_P2

	// A job of a new account with one task pending, last active idle ago.
	job := func(ref string, lane igstaskv1.Lane, idle time.Duration) uuid.UUID {
		t.Helper()
		id := uuid.New()
		if _, err := db.Exec(ctx, `INSERT INTO jobs (job_id, kind, lane, mode, profile_ref, params, status, created_at)
			VALUES ($1, 'backfill', $2, 'full', $3, '{}', 'running', now() - interval '26 hours')`, id, int16(lane), ref); err != nil {
			t.Fatal(err)
		}
		if err := tracker.Spawn(ctx, id.String(), "a"); err != nil {
			t.Fatal(err)
		}
		if err := rdb.Set(ctx, redisx.KeyPrefix+"{job:"+id.String()+"}:last", time.Now().Add(-idle).Unix(), time.Hour).Err(); err != nil {
			t.Fatal(err)
		}
		return id
	}
	queue := func(topic string, age time.Duration) {
		t.Helper()
		rec, err := p.Record(topic, "k", &igstaskv1.Task{TaskId: "a"})
		if err != nil {
			t.Fatal(err)
		}
		rec.Timestamp = time.Now().Add(-age)
		if err := p.ProduceSync(ctx, rec); err != nil {
			t.Fatal(err)
		}
	}
	adm := kadm.NewClient(p.Client())
	finish := func(group string, topic string) { // the group works off what the topic holds
		t.Helper()
		ends, err := adm.ListEndOffsets(ctx, p.Topic(topic))
		if err != nil {
			t.Fatal(err)
		}
		if err := adm.CommitAllOffsets(ctx, p.Topic(group), ends.Offsets()); err != nil {
			t.Fatal(err)
		}
	}
	tick := func(want map[uuid.UUID]string) {
		t.Helper()
		if err := r.Tick(ctx); err != nil {
			t.Fatal(err)
		}
		for id, w := range want {
			var s, ref string
			if err := db.QueryRow(ctx, `SELECT status, profile_ref FROM jobs WHERE job_id = $1`, id).Scan(&s, &ref); err != nil {
				t.Fatal(err)
			}
			if s != w {
				t.Errorf("%s is %s, want %s", ref, s, w)
			}
		}
	}
	postP1, _ := topics.TaskTopic(igstaskv1.Kind_KIND_POST, p1)
	postP2, _ := topics.TaskTopic(igstaskv1.Kind_KIND_POST, p2)
	queue(postP2, time.Hour)     // the waiting job's own
	queue(postP1, 5*time.Minute) // a later job's
	waiting, lost, tooLong := job("u:waiting", p2, time.Hour), job("u:lost", p1, time.Hour), job("u:toolong", p2, 25*time.Hour)
	if _, err := db.Exec(ctx, `INSERT INTO profile_schedule (profile_ref, last_job_id, next_run_at) VALUES ('u:waiting', $1, now())`, waiting); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, `INSERT INTO profiles (user_pk, username, author_key) VALUES (42, 'Waiting', '\x42')`); err != nil {
		t.Fatal(err)
	}
	tick(map[uuid.UUID]string{waiting: "running", lost: "partial", tooLong: "partial"})

	finish(topics.CrawlerGroup("post", p2), postP2)
	queue(postP2, 5*time.Minute)
	queue(topics.Retry5m, 58*time.Minute) // blocked at its first try
	tick(map[uuid.UUID]string{waiting: "running"})

	finish(topics.RetryGroup, topics.Retry5m)
	tick(map[uuid.UUID]string{waiting: "partial"})
	var onJob, onSchedule *int64
	if err := db.QueryRow(ctx, `SELECT j.user_pk, s.user_pk FROM jobs j JOIN profile_schedule s ON s.last_job_id = j.job_id
		WHERE j.job_id = $1`, waiting).Scan(&onJob, &onSchedule); err != nil {
		t.Fatal(err)
	}
	if onJob == nil || *onJob != 42 || onSchedule == nil || *onSchedule != 42 {
		t.Errorf("the account's ID: job %v, schedule %v, want 42 on both", onJob, onSchedule)
	}
}
