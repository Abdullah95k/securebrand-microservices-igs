package scheduler

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	coveragev1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/coverage/v1"

	commonv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/common/v1"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/config"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/crawl/jobs"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/topics"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/kafka"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/testenv"
)

// finalizing is a finalizer with n jobs whose only task failed, each the
// last run of a schedule that had failed twice before.
func finalizing(t *testing.T, n int) (*Finalizer, []string) {
	t.Helper()
	brokers := testenv.Kafka(t)
	db := testenv.PostgresIG(t)
	ctx := context.Background()
	p, err := kafka.NewProducer(kafka.ClientConfig{Brokers: brokers, ClientID: "finalizer-test", TopicPrefix: testenv.TopicPrefix()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	// Timeout 0: nothing is persisted here, so there is no persister to wait for.
	f := &Finalizer{DB: db, Jobs: jobs.New(testenv.Redis(t)), Producer: p, Cfg: &config.Config{}}
	var ids []string
	for range n {
		id := uuid.New()
		if _, err := db.Exec(ctx, `INSERT INTO jobs (job_id, kind, lane, mode, profile_ref, user_pk, params, status)
			VALUES ($1, 'scheduled', 1, 'incremental', 'id:42', 42, '{}', 'running')`, id); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(ctx, `INSERT INTO profile_schedule (profile_ref, next_run_at, last_job_id, consecutive_failures)
			VALUES ($1::uuid::text, now(), $1, 2)`, id); err != nil {
			t.Fatal(err)
		}
		if err := f.Jobs.Spawn(ctx, id.String(), "a"); err != nil {
			t.Fatal(err)
		}
		if _, err := f.Jobs.Done(ctx, id.String(), "a", map[string]int64{"tasks_failed": 1}); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id.String())
	}
	return f, ids
}

func wantJob(t *testing.T, f *Finalizer, id, status string, failures int) {
	t.Helper()
	var s string
	var n int
	if err := f.DB.QueryRow(context.Background(), `SELECT j.status, p.consecutive_failures FROM jobs j
		JOIN profile_schedule p ON p.last_job_id = j.job_id WHERE j.job_id = $1`, id).Scan(&s, &n); err != nil {
		t.Fatal(err)
	}
	if s != status || n != failures {
		t.Errorf("job is %s with %d failures in a row, want %s with %d", s, n, status, failures)
	}
}

// A job whose events failed to send stays open, with nothing written; the
// next tick sends them and ends it, counted once. Here Kafka took the first
// send but its answer was lost, so they're there twice: with the same IDs.
func TestFinalizerFailedSend(t *testing.T) {
	f, ids := finalizing(t, 1)
	ctx := context.Background()
	before := jobsCounted(t, "failed")
	sends := 0
	f.publish = func(ctx context.Context, j jobEnd) error {
		sends++
		if err := publishEnd(ctx, f.Producer, j); err != nil {
			return err
		}
		if sends == 1 {
			return errors.New("the answer was lost")
		}
		return nil
	}
	if err := f.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	wantJob(t, f, ids[0], "running", 2)
	if n := jobsCounted(t, "failed") - before; n != 0 {
		t.Errorf("an open job counted %v times", n)
	}
	for range 2 { // the second finds nothing left
		if err := f.Tick(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.Finalize(ctx, ids[0]); err != nil { // already ended
		t.Fatal(err)
	}
	wantJob(t, f, ids[0], "failed", 3)
	if n := jobsCounted(t, "failed") - before; n != 1 || sends != 2 {
		t.Errorf("counted %v times after %d sends, want once after 2", n, sends)
	}

	got := map[string][]string{} // topic: event IDs
	cl, err := kgo.NewClient(kgo.SeedBrokers(testenv.Kafka(t)...), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.ConsumeTopics(f.Producer.Topic(topics.Job), f.Producer.Topic(topics.CollectionCoverage)))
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
		fs.EachRecord(func(r *kgo.Record) {
			var m interface {
				proto.Message
				GetEventId() string
			} = &coveragev1.JobCoverage{}
			if r.Topic == f.Producer.Topic(topics.Job) {
				m = &commonv1.JobEvent{}
			}
			if err := proto.Unmarshal(r.Value, m); err != nil {
				t.Error(err)
			}
			got[r.Topic] = append(got[r.Topic], m.GetEventId())
		})
	}
	for _, topic := range []string{topics.Job, topics.CollectionCoverage} {
		if e := got[f.Producer.Topic(topic)]; len(e) != 2 || e[0] == "" || e[0] != e[1] {
			t.Errorf("%s: event IDs %v, want the same one twice", topic, e)
		}
	}
}

// A job whose send hangs holds the others for sendTimeout at most: they
// finish on the next tick, before it is tried again.
func TestFinalizerSlowSend(t *testing.T) {
	f, ids := finalizing(t, 4)
	ctx := context.Background()
	slow, rest := ids[0], ids[1:]
	// The slow one first: the finalize set has no order of its own.
	f.held = map[string]bool{}
	for _, id := range ids {
		f.held[id] = true
	}
	f.pending = []finalBatch{{jobs: slices.Clone(ids), since: time.Now()}}
	var order []string
	f.publish = func(ctx context.Context, j jobEnd) error {
		order = append(order, j.id)
		if j.id != slow {
			return publishEnd(ctx, f.Producer, j)
		}
		if len(order) > 1 {
			return errors.New("still no answer")
		}
		<-ctx.Done()
		return ctx.Err()
	}
	start := time.Now()
	if err := f.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if d := time.Since(start); d > sendTimeout+2*time.Second {
		t.Errorf("the tick took %s with one slow send, want about %s", d, sendTimeout)
	}
	if err := f.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	for _, id := range rest {
		wantJob(t, f, id, "failed", 3)
	}
	wantJob(t, f, slow, "running", 2)
	if want := append(slices.Clone(ids), slow); !slices.Equal(order, want) {
		t.Errorf("sent in order %v, want %v", order, want)
	}
}

// Two finalizers on one job at once (a leader that lost its lease still at
// work): one ends it, and it's sent and counted once.
func TestFinalizerTwiceAtOnce(t *testing.T) {
	f, ids := finalizing(t, 1)
	var mu sync.Mutex
	sends := 0
	f.publish = func(context.Context, jobEnd) error {
		mu.Lock()
		sends++
		mu.Unlock()
		time.Sleep(500 * time.Millisecond) // the other one reads it still open
		return nil
	}
	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() {
			if err := f.Finalize(context.Background(), ids[0]); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	wantJob(t, f, ids[0], "failed", 3)
	if sends != 1 {
		t.Errorf("sent %d times", sends)
	}
}
