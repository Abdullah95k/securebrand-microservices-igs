package stage

import (
	"context"
	"testing"
	"time"

	igstaskv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/igs/task/v1"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/crawl/jobs"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/kafka"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/redisx"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/testenv"
)

// A retry counts as activity of its job, so the reaper looks for the task
// among those queued since; a job without accounting gets none.
func TestRetryIsActivity(t *testing.T) {
	brokers := testenv.Kafka(t)
	rdb := testenv.Redis(t)
	ctx := context.Background()
	p, err := kafka.NewProducer(kafka.ClientConfig{Brokers: brokers, ClientID: "retry-test", TopicPrefix: testenv.TopicPrefix()})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	tracker := jobs.New(rdb)
	w := &Worker{D: &Deps{Jobs: tracker, Producer: p}}
	if err := tracker.Spawn(ctx, "j1", "a"); err != nil {
		t.Fatal(err)
	}
	if err := rdb.Set(ctx, redisx.KeyPrefix+"{job:j1}:last", time.Now().Add(-time.Hour).Unix(), time.Hour).Err(); err != nil {
		t.Fatal(err)
	}
	for _, job := range []string{"j1", "gone"} {
		task := &igstaskv1.Task{TaskId: "a", JobId: job, Kind: igstaskv1.Kind_KIND_POST, Lane: igstaskv1.Lane_LANE_P2}
		if err := w.toRetry(ctx, task, "5m"); err != nil {
			t.Fatal(err)
		}
	}
	if st, err := tracker.Status(ctx, "j1"); err != nil || time.Since(st.LastActivity) > time.Minute || st.Pending != 1 {
		t.Errorf("after a retry: %+v, %v; want activity now and the task still pending", st, err)
	}
	if st, err := tracker.Status(ctx, "gone"); err != nil || !st.LastActivity.IsZero() {
		t.Errorf("a job without accounting: %+v, %v", st, err)
	}
}
