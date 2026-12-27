package stage

import (
	"strings"
	"testing"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/abdullah95k/securebrand-microservices-igs/configs"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/config"
)

// A finished task is remembered longer than any queue keeps its record, so
// a redelivered one never runs twice; and a job isn't kept waiting for a
// task its queue no longer holds.
func TestQueuesForgetBeforeDoneMarkers(t *testing.T) {
	b, err := configs.FS.ReadFile("ig/topics.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var f struct {
		Topics []struct {
			Name      string        `yaml:"name"`
			Retention time.Duration `yaml:"retention"`
		} `yaml:"topics"`
	}
	if err := yaml.Unmarshal(b, &f); err != nil {
		t.Fatal(err)
	}
	var backfill time.Duration
	n := 0
	for _, tp := range f.Topics {
		if !strings.HasPrefix(tp.Name, "igs.task.") || tp.Name == "igs.task.dlq" { // a replay gives new ids
			continue
		}
		n++
		if tp.Retention <= 0 || tp.Retention >= DoneTTL {
			t.Errorf("%s keeps %s, want less than the done markers' %s", tp.Name, tp.Retention, DoneTTL)
		}
		if strings.HasSuffix(tp.Name, ".p2") && (backfill == 0 || tp.Retention < backfill) {
			backfill = tp.Retention
		}
	}
	if n < 9 {
		t.Fatalf("%d task topics read from ig/topics.yaml", n)
	}
	cfg, err := config.Load("")
	if err != nil {
		t.Fatal(err)
	}
	if w := cfg.Scheduler.ReaperMaxWait; w <= 0 || w > backfill {
		t.Errorf("scheduler.reaper_max_wait %s, want at most the backfill queues' %s", w, backfill)
	}
}
