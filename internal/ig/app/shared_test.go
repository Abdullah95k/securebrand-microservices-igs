package app

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/abdullah95k/securebrand-microservices-igs/internal/config"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/metrics"
)

// A file of shared addresses that can't be used keeps them out and says so;
// nothing stops for it.
func TestSharedFileUnusable(t *testing.T) {
	cfg := &config.Config{}
	stopped := func() float64 {
		mfs, err := metrics.Registry.Gather()
		if err != nil {
			t.Fatal(err)
		}
		for _, mf := range mfs {
			if mf.GetName() == "igs_shared_stopped" {
				return mf.GetMetric()[0].GetGauge().GetValue() // only the file's is set here
			}
		}
		return -1
	}
	if got := ReadShared(cfg); got != nil {
		t.Errorf("without a file: %d addresses", len(got))
	}
	cfg.IG.Shared = config.IGShared{File: filepath.Join(t.TempDir(), "proxies.yaml"), First: 2}
	if got := ReadShared(cfg); got != nil || stopped() != 1 {
		t.Errorf("a missing file: %d addresses, stopped %v", len(got), stopped())
	}
	if s := ScheduleShared(cfg, nil, nil); s.Addresses != 0 || len(s.Loops) != 0 {
		t.Errorf("a missing file: the scheduler judges %d addresses", s.Addresses)
	}
	if err := os.WriteFile(cfg.IG.Shared.File, []byte("http://u:p@a.test:1\nhttp://u:p@a.test:2\nhttp://u:p@a.test:3\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := ReadShared(cfg); len(got) != 2 || stopped() != 0 {
		t.Errorf("a good file: %d addresses, stopped %v", len(got), stopped())
	}
}
