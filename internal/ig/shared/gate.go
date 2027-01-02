package shared

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/abdullah95k/securebrand-microservices-igs/internal/config"
)

// Gate lets a crawler start tasks of the shared addresses only while the
// keeper lets the group be used and at least one address doesn't rest. What
// it holds back stays in its queue: nothing of it goes to the regular
// addresses. It implements kafka.Slots.
type Gate struct {
	Store *Store
	// Free reports whether a tier has an address that doesn't rest
	// (proxy.Pool.Available).
	Free func(tier string) bool
	// Every is how often the keeper's word is read (default 10s).
	Every time.Duration

	open atomic.Bool
	said string
}

// Open reports whether tasks may start.
func (g *Gate) Open() bool { return g.open.Load() && g.Free(config.SharedTier) }

// Acquire waits until tasks may start; false when ctx ended first.
func (g *Gate) Acquire(ctx context.Context) bool {
	for !g.Open() {
		select {
		case <-ctx.Done():
			return false
		case <-time.After(min(time.Second, g.every())):
		}
	}
	return ctx.Err() == nil
}

// Release implements kafka.Slots: the places themselves are the consumer's.
func (g *Gate) Release() {}

func (g *Gate) every() time.Duration {
	if g.Every <= 0 {
		return 10 * time.Second
	}
	return g.Every
}

// Run reads the keeper's word until ctx ends. A word that can't be read is
// none: the addresses wait.
func (g *Gate) Run(ctx context.Context) error {
	t := time.NewTicker(g.every())
	defer t.Stop()
	for {
		st, err := g.Store.State(ctx)
		if ctx.Err() != nil {
			return nil
		}
		said := st.Stopped
		if err != nil {
			said = err.Error()
		}
		if was := g.open.Swap(said == ""); was != (said == "") || said != g.said {
			g.said = said
			slog.Info("shared addresses", "used", said == "", "why", said)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
	}
}
