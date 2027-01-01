package e2e

import (
	"context"
	"testing"
	"time"

	"github.com/abdullah95k/securebrand-microservices-igs/internal/config"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/dispatch"
)

// A post that talks about a rate limit isn't one: its page is read like any
// other, and no address rests because of its words.
func TestPageThatSaysRateLimit(t *testing.T) {
	sp := spec()
	sp.GatedEvery = 0
	s := Start(t, Options{Spec: sp, Exits: 6, Config: func(c *config.Config) {
		c.IG.RateLimitRest = 20 * time.Second
	}})
	s.StartScheduler()
	acc := s.World.Profiles()[0]
	acc.Posts[2].Caption = "the rate limit of a loan. Please wait a few minutes, I was temporarily blocked"
	rests := func() (n float64) {
		for _, x := range []string{"isp#1", "isp#2", "isp#3", "isp#4", "isp#5", "isp#6"} {
			n += counter("igs_exit_rests_total", map[string]string{"tier": "isp", "reason": "rate_limited", "exit": x})
		}
		return n
	}
	before := rests()
	registerPlain(t, s, acc.Username)
	if n := rests() - before; n != 0 {
		t.Errorf("%v rests for one post's words, want none", n)
	}
	truth, _ := s.World.Truth(acc.Username, time.Now().AddDate(-1, 0, 0))
	checkTruth(t, s, truth)
}

// registerPlain registers an account with the defaults and waits for its
// first read's end.
func registerPlain(t *testing.T, s *Stack, username string) {
	t.Helper()
	ctx := context.Background()
	id, err := dispatch.SystemClient(ctx, s.DB, "igsctl")
	if err != nil {
		t.Fatal(err)
	}
	r, err := s.Dispatch.Register(ctx, s.Cfg, dispatch.Registration{ClientID: id, Ref: "u:" + username, Tier: "warm", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	s.WaitStatus(t, r.Backfill.ID.String(), 2*time.Minute)
}
