package app

import (
	"context"
	"log/slog"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"github.com/abdullah95k/securebrand-microservices-igs/internal/config"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/scheduler"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/shared"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/metrics"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/run"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/scrape/graphql"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/scrape/ratelimit"
)

// sharedNS keeps the shared addresses' counts and ceiling apart from the
// fleet's, under the same prefix.
func sharedNS(cfg *config.Config) string { return cfg.Kafka.TopicPrefix + "shared:" }

// ReadShared reads the shared addresses (ig.shared.file), and reports a file
// that can't be used: they are then left out, which igs_shared_stopped and
// the log say.
func ReadShared(cfg *config.Config) []string {
	if cfg.IG.Shared.File == "" {
		return nil
	}
	list, err := cfg.IG.ReadShared()
	v := 0.0
	if err != nil {
		v = 1
		slog.Error("shared addresses: not used", "err", err)
	} else {
		slog.Info("shared addresses", "used", len(list), "work", cfg.IG.Shared.Work)
	}
	metrics.SharedStopped.WithLabelValues("file").Set(v)
	return list
}

// share sets a crawler up for n shared addresses: their own ceiling, counts,
// page-load pace and breakers, and the gate their tasks wait at. nil without
// them.
func (c *Crawler) share(cfg *config.Config, rdb *redis.Client, n int) *shared.Gate {
	if n == 0 {
		return nil
	}
	g := graphql.Group{}
	if cfg.IG.AIMD.Enabled {
		rep := ratelimit.NewReporter(rdb, sharedNS(cfg))
		ceil := ratelimit.NewCeiling(rdb, sharedNS(cfg), cfg.IG.GlobalRPS)
		g.Outcomes, g.Ceiling = rep, ceil
		c.Components = append(c.Components, rep.Run, ceil.Run)
	}
	c.Deps.GQL.Groups = map[string]graphql.Group{config.SharedTier: g}
	c.Deps.SharedPace = ratelimit.NewRedis(rdb)
	store := shared.NewStore(rdb, cfg.Kafka.TopicPrefix)
	count := &shared.Counter{Store: store}
	c.Deps.Proxies.OnAnswer = count.Observe
	gate := &shared.Gate{Store: store, Free: c.Deps.Proxies.Available, Every: cfg.IG.ExitRestSync}
	c.Components = append(c.Components, count.Run, gate.Run)
	return gate
}

// SharedSchedule is the shared addresses' part of the leader scheduler.
type SharedSchedule struct {
	Addresses int
	Store     *shared.Store
	Loops     []run.Func
}

// ScheduleShared returns the loops that judge the shared addresses; none
// without them.
func ScheduleShared(cfg *config.Config, db *pgxpool.Pool, rdb *redis.Client) SharedSchedule {
	s := SharedSchedule{Addresses: len(ReadShared(cfg)), Store: shared.NewStore(rdb, cfg.Kafka.TopicPrefix)}
	if s.Addresses == 0 {
		return s
	}
	k := &shared.Keeper{DB: db, Store: s.Store, Rests: ratelimit.NewExitRests(rdb, cfg.Kafka.TopicPrefix), N: s.Addresses, Rules: shared.Agreed}
	if cfg.IG.ExitPageLoadsPerDay > 0 {
		k.Pages, k.PageLimit = ratelimit.NewPageLoads(rdb, cfg.Kafka.TopicPrefix), cfg.IG.ExitPageLoadsPerDay
	}
	s.Loops = append(s.Loops, func(ctx context.Context) error { return scheduler.Every(ctx, "shared-addresses", shared.Every, k.Tick) })
	if cfg.IG.AIMD.Enabled {
		aimd := ratelimit.NewController(rdb, sharedNS(cfg), cfg.IG.AIMD, cfg.IG.GlobalRPS)
		aimd.SetGauges(metrics.SharedCeiling, metrics.SharedRPS, metrics.SharedBlockRate)
		s.Loops = append(s.Loops, func(ctx context.Context) error {
			return scheduler.Every(ctx, "shared-aimd", cfg.IG.AIMD.Interval, aimd.Tick)
		})
	}
	return s
}
