// Command igs-scheduler runs igs's leader-elected control loops over schema
// ig: the planner (scheduled runs every ig.schedule.interval, the profile
// itself every ig.schedule.profile_refresh, comment refreshes of recent
// posts), the job finalizer, the reaper, partition maintenance, AIMD and
// consumer-lag gauges, and the erasure requests.
package main

import (
	"context"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"

	"github.com/abdullah95k/securebrand-microservices-igs/internal/clients"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/config"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/crawl/jobs"
	igapp "github.com/abdullah95k/securebrand-microservices-igs/internal/ig/app"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/discovery"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/dispatch"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/fbcand"
	iggdpr "github.com/abdullah95k/securebrand-microservices-igs/internal/ig/gdpr"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/requests"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/scheduler"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/topics"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/keywords"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/httpserver"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/kafka"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/leader"
	plog "github.com/abdullah95k/securebrand-microservices-igs/internal/platform/log"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/metrics"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/pg"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/run"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/scrape/ratelimit"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/store"
)

// leaderLease is the scheduler's lease (ig.leases): one scheduler leads.
const leaderLease = "igs-scheduler"

func main() {
	fs := flag.NewFlagSet("igs-scheduler", flag.ExitOnError)
	cfg := config.MustLoadFromFlags(fs, os.Args[1:])
	plog.Setup("igs-scheduler", cfg.Log.Level, cfg.Log.Format)
	if err := runScheduler(context.Background(), cfg); err != nil {
		slog.Error("igs-scheduler exited", "err", err)
		os.Exit(1)
	}
}

func runScheduler(ctx context.Context, cfg *config.Config) error {
	// The ops server first: opening the stores can take minutes.
	ops := httpserver.NewOps(cfg.HTTP.OpsAddr)
	stopOps, err := ops.Start()
	if err != nil {
		return err
	}
	defer stopOps()
	db, err := pg.OpenSchema(ctx, cfg.Postgres.DSN, cfg.Postgres.MaxConns, store.IGSchema, pg.WithCA(cfg.Postgres.CAPEM), pg.Pooled(cfg.Postgres.Pooled))
	if err != nil {
		return err
	}
	defer db.Close()
	rdb, err := clients.Redis(ctx, cfg)
	if err != nil {
		return err
	}
	defer func() { _ = rdb.Close() }()
	kcfg, err := clients.Kafka(cfg, "-igs-scheduler")
	if err != nil {
		return err
	}
	producer, err := kafka.NewProducer(kcfg)
	if err != nil {
		return err
	}
	defer producer.Close()
	tracker := jobs.New(rdb)
	disp := &dispatch.Dispatcher{DB: db, Jobs: tracker, Producer: producer}
	planner := &scheduler.Planner{DB: db, Dispatch: disp, Cfg: cfg, Redis: rdb}
	fin := &scheduler.Finalizer{DB: db, Jobs: tracker, Producer: producer, Cfg: cfg, Timeout: cfg.Scheduler.FinalizeTimeout}
	reaper := &scheduler.Reaper{DB: db, Jobs: tracker, Producer: producer, After: cfg.Scheduler.ReaperAfter,
		MaxWait: cfg.Scheduler.ReaperMaxWait}
	maint := &scheduler.Maintenance{DB: db, Cfg: cfg}
	tierer := &scheduler.Tierer{DB: db, Cfg: cfg}
	lag := &scheduler.LagGauges{Admin: kadm.NewClient(producer.Client()), Prefix: cfg.Kafka.TopicPrefix}
	// Crawlers learn of an erasure within suppression_refresh; what they sent
	// before that is stored within minutes.
	eraser := &iggdpr.Eraser{DB: db, Producer: producer, HMACKey: []byte(cfg.IG.Privacy.AuthorHMACKey), Mode: cfg.IG.Erasure.Mode,
		Settle: cfg.Crawler.SuppressionRefresh + 10*time.Minute, KeptRaw: cfg.S3.Endpoint != ""}
	if cfg.S3.Endpoint != "" {
		if eraser.S3, err = igapp.OpenS3(ctx, cfg, cfg.S3.MediaBucket); err != nil {
			return err
		}
	}
	sweep := &iggdpr.RawSweep{DB: db, Bucket: cfg.S3.RawBucket, HMACKey: eraser.HMACKey, Every: 24 * time.Hour,
		Prefixes: []string{cfg.S3.RawKeepPrefix, cfg.S3.RawSamplePrefix, cfg.S3.RawPrefix}}
	if cfg.S3.Endpoint != "" {
		// Without the raw bucket the scheduler runs on, and erasures wait.
		if sweep.S3, err = igapp.OpenS3(ctx, cfg, cfg.S3.RawBucket); err != nil {
			slog.Error("igs raw sweep: no raw bucket: erasures stay applied, without an answer", "err", err)
		}
	}
	pages := &scheduler.Pages{DB: db, Dispatch: disp, Cfg: cfg}
	if cfg.IG.ShareExitRests {
		pages.Rests = ratelimit.NewExitRests(rdb, cfg.Kafka.TopicPrefix)
	}
	loops := []run.Func{
		func(ctx context.Context) error { return scheduler.Every(ctx, "maintenance", time.Hour, maint.Tick) },
		func(ctx context.Context) error {
			return scheduler.Every(ctx, "planner", cfg.Scheduler.PlannerInterval, planner.Tick)
		},
		func(ctx context.Context) error {
			return scheduler.Every(ctx, "finalizer", cfg.Scheduler.FinalizerInterval, fin.Tick)
		},
		func(ctx context.Context) error { return scheduler.Every(ctx, "reaper", time.Minute, reaper.Tick) },
		// Also with ig.list_first off: what is owed stays owed.
		func(ctx context.Context) error {
			return scheduler.Every(ctx, "pages", scheduler.PagesEvery, pages.Tick)
		},
		func(ctx context.Context) error { return scheduler.Every(ctx, "tiers", 5*time.Minute, tierer.Tick) },
		func(ctx context.Context) error { return scheduler.Every(ctx, "consumer-lag", 30*time.Second, lag.Tick) },
		func(ctx context.Context) error { return scheduler.Every(ctx, "erasure", 10*time.Second, eraser.Tick) },
	}
	if sweep.S3 != nil {
		loops = append(loops, func(ctx context.Context) error { return scheduler.Every(ctx, "raw-sweep", time.Minute, sweep.Tick) })
	}
	if cfg.IG.AIMD.Enabled {
		aimd := ratelimit.NewController(rdb, cfg.Kafka.TopicPrefix, cfg.IG.AIMD, cfg.IG.GlobalRPS)
		loops = append(loops, func(ctx context.Context) error { return scheduler.Every(ctx, "aimd", cfg.IG.AIMD.Interval, aimd.Tick) })
	}
	sh := igapp.ScheduleShared(cfg, db, rdb)
	loops = append(loops, sh.Loops...)
	if cfg.IG.Discovery.Enabled {
		vetter := &discovery.Vetter{DB: db, Dispatch: disp, Cfg: cfg, Candidates: igapp.CandidatePublisher(producer)}
		if cfg.IG.ShareExitRests {
			vetter.Rests = ratelimit.NewExitRests(rdb, cfg.Kafka.TopicPrefix)
		}
		if sh.Addresses > 0 {
			vetter.Shared, vetter.SharedAddresses = sh.Store, sh.Addresses
		}
		loops = append(loops, func(ctx context.Context) error {
			return scheduler.Every(ctx, "discovery", cfg.IG.Discovery.Interval, vetter.Tick)
		}, func(ctx context.Context) error {
			return scheduler.Every(ctx, "shared-checks", discovery.SharedEvery, vetter.SharedTick)
		}, func(ctx context.Context) error {
			return keywords.Watch(ctx, db, discovery.KeywordsRefresh, discovery.UseKeywords)
		})
		if f := cfg.IG.Discovery.KeywordFile; f != "" {
			loops = append(loops, func(ctx context.Context) error { return keywords.WatchFile(ctx, db, f, time.Minute) })
		}
		if cfg.IG.Discovery.AnalysisIntake {
			// analysis's compacted topics (D-027), a new consumer each term.
			for _, c := range []struct {
				group, topic string
				h            kafka.Handler
			}{
				{discovery.VariantsGroup, topics.AnalysisKeywordVariants, (&discovery.VariantsIntake{DB: db}).Handle},
				{discovery.ScoresGroup, topics.AnalysisCandidateScore, (&discovery.ScoresIntake{DB: db}).Handle},
				{discovery.DiscoveredGroup, topics.AnalysisDiscoveredKeywords, (&discovery.DiscoveredIntake{DB: db}).Handle},
			} {
				loops = append(loops, func(ctx context.Context) error {
					cons, err := kafka.NewConsumer(kafka.ConsumerConfig{ClientConfig: kcfg, Group: c.group, Topics: []string{c.topic},
						MaxInflight: 1, DrainTimeout: 20 * time.Second}, c.h)
					if err != nil {
						return err
					}
					return cons.Run(ctx)
				})
			}
		}
		if cfg.IG.Discovery.CandidateIntake {
			// Candidates for Instagram from the other collectors (D-027):
			// a new consumer each leadership term, as a consumer runs once.
			in := &discovery.CandidateIntake{DB: db, Cfg: cfg.IG.Discovery}
			loops = append(loops, func(ctx context.Context) error {
				c, err := kafka.NewConsumer(kafka.ConsumerConfig{ClientConfig: kcfg, Group: discovery.CandidateGroup,
					Topics: []string{topics.DiscoveryCandidate}, MaxInflight: 4, DrainTimeout: 20 * time.Second}, in.Handle)
				if err != nil {
					return err
				}
				return c.Run(ctx)
			})
		}
	}
	if cfg.IG.Erasure.Intake {
		// Erasure requests for Instagram accounts (D-098), carried out by
		// the eraser: a new consumer each leadership term.
		in := &iggdpr.Intake{DB: db, HMACKey: []byte(cfg.IG.Privacy.AuthorHMACKey)}
		loops = append(loops, func(ctx context.Context) error {
			c, err := kafka.NewConsumer(kafka.ConsumerConfig{ClientConfig: kcfg, Group: iggdpr.LifecycleGroup,
				Topics: []string{topics.LifecycleErasure}, MaxInflight: 1, DrainTimeout: 20 * time.Second}, in.Handle)
			if err != nil {
				return err
			}
			return c.Run(ctx)
		})
	}
	if cfg.IG.AccountRequests.Enabled {
		// The platform's account requests (REQ-019 item 4.3), applied by the
		// leader alone, one at a time.
		// A consumer runs once (Run closes it), and the loops start again
		// each time the lease comes back: each term gets its own consumer.
		h := &requests.Handler{DB: db, Dispatch: disp, Cfg: cfg}
		loops = append(loops, func(ctx context.Context) error {
			c, err := kafka.NewConsumer(kafka.ConsumerConfig{ClientConfig: kcfg, Group: requests.Group,
				Topics: []string{topics.RegistryAccountRequest}, MaxInflight: 1, DrainTimeout: 20 * time.Second}, h.Handle)
			if err != nil {
				return err
			}
			return c.Run(ctx)
		})
	}
	if f := cfg.IG.FBCandidates; f.Enabled {
		// Facebook links for the Facebook collector (D-065).
		s := &fbcand.Sender{DB: db, Cfg: f, HTTP: &http.Client{Timeout: f.Timeout}}
		loops = append(loops, func(ctx context.Context) error { return scheduler.Every(ctx, "fb-candidates", f.Interval, s.Tick) })
	}
	if cfg.IG.BudgetOn() {
		budget := ratelimit.NewBudgetController(rdb, cfg.Kafka.TopicPrefix, cfg.IG.Budget)
		loops = append(loops, func(ctx context.Context) error {
			return scheduler.Every(ctx, "budget", cfg.IG.Budget.Interval, budget.Tick)
		})
	}
	ops.AddCheck("postgres", db.Ping)
	ops.AddCheck("redis", func(ctx context.Context) error { return rdb.Ping(ctx).Err() })
	ops.AddCheck("kafka", producer.Ping)
	return run.Group(ctx, ops.Run, func(ctx context.Context) error {
		return leader.Run(ctx, db, leaderLease, func(ctx context.Context) error {
			metrics.SchedulerLeader.Set(1)
			defer metrics.SchedulerLeader.Set(0)
			return run.Group(ctx, loops...)
		})
	})
}
