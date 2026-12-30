package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/abdullah95k/securebrand-microservices-igs/internal/clients"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/config"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/crawl/jobs"
	igapi "github.com/abdullah95k/securebrand-microservices-igs/internal/ig/api"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/dispatch"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/task"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/kafka"
)

// readLines reads one entry a line from file (- for standard input),
// skipping blank lines and # comments.
func readLines(file string) ([]string, error) {
	if file == "" {
		return nil, errors.New("--file is required")
	}
	in := os.Stdin
	if file != "-" {
		f, err := os.Open(filepath.Clean(file))
		if err != nil {
			return nil, err
		}
		defer func() { _ = f.Close() }()
		in = f
	}
	var out []string
	sc := bufio.NewScanner(in)
	for sc.Scan() {
		if line := strings.TrimSpace(sc.Text()); line != "" && !strings.HasPrefix(line, "#") {
			out = append(out, line)
		}
	}
	return out, sc.Err()
}

// profilesImport registers the profiles of a file (usernames, @names or
// profile links, one a line) for the 3-hourly schedule under an API client
// (--client, by default "igsctl"), and starts each new one's backfill, as
// POST /v1/profiles/bulk does. --max-age-days sets how far back it reads, as
// an account request's backfill_days does.
func profilesImport(ctx context.Context, cfg *config.Config, args []string) error {
	fs := flag.NewFlagSet("profiles import", flag.ExitOnError)
	file := fs.String("file", "", "file of usernames or profile links, one a line (- for standard input)")
	client := fs.String("client", "igsctl", "API client (key prefix) the profiles are registered under; created revoked if missing")
	tier := fs.String("tier", "auto", "hot, warm, long_tail, quiet, or auto (placed by posting rate)")
	every := fs.Duration("interval", 0, "a custom time between scheduled runs, instead of a tier")
	paused := fs.Bool("paused", false, "register without scheduling runs (resume with igsctl profiles resume)")
	noBackfill := fs.Bool("no-backfill", false, "do not start backfills")
	maxAge := fs.Int("max-age-days", 0, "how far back to read each profile, on this backfill and on later full reads (0: ig.limits.max_age_days)")
	listFirst := fs.Bool("list-first", false, "store their posts from their lists and read each one's page once later (ig.list_first); ignored for hot profiles")
	counts := fs.Bool("counts", false, "print numbers only, never a profile's name: a refused entry is given by its place in the list")
	_ = fs.Parse(args)
	var opts dispatch.CrawlOptions
	if *maxAge != 0 {
		opts.MaxAgeDays = maxAge
	}
	if *listFirst {
		if !cfg.IG.ListFirst.Enabled {
			return errors.New("--list-first: ig.list_first.enabled is off, so every page would be read at once")
		}
		opts.ListFirst = listFirst
	}
	if _, err := dispatch.Limits(cfg, opts); err != nil {
		return fmt.Errorf("--max-age-days %d: %w (%d)", *maxAge, err, cfg.IG.Limits.MaxAgeCapDays)
	}
	entries, err := readLines(*file)
	if err != nil {
		return err
	}
	db, err := openDB(ctx, cfg)
	if err != nil {
		return err
	}
	defer db.Close()
	rdb, err := clients.Redis(ctx, cfg)
	if err != nil {
		return err
	}
	defer func() { _ = rdb.Close() }()
	kcfg, err := clients.Kafka(cfg, "-igsctl")
	if err != nil {
		return err
	}
	p, err := kafka.NewProducer(kcfg)
	if err != nil {
		return err
	}
	defer p.Close()
	id, err := dispatch.SystemClient(ctx, db, *client)
	if err != nil {
		return err
	}
	if *every > 0 && *tier == "auto" {
		*tier = ""
	}
	if _, err := dispatch.Place(cfg, *tier, *every); err != nil {
		return err
	}
	reg := dispatch.Registration{ClientID: id, Tier: *tier, Interval: *every, Enabled: !*paused, Options: opts}
	if *noBackfill {
		f := false
		reg.Backfill = &f
	}
	d := &dispatch.Dispatcher{DB: db, Jobs: jobs.New(rdb), Producer: p}
	res := igapi.RegisterAll(ctx, d, cfg, reg, entries)
	if *counts {
		printJSON(countImport(entries, res))
	} else {
		printJSON(res)
	}
	if len(res.Failed) > 0 {
		return errors.New("some profiles could not be registered")
	}
	return nil
}

// importCounts is what profiles import --counts prints. Which profiles are
// in a list can be confidential (D-088), so it holds no entry: a refused one
// is given by its place among the list's entries, from 1 (blank lines and
// comments don't count).
type importCounts struct {
	Entries    int            `json:"entries"`
	Registered int            `json:"registered"`
	Updated    int            `json:"updated"`
	Backfills  int            `json:"backfills"`
	Invalid    []int          `json:"invalid_entries"`
	Failed     []int          `json:"failed_entries"`
	Reasons    map[string]int `json:"failed_reasons"`
}

func countImport(entries []string, res igapi.BulkResult) importCounts {
	c := importCounts{Entries: len(entries), Registered: res.Registered, Updated: res.Updated, Backfills: res.Backfills,
		Invalid: []int{}, Failed: []int{}, Reasons: map[string]int{}}
	for i, e := range entries {
		if why, ok := res.Failed[e]; ok {
			c.Failed = append(c.Failed, i+1)
			c.Reasons[why]++
		} else if slices.Contains(res.Invalid, e) {
			c.Invalid = append(c.Invalid, i+1)
		}
	}
	return c
}

// profilesEnable pauses (enabled false) or resumes the scheduled runs of
// the profiles in a file; their data and registrations stay.
func profilesEnable(ctx context.Context, cfg *config.Config, args []string, enabled bool) error {
	fs := flag.NewFlagSet("profiles pause|resume", flag.ExitOnError)
	file := fs.String("file", "", "file of usernames or profile links, one a line (- for standard input)")
	_ = fs.Parse(args)
	entries, err := readLines(*file)
	if err != nil {
		return err
	}
	db, err := openDB(ctx, cfg)
	if err != nil {
		return err
	}
	defer db.Close()
	var refs, invalid []string
	for _, e := range entries {
		ref, err := task.NormalizeRef(strings.TrimPrefix(e, "@"))
		if err != nil {
			invalid = append(invalid, e)
			continue
		}
		refs = append(refs, ref)
	}
	changed, err := dispatch.SetEnabled(ctx, db, refs, enabled)
	if err != nil {
		return err
	}
	printJSON(map[string]any{"changed": changed, "not_registered": int64(len(refs)) - changed, "invalid": invalid,
		"at": time.Now().UTC()})
	return nil
}

// profilesTier moves the profiles of a file to a tier (hot for a client
// watchlist's accounts, warm, long_tail, or auto to let the posting rate
// place them) or a custom interval.
func profilesTier(ctx context.Context, cfg *config.Config, args []string) error {
	fs := flag.NewFlagSet("profiles tier", flag.ExitOnError)
	file := fs.String("file", "", "file of usernames or profile links, one a line (- for standard input)")
	tier := fs.String("tier", "", "hot, warm, long_tail, quiet or auto")
	every := fs.Duration("interval", 0, "a custom time between scheduled runs, instead of a tier")
	_ = fs.Parse(args)
	if *tier == "" && *every == 0 {
		return errors.New("--tier or --interval is required")
	}
	pl, err := dispatch.Place(cfg, *tier, *every)
	if err != nil {
		return err
	}
	entries, err := readLines(*file)
	if err != nil {
		return err
	}
	db, err := openDB(ctx, cfg)
	if err != nil {
		return err
	}
	defer db.Close()
	var refs, invalid []string
	for _, e := range entries {
		ref, err := task.NormalizeRef(strings.TrimPrefix(e, "@"))
		if err != nil {
			invalid = append(invalid, e)
			continue
		}
		refs = append(refs, ref)
	}
	var n int64
	if err := db.QueryRow(ctx, `SELECT count(*) FROM profile_schedule WHERE profile_ref = ANY($1)`, refs).Scan(&n); err != nil {
		return err
	}
	moved, err := dispatch.SetPlacement(ctx, db, cfg, refs, pl)
	if err != nil {
		return err
	}
	printJSON(map[string]any{"tier": pl.Tier, "interval": pl.Interval.String(), "adaptive": pl.Adaptive, "changed": moved,
		"not_registered": int64(len(refs)) - n, "invalid": invalid})
	return nil
}
