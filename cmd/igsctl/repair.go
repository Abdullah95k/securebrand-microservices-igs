package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/abdullah95k/securebrand-microservices-igs/internal/config"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/persist"
)

// repairTimes puts every comment under its post's one time and joins those
// stored twice (until 27 December 2026 the comments past a post's first page
// were stored under the time in its pk). It only counts unless --apply is
// given, and leaves posts stored twice alone unless --posts is. It prints counts, never an id or a text, and publishes nothing.
func repairTimes(ctx context.Context, cfg *config.Config, args []string) error {
	fs := flag.NewFlagSet("repair times", flag.ExitOnError)
	apply := fs.Bool("apply", false, "move and join the rows (without it they are only counted)")
	posts := fs.Bool("posts", false, "also join posts stored twice, not only comments")
	batch := fs.Int("batch", 50, "posts in one transaction")
	pause := fs.Duration("pause", 200*time.Millisecond, "rest between two transactions with --apply")
	_ = fs.Parse(args)
	if fs.NArg() > 0 {
		return fmt.Errorf("unknown argument %q", fs.Arg(0))
	}
	db, err := openDB(ctx, cfg)
	if err != nil {
		return err
	}
	defer db.Close()
	last := time.Now()
	r, err := persist.RepairTimes(ctx, db, persist.TimeRepairOptions{Apply: *apply, Posts: *posts, Batch: *batch, Pause: *pause}, func(r persist.TimeRepair) {
		if time.Since(last) > 10*time.Second {
			last = time.Now()
			fmt.Fprintf(os.Stderr, "%d of %d posts\n", r.PostsDone, r.Posts)
		}
	})
	printJSON(r)
	return err
}
