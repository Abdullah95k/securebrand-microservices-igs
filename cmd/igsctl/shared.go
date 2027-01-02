package main

import (
	"context"
	"flag"
	"fmt"
	"time"

	"github.com/abdullah95k/securebrand-microservices-igs/internal/clients"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/config"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/shared"
)

// sharedStatus prints what the shared addresses did today and their stops,
// by number. It only reads.
func sharedStatus(ctx context.Context, cfg *config.Config, args []string) error {
	if len(args) > 0 {
		return fmt.Errorf("unknown argument %q", args[0])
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
	r, err := shared.Status(ctx, db, shared.NewStore(rdb, cfg.Kafka.TopicPrefix), time.Now())
	if err != nil {
		return err
	}
	printJSON(r)
	return nil
}

// sharedSwitch ends the stops of one shared address, or of the whole group
// (on), or stops the group until it is switched on (off). The scheduler
// takes it up within a minute; an address comes back within a quarter of an
// hour.
func sharedSwitch(ctx context.Context, cfg *config.Config, args []string, on bool) error {
	fs := flag.NewFlagSet("shared on|off", flag.ExitOnError)
	address := 0
	if on {
		fs.IntVar(&address, "address", 0, "the address's number in the file (without it: the whole group)")
	}
	_ = fs.Parse(args)
	if address < 0 || fs.NArg() > 0 {
		return fmt.Errorf("usage: igsctl shared on [--address N] | igsctl shared off")
	}
	db, err := openDB(ctx, cfg)
	if err != nil {
		return err
	}
	defer db.Close()
	if !on {
		if err := shared.Off(ctx, db); err != nil {
			return err
		}
		printJSON(map[string]any{"group": "off"})
		return nil
	}
	n, err := shared.Lift(ctx, db, address)
	if err != nil {
		return err
	}
	printJSON(map[string]any{"address": address, "stops_lifted": n})
	return nil
}
