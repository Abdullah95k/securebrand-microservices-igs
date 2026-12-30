package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"strings"
	"time"

	"github.com/abdullah95k/securebrand-microservices-igs/internal/config"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/dispatch"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/owed"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/task"
)

// pagesCount prints what list first owes and what was done, in numbers. It
// only reads, and names no account and no post.
func pagesCount(ctx context.Context, cfg *config.Config, args []string) error {
	if len(args) > 0 {
		return fmt.Errorf("unknown argument %q", args[0])
	}
	db, err := openDB(ctx, cfg)
	if err != nil {
		return err
	}
	defer db.Close()
	c, err := owed.Count(ctx, db)
	if err != nil {
		return err
	}
	printJSON(c)
	return nil
}

// pagesOwe owes the pages of posts that accounts on list first had stored
// without their comments, while those were switched off for them. It only
// counts unless --apply is given.
func pagesOwe(ctx context.Context, cfg *config.Config, args []string) error {
	fs := flag.NewFlagSet("pages owe", flag.ExitOnError)
	since := fs.Duration("since", 0, "how far back the posts were first stored, e.g. 72h")
	apply := fs.Bool("apply", false, "owe the pages (without it they are only counted)")
	_ = fs.Parse(args)
	if *since <= 0 {
		return errors.New("--since is required, e.g. --since 72h")
	}
	db, err := openDB(ctx, cfg)
	if err != nil {
		return err
	}
	defer db.Close()
	posts, accounts, err := owed.Unread(ctx, db, time.Now().Add(-*since), *apply)
	if err != nil {
		return err
	}
	printJSON(map[string]any{"posts_without_comments": posts, "accounts": accounts, "applied": *apply})
	return nil
}

// profilesListFirst puts the profiles of a file on list first, or takes them
// off it (--off). It prints numbers only: which profiles are in a list can be
// confidential (D-088).
func profilesListFirst(ctx context.Context, cfg *config.Config, args []string) error {
	fs := flag.NewFlagSet("profiles list-first", flag.ExitOnError)
	file := fs.String("file", "", "file of usernames or profile links, one a line (- for standard input)")
	off := fs.Bool("off", false, "take them off it: they are read like any other account again")
	_ = fs.Parse(args)
	entries, err := readLines(*file)
	if err != nil {
		return err
	}
	var refs []string
	invalid := 0
	for _, e := range entries {
		ref, err := task.NormalizeRef(strings.TrimPrefix(e, "@"))
		if err != nil {
			invalid++
			continue
		}
		refs = append(refs, ref)
	}
	db, err := openDB(ctx, cfg)
	if err != nil {
		return err
	}
	defer db.Close()
	var known, hot int64
	if err := db.QueryRow(ctx, `SELECT count(*), count(*) FILTER (WHERE tier = 'hot') FROM profile_schedule WHERE profile_ref = ANY($1)`, refs).
		Scan(&known, &hot); err != nil {
		return err
	}
	changed, err := dispatch.SetListFirst(ctx, db, refs, !*off)
	if err != nil {
		return err
	}
	printJSON(map[string]any{"entries": len(entries), "invalid": invalid, "not_registered": int64(len(refs)) - known, "changed": changed,
		"hot_ignored": hot, "list_first": !*off, "enabled": cfg.IG.ListFirst.Enabled})
	return nil
}
