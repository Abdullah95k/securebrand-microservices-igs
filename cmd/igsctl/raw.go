package main

import (
	"context"
	"errors"
	"flag"
	"time"

	"github.com/minio/minio-go/v7"

	"github.com/abdullah95k/securebrand-microservices-igs/internal/config"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/crawl/rawsink"
	igapp "github.com/abdullah95k/securebrand-microservices-igs/internal/ig/app"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/rawshape"
)

// rawShapes describes the kept responses a parser could not read by their
// structure alone (rawshape), beside readable ones of the same query. It
// reads the raw bucket and prints no content: no names, texts or links.
func rawShapes(ctx context.Context, cfg *config.Config, args []string) error {
	fs := flag.NewFlagSet("raw shapes", flag.ExitOnError)
	query := fs.String("query", "post_page", "the query (post_page: post pages)")
	since := fs.Duration("since", 24*time.Hour, "how far back")
	maxN := fs.Int("max", 200, "at most this many unreadable responses, the newest")
	compare := fs.Int("compare", 40, "readable responses to compare with, the newest (0: none)")
	_ = fs.Parse(args)
	if *maxN <= 0 || *compare < 0 || *since <= 0 {
		return errors.New("--max and --since must be positive, --compare 0 or more")
	}
	s3, err := igapp.OpenS3(ctx, cfg, cfg.S3.RawBucket)
	if err != nil {
		return err
	}
	res, err := shapes(ctx, s3, cfg.S3, *query, time.Now().Add(-*since), *maxN, *compare)
	if err != nil {
		return err
	}
	printJSON(res)
	return nil
}

type shapesResult struct {
	Query string    `json:"query"`
	Since time.Time `json:"since"`
	// Unreadable are the kept failures, Readable the kept OK responses.
	Unreadable rawshape.Set `json:"unreadable"`
	Readable   rawshape.Set `json:"readable"`
	// What nine of ten of one kind have and none of the other.
	OnlyUnreadable []string `json:"only_unreadable"`
	OnlyReadable   []string `json:"only_readable"`
}

func shapes(ctx context.Context, s3 *minio.Client, c config.S3, query string, since time.Time, maxN, compare int) (shapesResult, error) {
	res := shapesResult{Query: query, Since: since.UTC().Truncate(time.Second)}
	read := func(set *rawshape.Set, prefix string, n int) error {
		if set.Count >= n {
			return nil
		}
		return rawsink.Scan(ctx, s3, c.RawBucket, prefix, query, since, func(l rawsink.Line) bool {
			set.Add(rawshape.Of(l))
			return set.Count < n
		})
	}
	if err := read(&res.Unreadable, c.RawKeepPrefix, maxN); err != nil {
		return res, err
	}
	for _, prefix := range []string{c.RawPrefix, c.RawSamplePrefix} {
		if err := read(&res.Readable, prefix, compare); err != nil {
			return res, err
		}
	}
	res.OnlyUnreadable, res.OnlyReadable = res.Unreadable.Compare(&res.Readable), res.Readable.Compare(&res.Unreadable)
	res.Unreadable.Top(10)
	res.Readable.Top(3)
	return res, nil
}
