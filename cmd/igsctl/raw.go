package main

import (
	"context"
	"errors"
	"flag"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/minio/minio-go/v7"

	"github.com/abdullah95k/securebrand-microservices-igs/internal/config"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/crawl/rawsink"
	igapp "github.com/abdullah95k/securebrand-microservices-igs/internal/ig/app"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/parse"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/rawshape"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/stage"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/scrape/graphql"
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

// listQueries are the queries an account's list depends on, in the order
// the crawler asks them.
var listQueries = []string{"profile", "grid_first", "reels"}

// listAccount is an account whose kept answers are looked at. Its name and
// IDs are only used to find them.
type listAccount struct {
	pk    int64
	names []string
	empty bool
}

// rawLists describes the kept answers about the accounts whose list of
// posts came back empty, beside those of accounts with posts: numbers,
// field names and error codes only. It reads the store and the raw bucket.
func rawLists(ctx context.Context, cfg *config.Config, args []string) error {
	fs := flag.NewFlagSet("raw lists", flag.ExitOnError)
	since := fs.Duration("since", 72*time.Hour, "how far back")
	compare := fs.Int("compare", 40, "accounts with posts to compare with, the last read")
	_ = fs.Parse(args)
	if *compare < 0 || *since <= 0 {
		return errors.New("--since must be positive, --compare 0 or more")
	}
	db, err := openDB(ctx, cfg)
	if err != nil {
		return err
	}
	defer db.Close()
	accounts, err := listAccounts(ctx, db, *compare)
	if err != nil {
		return err
	}
	s3, err := igapp.OpenS3(ctx, cfg, cfg.S3.RawBucket)
	if err != nil {
		return err
	}
	res, err := lists(ctx, s3, cfg.S3, accounts, time.Now().Add(-*since))
	if err != nil {
		return err
	}
	printJSON(res)
	return nil
}

// listAccounts are the enabled public accounts whose list ended without a
// single post in it, and the n accounts with posts read last.
func listAccounts(ctx context.Context, db *pgxpool.Pool, n int) ([]listAccount, error) {
	rows, err := db.Query(ctx, `
		WITH a AS (
			SELECT p.user_pk, lower(coalesce(p.username, '')) AS username, lower(s.profile_ref) AS ref, c.newest_seen_at IS NULL AS empty,
				row_number() OVER (PARTITION BY c.newest_seen_at IS NULL ORDER BY c.updated_at DESC) AS n
			FROM crawl_cursors c JOIN profiles p ON p.user_pk = c.scope_id
			JOIN profile_schedule s ON s.user_pk = c.scope_id AND s.enabled
			WHERE c.scope_type = 'profile_grid' AND c.ordering = 'default' AND p.status = 'active'
			  AND (c.newest_seen_at IS NOT NULL OR c.truncated_reason IN ('end', 'empty', 'error')))
		SELECT user_pk, username, ref, empty FROM a WHERE empty OR n <= $1`, n)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (listAccount, error) {
		var a listAccount
		var name, ref string
		err := r.Scan(&a.pk, &name, &ref, &a.empty)
		if name != "" {
			a.names = append(a.names, name)
		}
		if u, ok := strings.CutPrefix(ref, "u:"); ok && u != name {
			a.names = append(a.names, u)
		}
		return a, err
	})
}

type listsResult struct {
	Since time.Time `json:"since"`
	// EmptyAccounts are the accounts whose list came back empty;
	// OnceWithPosts, those of them with a kept answer that does hold posts;
	// ClipsTrue, those whose profile says they have reels.
	EmptyAccounts int `json:"empty_accounts"`
	OnceWithPosts int `json:"empty_accounts_once_with_posts"`
	ClipsTrue     int `json:"empty_accounts_with_reels_by_profile"`
	OtherAccounts int `json:"other_accounts"`

	// SecondLooks are the answers, for any account, that were asked for in
	// a browser's page size because the list had come back empty or broken.
	SecondLooks map[string]*secondLooks `json:"second_looks"`

	Queries map[string]*listsQuery `json:"queries"`
}

type secondLooks struct {
	Answers   int `json:"answers"`
	WithPosts int `json:"answers_with_posts"`
	Accounts  int `json:"accounts"`
	Found     int `json:"accounts_with_posts"`

	accounts map[string]bool // whether one of its answers holds posts
}

func (s *secondLooks) add(account string, posts int) {
	s.Answers++
	if posts > 0 {
		s.WithPosts++
		if !s.accounts[account] {
			s.Found++
		}
	}
	s.accounts[account] = s.accounts[account] || posts > 0
	s.Accounts = len(s.accounts)
}

type listsQuery struct {
	Empty       rawshape.Lists        `json:"empty"`
	Others      rawshape.Lists        `json:"others"`
	Differences []rawshape.Difference `json:"differences"`
}

// perAccount bounds the answers of one query counted for an account, the
// newest first: one read every half hour must not outweigh the rest.
const perAccount = 5

func lists(ctx context.Context, s3 *minio.Client, c config.S3, accounts []listAccount, since time.Time) (listsResult, error) {
	res := listsResult{Since: since.UTC().Truncate(time.Second), Queries: map[string]*listsQuery{}, SecondLooks: map[string]*secondLooks{}}
	byName, byID := map[string]*listAccount{}, map[string]*listAccount{}
	for i := range accounts {
		a := &accounts[i]
		for _, n := range a.names {
			byName[n] = a
		}
		if a.empty {
			res.EmptyAccounts++
		} else {
			res.OtherAccounts++
		}
	}
	once, clips := map[int64]bool{}, map[int64]bool{}
	for _, query := range listQueries {
		q, looks := &listsQuery{}, &secondLooks{accounts: map[string]bool{}}
		res.Queries[query] = q
		if query != "profile" {
			res.SecondLooks[query] = looks
		}
		seen := map[int64]int{}
		for _, prefix := range []string{c.RawPrefix, c.RawSamplePrefix, c.RawKeepPrefix} {
			err := rawsink.Scan(ctx, s3, c.RawBucket, prefix, query, since, func(l rawsink.Line) bool {
				name, _ := l.Vars["username"].(string)
				id, _ := l.Vars["user_id"].(string)
				later, _ := l.Vars["cursor"].(string)
				if n, _ := l.Vars["first"].(float64); n == stage.BrowserPageSize && later == "" {
					looks.add(strings.ToLower(name)+id, rawshape.ListOf(l).Posts)
				}
				a := byName[strings.ToLower(name)]
				if a == nil {
					a = byID[id]
				}
				if a == nil {
					return true
				}
				if later != "" {
					return true // a later page
				}
				body := string(l.Body) + l.Text
				if query != "reels" {
					// The reels query names the account by the id its answers give.
					if g, _ := parse.Grid(graphql.SplitParts([]byte(body))); g.UserID != "" {
						byID[g.UserID] = a
					}
				}
				if seen[a.pk] >= perAccount {
					return true
				}
				seen[a.pk]++
				s := rawshape.ListOf(l, a.names...)
				if !a.empty {
					q.Others.Add(a.pk, s)
					return true
				}
				q.Empty.Add(a.pk, s)
				if s.Posts > 0 {
					once[a.pk] = true
				}
				if query == "profile" {
					if p, _ := parse.Profile(graphql.SplitParts([]byte(body))); p.HasClips {
						clips[a.pk] = true
					}
				}
				return true
			})
			if err != nil {
				return res, err
			}
		}
		q.Differences = q.Empty.Differences(&q.Others)
	}
	res.OnceWithPosts, res.ClipsTrue = len(once), len(clips)
	return res, nil
}
