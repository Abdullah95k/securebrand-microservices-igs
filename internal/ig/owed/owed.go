// Package owed keeps what "list first" owes (the owner, 30 December 2026):
// a post of an account on ig.list_first is stored from its account's list,
// and its page is read once later. The table post_pages holds a row for each
// such post from before the post is published until its page is stored and
// its comments are read, or its page says that it is gone. What the queue
// holds is only a try: a row stays open whatever becomes of it, and
// scheduler.Pages hands it out again.
package owed

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	igv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/ig/v1"
)

// DB is a pool or a transaction on schema ig.
type DB interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// ListOnly is the status_reason of a stored post whose page wasn't stored
// yet. Storing the page takes it off, nothing else does.
const ListOnly = "list_only"

// How a row ends (post_pages.outcome). Read and Erased are the table's own;
// a post that is gone ends with the reason its page gave (not_found,
// private).
const (
	Read   = "read"
	Erased = "erased"
)

// Post is a post whose page is to be read, from Due on.
type Post struct {
	MediaPK     int64
	UserPK      int64 // the account whose list showed it
	OwnerPK     int64
	Shortcode   string
	MediaType   igv1.MediaType
	ProductType string
	FromReels   bool
	TakenAt     time.Time
	Due         time.Time
}

// Add owes the posts' pages. A post owed already, or once, is left as it is.
func Add(ctx context.Context, db DB, posts []Post) error {
	if len(posts) == 0 {
		return nil
	}
	n := len(posts)
	media, users, owners := make([]int64, n), make([]int64, n), make([]int64, n)
	codes, products := make([]string, n), make([]string, n)
	types := make([]int16, n)
	reels := make([]bool, n)
	taken, due := make([]time.Time, n), make([]time.Time, n)
	for i, p := range posts {
		media[i], users[i], owners[i], codes[i], products[i] = p.MediaPK, p.UserPK, p.OwnerPK, p.Shortcode, p.ProductType
		types[i], reels[i], taken[i], due[i] = int16(p.MediaType), p.FromReels, p.TakenAt, p.Due
	}
	_, err := db.Exec(ctx, `INSERT INTO post_pages (media_pk, user_pk, owner_pk, shortcode, media_type, product_type, from_reels, taken_at, next_try_at)
		SELECT media, usr, own, code, typ, nullif(product, ''), reels, taken, due
		FROM unnest($1::bigint[], $2::bigint[], $3::bigint[], $4::text[], $5::smallint[], $6::text[], $7::boolean[], $8::timestamptz[], $9::timestamptz[])
			AS x(media, usr, own, code, typ, product, reels, taken, due)
		ON CONFLICT (media_pk) DO NOTHING`, media, users, owners, codes, types, products, reels, taken, due)
	if err != nil {
		return fmt.Errorf("owed: add: %w", err)
	}
	return nil
}

// Known are those of the posts of which a list says nothing new: stored
// already, or their page was handed out.
func Known(ctx context.Context, db DB, media []int64) (map[int64]bool, error) {
	out := map[int64]bool{}
	if len(media) == 0 {
		return out, nil
	}
	rows, err := db.Query(ctx, `SELECT media_pk FROM post_index WHERE media_pk = ANY($1)
		UNION SELECT media_pk FROM post_pages WHERE media_pk = ANY($1) AND (tries > 0 OR settled_at IS NOT NULL)`, media)
	if err != nil {
		return nil, fmt.Errorf("owed: known: %w", err)
	}
	pks, err := pgx.CollectRows(rows, pgx.RowTo[int64])
	for _, pk := range pks {
		out[pk] = true
	}
	return out, err
}

// settle is the end of a row: both halves are in.
const settle = `settled_at = CASE WHEN %s IS NOT NULL THEN now() END, outcome = CASE WHEN %[1]s IS NOT NULL THEN 'read' END`

// PageStored takes the posts read from their pages off what is owed, as far
// as the page goes. The persister runs it in the transaction that stores
// them, so a page that is lost on the way stays owed.
func PageStored(ctx context.Context, tx DB, posts []*igv1.Post) error {
	if len(posts) == 0 {
		return nil
	}
	pks := make([]int64, len(posts))
	for i, p := range posts {
		pks[i] = p.MediaPk
	}
	_, err := tx.Exec(ctx, `UPDATE post_pages SET page_at = now(), `+fmt.Sprintf(settle, "comments_at")+`
		WHERE media_pk = ANY($1) AND page_at IS NULL AND settled_at IS NULL`, pks)
	return err
}

// CommentsRead takes a post off what is owed, as far as its comments go:
// they were read to the end (or to the job's cap), or it has none.
func CommentsRead(ctx context.Context, db DB, media int64) error {
	_, err := db.Exec(ctx, `UPDATE post_pages SET comments_at = now(), `+fmt.Sprintf(settle, "page_at")+`
		WHERE media_pk = $1 AND comments_at IS NULL AND settled_at IS NULL`, media)
	return err
}

// Ended closes a post whose page won't be read: its page said that it is
// gone or private, or its owner was erased.
func Ended(ctx context.Context, db DB, media int64, outcome string) error {
	_, err := db.Exec(ctx, `UPDATE post_pages SET settled_at = now(), outcome = $2 WHERE media_pk = $1 AND settled_at IS NULL`, media, outcome)
	return err
}

// Walled puts off a post whose page or comments three fresh visitors found
// behind the login wall: it stays owed, and is tried again after a day, then
// after 2, 4, 8, 16 and every 30 days.
func Walled(ctx context.Context, db DB, media int64) error {
	_, err := db.Exec(ctx, `UPDATE post_pages SET walls = walls + 1,
			next_try_at = greatest(next_try_at, now() + least(power(2, walls), 30) * interval '1 day')
		WHERE media_pk = $1 AND settled_at IS NULL`, media)
	return err
}

// Unread are the stored posts of the accounts on list first whose page was
// read without their comments since since: their account had its comments
// switched off at the time. With apply their pages are owed now; it returns
// how many posts of how many accounts that are.
func Unread(ctx context.Context, db DB, since time.Time, apply bool) (posts, accounts int64, err error) {
	sel := `SELECT p.media_pk, p.owner_pk, i.shortcode, p.media_type, p.product_type, p.discovered_via = 'reels' AS reels, p.taken_at
		FROM posts p JOIN post_index i ON i.media_pk = p.media_pk AND i.taken_at = p.taken_at
		WHERE p.status = 'visible' AND p.status_reason IS NULL AND p.kind <> 'highlight' AND p.first_seen_at >= $1
		  AND p.comment_count > 0 AND coalesce(p.comments_collected, 0) = 0
		  AND EXISTS (SELECT 1 FROM profile_schedule s WHERE s.user_pk = p.owner_pk AND s.tier <> 'hot' AND s.options @> '{"list_first": true}')
		  AND NOT EXISTS (SELECT 1 FROM post_pages o WHERE o.media_pk = p.media_pk)`
	if !apply {
		err = db.QueryRow(ctx, `SELECT count(*), count(DISTINCT owner_pk) FROM (`+sel+`) x`, since).Scan(&posts, &accounts)
		return posts, accounts, err
	}
	err = db.QueryRow(ctx, `WITH x AS (`+sel+`), added AS (
		INSERT INTO post_pages (media_pk, user_pk, owner_pk, shortcode, media_type, product_type, from_reels, taken_at, next_try_at, page_at)
		SELECT media_pk, owner_pk, owner_pk, shortcode, media_type, product_type, coalesce(reels, false), taken_at, now(), now() FROM x
		ON CONFLICT (media_pk) DO NOTHING RETURNING user_pk)
		SELECT count(*), count(DISTINCT user_pk) FROM added`, since).Scan(&posts, &accounts)
	return posts, accounts, err
}

// Counts is what is owed and what was done, in numbers: no account and no
// post is named (D-088).
type Counts struct {
	// Accounts on list first, and those of them that are hot, for which it
	// is ignored.
	Accounts    int64 `json:"accounts"`
	AccountsHot int64 `json:"accounts_hot"`
	// Pending are the posts whose page or comments aren't read yet: waiting
	// for their time or their turn, or walled (behind the login wall at the
	// last try). Due are those whose time has come.
	Pending  int64            `json:"pending"`
	Waiting  int64            `json:"waiting"`
	Walled   int64            `json:"walled"`
	Due      int64            `json:"due"`
	OutNow   int64            `json:"handed_out_now"`
	ByAge    map[string]int64 `json:"pending_by_age_of_post"`
	Oldest   float64          `json:"oldest_waiting_hours"`
	Read     int64            `json:"completed"`
	LastHour int64            `json:"completed_last_hour"`
	LastDay  int64            `json:"completed_last_day"`
	Gone     int64            `json:"gone"`
	Private  int64            `json:"private"`
	Erased   int64            `json:"erased"`
}

// Gauges are the numbers that are read every minute: by the open rows and the
// last hour's alone, however many posts were read before.
func Gauges(ctx context.Context, db DB) (waiting, walled, lastHour int64, oldest time.Duration, err error) {
	var secs float64
	err = db.QueryRow(ctx, `SELECT count(*) FILTER (WHERE walls = 0), count(*) FILTER (WHERE walls > 0),
			coalesce(extract(epoch FROM now() - min(owed_since) FILTER (WHERE walls = 0)), 0)::float8,
			(SELECT count(*) FROM post_pages WHERE settled_at > now() - interval '1 hour' AND outcome = 'read')
		FROM post_pages WHERE settled_at IS NULL`).Scan(&waiting, &walled, &secs, &lastHour)
	return waiting, walled, lastHour, time.Duration(secs * float64(time.Second)), err
}

// Count reads the numbers; it changes nothing. It goes through every row.
func Count(ctx context.Context, db DB) (Counts, error) {
	var c Counts
	ages := make([]int64, 4)
	err := db.QueryRow(ctx, `SELECT
			(SELECT count(*) FROM profile_schedule WHERE options @> '{"list_first": true}'),
			(SELECT count(*) FROM profile_schedule WHERE options @> '{"list_first": true}' AND tier = 'hot'),
			count(*) FILTER (WHERE settled_at IS NULL),
			count(*) FILTER (WHERE settled_at IS NULL AND walls = 0),
			count(*) FILTER (WHERE settled_at IS NULL AND walls > 0),
			count(*) FILTER (WHERE settled_at IS NULL AND next_try_at <= now()),
			count(*) FILTER (WHERE settled_at IS NULL AND EXISTS (SELECT 1 FROM jobs j WHERE j.job_id = o.job_id AND j.status IN ('queued', 'running', 'finalizing'))),
			count(*) FILTER (WHERE settled_at IS NULL AND taken_at > now() - interval '1 day'),
			count(*) FILTER (WHERE settled_at IS NULL AND taken_at <= now() - interval '1 day' AND taken_at > now() - interval '2 days'),
			count(*) FILTER (WHERE settled_at IS NULL AND taken_at <= now() - interval '2 days' AND taken_at > now() - interval '7 days'),
			count(*) FILTER (WHERE settled_at IS NULL AND taken_at <= now() - interval '7 days'),
			coalesce(extract(epoch FROM now() - min(owed_since) FILTER (WHERE settled_at IS NULL AND walls = 0)) / 3600, 0)::float8,
			count(*) FILTER (WHERE outcome = 'read'),
			count(*) FILTER (WHERE outcome = 'read' AND settled_at > now() - interval '1 hour'),
			count(*) FILTER (WHERE outcome = 'read' AND settled_at > now() - interval '1 day'),
			count(*) FILTER (WHERE outcome = 'not_found'),
			count(*) FILTER (WHERE outcome = 'private'),
			count(*) FILTER (WHERE outcome = 'erased')
		FROM post_pages o`).Scan(&c.Accounts, &c.AccountsHot, &c.Pending, &c.Waiting, &c.Walled, &c.Due, &c.OutNow,
		&ages[0], &ages[1], &ages[2], &ages[3], &c.Oldest, &c.Read, &c.LastHour, &c.LastDay, &c.Gone, &c.Private, &c.Erased)
	c.ByAge = map[string]int64{"under_1_day": ages[0], "1_to_2_days": ages[1], "2_to_7_days": ages[2], "over_7_days": ages[3]}
	return c, err
}
