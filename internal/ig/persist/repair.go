package persist

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// TimeRepair is what RepairTimes found, or did.
type TimeRepair struct {
	Applied bool `json:"applied"`
	// Posts are those with something under a second time.
	Posts     int `json:"posts"`
	PostsDone int `json:"posts_done"`
	// CommentsMoved stand once, under another time than their post's;
	// CommentsJoined are second rows, joined with the first (the row goes,
	// what it knew stays); JoinedTexts of those had another text, which
	// becomes an earlier version in comment_edits.
	CommentsMoved  int64 `json:"comments_moved"`
	CommentsJoined int64 `json:"comments_joined"`
	JoinedTexts    int64 `json:"joined_with_another_text"`
	JoinedDeleted  int64 `json:"joined_one_marked_deleted"`
	// PostsTwice are second rows of a post (walled at first, open later);
	// they stay unless TimeRepairOptions.Posts is set: PostsJoined.
	PostsTwice  int64 `json:"posts_stored_twice"`
	PostsJoined int64 `json:"posts_joined"`
	// PostsRecounted change their comments_collected, which adds up to
	// CountedBefore and CountedAfter over the posts above.
	PostsRecounted int64 `json:"posts_recounted"`
	CountedBefore  int64 `json:"comments_counted_before"`
	CountedAfter   int64 `json:"comments_counted_after"`
	// EditsMoved are earlier texts that take over their post's time.
	EditsMoved int64 `json:"earlier_texts_moved"`
	// WithoutPost are comments whose post isn't stored: left as they are.
	WithoutPost int64 `json:"comments_without_a_stored_post"`
}

// TimeRepairOptions say what RepairTimes may do.
type TimeRepairOptions struct {
	Apply bool // else it only counts, in read-only transactions
	Posts bool // join posts stored twice too, not only comments
	Batch int  // posts a transaction
	Pause time.Duration
}

// RepairTimes puts what is stored about a post under its one time (see
// times.go): its comments and, if asked to, its own second row. Each batch of posts is a
// transaction of its own that locks its posts, so it runs beside the
// persister and can be stopped and started again: what is done is no longer
// found. It publishes nothing.
func RepairTimes(ctx context.Context, db *pgxpool.Pool, o TimeRepairOptions, report func(TimeRepair)) (TimeRepair, error) {
	r := TimeRepair{Applied: o.Apply}
	rows, err := db.Query(ctx, `SELECT c.media_pk FROM comments c JOIN post_index i USING (media_pk) WHERE c.taken_at <> i.taken_at
		UNION SELECT p.media_pk FROM posts p JOIN post_index i USING (media_pk) WHERE p.taken_at <> i.taken_at AND $1 ORDER BY 1`, o.Posts)
	if err != nil {
		return r, err
	}
	media, err := pgx.CollectRows(rows, pgx.RowTo[int64])
	if err != nil {
		return r, err
	}
	r.Posts = len(media)
	if err := db.QueryRow(ctx, `SELECT (SELECT count(*) FROM comments c WHERE NOT EXISTS (SELECT 1 FROM post_index i WHERE i.media_pk = c.media_pk)),
		(SELECT count(*) FROM comment_edits e JOIN post_index i USING (media_pk) WHERE e.taken_at <> i.taken_at),
		(SELECT count(*) FROM posts p JOIN post_index i USING (media_pk) WHERE p.taken_at <> i.taken_at)`).
		Scan(&r.WithoutPost, &r.EditsMoved, &r.PostsTwice); err != nil {
		return r, err
	}
	for part := range slices.Chunk(media, max(o.Batch, 1)) {
		done := r
		mode := pgx.TxOptions{AccessMode: pgx.ReadOnly}
		if o.Apply {
			mode = pgx.TxOptions{}
		}
		if err := pgx.BeginTxFunc(ctx, db, mode, func(tx pgx.Tx) error { return repairPosts(ctx, tx, part, o, &done) }); err != nil {
			return r, fmt.Errorf("after %d of %d posts: %w", r.PostsDone, r.Posts, err)
		}
		r = done
		r.PostsDone += len(part)
		if report != nil {
			report(r)
		}
		if o.Apply && r.PostsDone < r.Posts {
			select {
			case <-ctx.Done():
				return r, ctx.Err()
			case <-time.After(o.Pause):
			}
		}
	}
	if !o.Apply {
		return r, nil
	}
	// Not keys, so in one go: the earlier texts of posts and comments, and
	// the plan of refreshes.
	tag, err := db.Exec(ctx, `UPDATE comment_edits e SET taken_at = i.taken_at FROM post_index i WHERE i.media_pk = e.media_pk AND e.taken_at <> i.taken_at`)
	if err != nil {
		return r, err
	}
	r.EditsMoved = tag.RowsAffected()
	for _, table := range []string{"post_edits", "post_refresh"} {
		if _, err := db.Exec(ctx, `UPDATE `+table+` e SET taken_at = i.taken_at FROM post_index i
			WHERE i.media_pk = e.media_pk AND e.taken_at <> i.taken_at`); err != nil {
			return r, err
		}
	}
	return r, nil
}

// rowsOf are the rows of the batch's comments ($1: posts, $2: the time of
// each), one line a comment that stands under another time or twice.
const rowsOf = `SELECT c.media_pk, c.comment_pk, d.at, count(*) AS n, bool_or(c.taken_at = d.at) AS settled,
		min(c.first_seen_at) AS first_seen, max(c.last_seen_at) AS last_seen, max(c.edit_count) AS edits, max(c.edited_at) AS edited_at,
		bool_or(c.redacted) AS redacted, count(DISTINCT coalesce(c.text, '')) > 1 AS texts,
		max(c.deleted_at) FILTER (WHERE c.status = 'deleted') AS deleted_at,
		bool_or(c.status = 'deleted') AND max(c.deleted_at) FILTER (WHERE c.status = 'deleted') >= max(c.last_seen_at) AS deleted,
		bool_or(c.status = 'deleted') AND bool_or(c.status <> 'deleted') AS half_deleted
	FROM comments c JOIN unnest($1::bigint[], $2::timestamptz[]) AS d(media, at) ON c.media_pk = d.media
	GROUP BY 1, 2, 3 HAVING count(*) > 1 OR NOT bool_or(c.taken_at = d.at)`

func repairPosts(ctx context.Context, tx pgx.Tx, media []int64, o TimeRepairOptions, r *TimeRepair) error {
	if o.Apply {
		if err := lockPosts(ctx, tx, media); err != nil {
			return err
		}
	}
	at, second, err := pageTimes(ctx, tx, media, o.Posts)
	if err != nil {
		return err
	}
	r.PostsJoined += second
	var moved, joined, texts, half int64
	if err := tx.QueryRow(ctx, `SELECT count(*) FILTER (WHERE NOT settled), coalesce(sum(n - 1), 0)::bigint,
			coalesce(sum(n - 1) FILTER (WHERE texts AND NOT redacted), 0)::bigint, count(*) FILTER (WHERE half_deleted) FROM (`+rowsOf+`) x`, media, at).
		Scan(&moved, &joined, &texts, &half); err != nil {
		return err
	}
	// The counts as they will be: each comment once, by what its rows say
	// together.
	var recounted, before, after int64
	if err := tx.QueryRow(ctx, `SELECT count(*) FILTER (WHERE p.comments_collected IS DISTINCT FROM n.n), coalesce(sum(p.comments_collected), 0)::bigint,
			coalesce(sum(n.n), 0)::bigint
		FROM (SELECT d.media, (SELECT count(*) FROM (SELECT 1 FROM comments c WHERE c.media_pk = d.media AND c.depth = 0 GROUP BY c.comment_pk
				HAVING coalesce(max(c.deleted_at) FILTER (WHERE c.status = 'deleted') < max(c.last_seen_at), true)) v) AS n
			FROM unnest($1::bigint[]) AS d(media)) n
		JOIN post_index i ON i.media_pk = n.media JOIN posts p ON p.taken_at = i.taken_at AND p.media_pk = i.media_pk`, media).
		Scan(&recounted, &before, &after); err != nil {
		return err
	}
	r.CommentsMoved += moved
	r.CommentsJoined += joined
	r.JoinedTexts += texts
	r.JoinedDeleted += half
	r.PostsRecounted += recounted
	r.CountedBefore += before
	r.CountedAfter += after
	if !o.Apply {
		return nil
	}
	if o.Posts {
		if err := joinPosts(ctx, tx, media, at); err != nil {
			return err
		}
	}
	if err := joinComments(ctx, tx, media, at, joined); err != nil {
		return err
	}
	return recount(ctx, tx, media)
}

// pageTimes returns each post's one time: the indexed one or, when a post's
// rows are to be joined, its page's where that is stored (in whole seconds,
// on a row beside the one the grid gave). second counts those second rows.
func pageTimes(ctx context.Context, tx pgx.Tx, media []int64, join bool) (at []time.Time, second int64, err error) {
	rows, err := tx.Query(ctx, `SELECT i.media_pk, coalesce((SELECT p.taken_at FROM posts p WHERE p.media_pk = i.media_pk AND $2
				ORDER BY p.taken_at = date_trunc('second', p.taken_at) DESC, p.taken_at = i.taken_at DESC LIMIT 1), i.taken_at),
			(SELECT greatest(count(*) - 1, 0) FROM posts p WHERE p.media_pk = i.media_pk AND $2)
		FROM post_index i WHERE i.media_pk = ANY($1)`, media, join)
	if err != nil {
		return nil, 0, err
	}
	times := map[int64]time.Time{}
	var pk, n int64
	var t time.Time
	if _, err := pgx.ForEachRow(rows, []any{&pk, &t, &n}, func() error { times[pk] = t; second += n; return nil }); err != nil {
		return nil, 0, err
	}
	at = make([]time.Time, len(media))
	for i, m := range media {
		var ok bool
		if at[i], ok = times[m]; !ok {
			return nil, 0, errors.New("a post left post_index meanwhile")
		}
	}
	return at, second, nil
}

// joinPosts leaves each post one row, its page's: seen first when either
// was, with the state of the one seen last, and the counts the page lacks.
func joinPosts(ctx context.Context, tx pgx.Tx, media []int64, at []time.Time) error {
	const d = `unnest($1::bigint[], $2::timestamptz[]) AS d(media, at)`
	for _, q := range []string{
		// Another caption is an earlier version, as when an edit is seen.
		`INSERT INTO post_edits (media_pk, taken_at, owner_pk, replaced_at, caption)
			SELECT p.media_pk, d.at, p.owner_pk, greatest(p.last_seen_at, o.last_seen_at), o.caption
			FROM ` + d + ` JOIN posts p ON p.taken_at = d.at AND p.media_pk = d.media JOIN posts o ON o.media_pk = d.media AND o.taken_at <> d.at
			WHERE p.caption IS NOT NULL AND o.caption IS NOT NULL AND p.caption <> o.caption`,
		`UPDATE posts p SET caption = coalesce(p.caption, o.caption), first_seen_at = least(p.first_seen_at, o.first_seen_at), last_seen_at = greatest(p.last_seen_at, o.last_seen_at),
			status = CASE WHEN o.last_seen_at > p.last_seen_at THEN o.status ELSE p.status END,
			status_reason = CASE WHEN o.last_seen_at > p.last_seen_at THEN o.status_reason ELSE p.status_reason END,
			like_count = CASE WHEN p.counts_hidden THEN p.like_count ELSE coalesce(p.like_count, o.like_count) END,
			comment_count = coalesce(p.comment_count, o.comment_count), play_count = coalesce(p.play_count, o.play_count),
			is_pinned = coalesce(p.is_pinned, o.is_pinned), rechecked_at = greatest(p.rechecked_at, o.rechecked_at)
			FROM ` + d + `, posts o WHERE p.taken_at = d.at AND p.media_pk = d.media AND o.media_pk = d.media AND o.taken_at <> d.at`,
		`DELETE FROM posts p USING ` + d + ` WHERE p.media_pk = d.media AND p.taken_at <> d.at
			AND EXISTS (SELECT 1 FROM posts k WHERE k.taken_at = d.at AND k.media_pk = d.media)`,
		`UPDATE post_index i SET taken_at = d.at FROM ` + d + ` WHERE i.media_pk = d.media AND i.taken_at <> d.at`,
	} {
		if _, err := tx.Exec(ctx, q, media, at); err != nil {
			return err
		}
	}
	return nil
}

// joinComments leaves each comment one row, under its post's time. Of two
// rows the one seen last stays (a redacted one before any other) and takes
// over the first and last sighting, the edits and what else only the other
// knew. Where their texts differ, the other's becomes an earlier version.
func joinComments(ctx context.Context, tx pgx.Tx, media []int64, at []time.Time, joined int64) error {
	// The rows first, so that nobody changes them between the reading and
	// the joining (an erasure doesn't take the posts' locks).
	if _, err := tx.Exec(ctx, `SELECT 1 FROM comments WHERE media_pk = ANY($1) FOR UPDATE`, media); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `CREATE TEMP TABLE tmp_fix ON COMMIT DROP AS SELECT x.*, k.taken_at AS keep FROM (`+rowsOf+`) x,
		LATERAL (SELECT c.taken_at FROM comments c WHERE c.media_pk = x.media_pk AND c.comment_pk = x.comment_pk
			ORDER BY c.redacted DESC, c.last_seen_at DESC, c.taken_at = x.at DESC, c.taken_at LIMIT 1) k`, media, at); err != nil {
		return err
	}
	// No ON CONFLICT: a text that finds no place stops the batch, it is
	// never dropped.
	if _, err := tx.Exec(ctx, `INSERT INTO comment_edits (comment_pk, media_pk, taken_at, owner_pk, author_key, replaced_at, text)
		SELECT o.comment_pk, o.media_pk, x.at, o.owner_pk, o.author_key,
			-- When it was replaced; just after the latest one where that
			-- moment is taken (comment and moment are the key).
			CASE WHEN EXISTS (SELECT 1 FROM comment_edits e WHERE e.comment_pk = o.comment_pk
					AND e.replaced_at = greatest(k.first_seen_at, o.last_seen_at + interval '1 microsecond'))
				THEN (SELECT max(e.replaced_at) FROM comment_edits e WHERE e.comment_pk = o.comment_pk) + interval '1 microsecond'
				ELSE greatest(k.first_seen_at, o.last_seen_at + interval '1 microsecond') END, o.text
		FROM tmp_fix x JOIN comments k ON k.taken_at = x.keep AND k.media_pk = x.media_pk AND k.comment_pk = x.comment_pk
		JOIN comments o ON o.media_pk = x.media_pk AND o.comment_pk = x.comment_pk AND o.taken_at <> x.keep
		WHERE x.n > 1 AND NOT x.redacted AND o.text IS NOT NULL AND o.text IS DISTINCT FROM k.text
		  AND NOT EXISTS (SELECT 1 FROM comment_edits e WHERE e.comment_pk = o.comment_pk AND e.text = o.text)`); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE comments k SET like_count = coalesce(k.like_count, o.like_count),
			child_comment_count = coalesce(k.child_comment_count, o.child_comment_count), created_at = coalesce(k.created_at, o.created_at),
			is_op = coalesce(k.is_op, o.is_op), extra = coalesce(k.extra, o.extra), parent_comment_pk = coalesce(k.parent_comment_pk, o.parent_comment_pk),
			author_key = coalesce(k.author_key, o.author_key), author_pk = CASE WHEN k.author_key IS NULL THEN o.author_pk ELSE k.author_pk END
		FROM tmp_fix x JOIN comments o ON o.media_pk = x.media_pk AND o.comment_pk = x.comment_pk AND o.taken_at <> x.keep
		WHERE x.n > 1 AND NOT x.redacted AND k.taken_at = x.keep AND k.media_pk = x.media_pk AND k.comment_pk = x.comment_pk`); err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `DELETE FROM comments c USING tmp_fix x
		WHERE x.n > 1 AND c.media_pk = x.media_pk AND c.comment_pk = x.comment_pk AND c.taken_at <> x.keep`)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != joined {
		return fmt.Errorf("%d second rows found, %d met when joining", joined, tag.RowsAffected())
	}
	var want int64
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM tmp_fix`).Scan(&want); err != nil {
		return err
	}
	tag, err = tx.Exec(ctx, `UPDATE comments c SET taken_at = x.at, first_seen_at = x.first_seen, last_seen_at = x.last_seen,
			edit_count = CASE WHEN x.n = 1 THEN c.edit_count ELSE greatest(x.edits,
				(SELECT count(DISTINCT e.text) FROM comment_edits e WHERE e.comment_pk = x.comment_pk)) END,
			edited_at = CASE WHEN x.n = 1 OR NOT x.texts THEN x.edited_at ELSE greatest(x.edited_at,
				(SELECT max(e.replaced_at) FROM comment_edits e WHERE e.comment_pk = x.comment_pk)) END,
			status = CASE WHEN x.n = 1 THEN c.status WHEN x.deleted THEN 'deleted' ELSE 'visible' END,
			deleted_at = CASE WHEN x.n = 1 THEN c.deleted_at WHEN x.deleted THEN x.deleted_at END
		FROM tmp_fix x WHERE c.taken_at = x.keep AND c.media_pk = x.media_pk AND c.comment_pk = x.comment_pk`)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != want {
		return fmt.Errorf("%d comments to settle, %d met", want, tag.RowsAffected())
	}
	return nil
}
