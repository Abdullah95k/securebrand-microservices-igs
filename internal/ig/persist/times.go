package persist

import (
	"context"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"

	igv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/ig/v1"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/parse"
)

// A post has one time, the one post_index holds: its page's, in whole
// seconds. posts and comments have it in their keys, so whatever is written
// about a post goes under it. Lists don't give a post's time; what they
// know comes from its pk, has milliseconds and is up to a minute off. Until
// 27 December 2026 the comments past a post's first page were stored under
// that one, most of them where no count of the post's comments saw them,
// and some a second time.

// pkTimes are the times the posts' pks give: where else a comment of theirs
// may be stored. A pk that gives none has the zero time, which nothing is
// stored under.
func pkTimes(media []int64) []time.Time {
	out := make([]time.Time, len(media))
	for i, pk := range media {
		out[i] = parse.TakenAtFromPK(strconv.FormatInt(pk, 10))
	}
	return out
}

// postTimes returns the stored posts' times.
func postTimes(ctx context.Context, tx pgx.Tx, media []int64) (map[int64]time.Time, error) {
	rows, err := tx.Query(ctx, `SELECT media_pk, taken_at FROM post_index WHERE media_pk = ANY($1)`, media)
	if err != nil {
		return nil, err
	}
	out := map[int64]time.Time{}
	var pk int64
	var at time.Time
	_, err = pgx.ForEachRow(rows, []any{&pk, &at}, func() error { out[pk] = at; return nil })
	return out, err
}

// settleTimes is run before the posts read from their pages are stored.
// One stored under another time (walled at first, so known from the grid
// only) moves to its page's. The comments that came before a post, or were
// stored under its earlier time, follow it.
func settleTimes(ctx context.Context, tx pgx.Tx, posts []*igv1.Post, stored map[int64]time.Time) error {
	var media, moved []int64
	var from, to []time.Time
	for _, p := range posts {
		at := p.TakenAt.AsTime()
		was, ok := stored[p.MediaPk]
		if ok && was.Equal(at) {
			continue
		}
		if ok {
			moved = append(moved, p.MediaPk)
			media, from, to = append(media, p.MediaPk), append(from, was), append(to, at)
		}
		if t := pkTimes([]int64{p.MediaPk})[0]; !t.IsZero() && !t.Equal(at) && !t.Equal(was) {
			media, from, to = append(media, p.MediaPk), append(from, t), append(to, at)
		}
	}
	if len(media) == 0 {
		return nil
	}
	if len(moved) > 0 {
		if _, err := tx.Exec(ctx, `UPDATE posts p SET taken_at = d.new
			FROM unnest($1::bigint[], $2::timestamptz[], $3::timestamptz[]) AS d(media, old, new)
			WHERE p.taken_at = d.old AND p.media_pk = d.media AND d.media = ANY($4)
			  AND NOT EXISTS (SELECT 1 FROM posts x WHERE x.taken_at = d.new AND x.media_pk = d.media)`, media, from, to, moved); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE post_index i SET taken_at = t.taken_at FROM tmp_posts t
			WHERE i.media_pk = t.media_pk AND i.media_pk = ANY($1)`, moved); err != nil {
			return err
		}
	}
	// One at a time: a comment stored under both must not meet itself.
	for i := range media {
		if _, err := tx.Exec(ctx, `UPDATE comments c SET taken_at = $3 WHERE c.taken_at = $2 AND c.media_pk = $1
			AND NOT EXISTS (SELECT 1 FROM comments x WHERE x.taken_at = $3 AND x.media_pk = $1 AND x.comment_pk = c.comment_pk)`,
			media[i], from[i], to[i]); err != nil {
			return err
		}
	}
	return recount(ctx, tx, moved)
}

// settleCommentTimes puts the comments about to be stored (tmp_comments)
// under their posts' times, and moves the rows stored of them under the
// posts' pk times there first, so that they are updated and not stored a
// second time. A comment stored under both already keeps its two rows.
func settleCommentTimes(ctx context.Context, tx pgx.Tx, media []int64) error {
	if _, err := tx.Exec(ctx, `UPDATE tmp_comments x SET taken_at = i.taken_at FROM post_index i
		WHERE i.media_pk = x.media_pk AND i.taken_at <> x.taken_at`); err != nil {
		return err
	}
	at := pkTimes(media)
	_, err := tx.Exec(ctx, `UPDATE comments c SET taken_at = x.taken_at
		FROM tmp_comments x JOIN (SELECT DISTINCT * FROM unnest($1::bigint[], $2::timestamptz[])) AS o(media, old) ON o.media = x.media_pk
		WHERE o.old <> x.taken_at AND c.taken_at = o.old AND c.taken_at = ANY($2) AND c.media_pk = x.media_pk AND c.comment_pk = x.comment_pk
		  AND NOT EXISTS (SELECT 1 FROM comments k WHERE k.taken_at = x.taken_at AND k.media_pk = x.media_pk AND k.comment_pk = x.comment_pk)`,
		media, at)
	return err
}
