// Package gdpr carries out igs's erasure requests on schema ig, under the
// owner's D-098: only personal data is deleted. What describes the person
// (their profile, its history, their profile pictures, their commenter row,
// discovery's reads of them) goes; their posts, comments, media and metrics
// stay, with the text as written, under a replacement id
// ("ig:account:erased:<random>", the same in every service), and the
// affected records are republished with it. Later content of theirs gets
// the same replacement id. Subjects are resolved locally; no Instagram
// request is made, and no subject id is logged.
package gdpr

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/minio/minio-go/v7"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	contentv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/content/v1"
	lifecyclev1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/lifecycle/v1"

	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/emit"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/normalize"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/topics"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/kafka"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/metrics"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/suppress"
)

// Modes of ig.erasure.mode.
const (
	ModeRecord = "record" // count what an erasure would change, change nothing
	ModeApply  = "apply"
)

// Eraser processes erasure requests. DB is a pool on schema ig.
type Eraser struct {
	DB       *pgxpool.Pool
	S3       *minio.Client // nil: stored objects are left to the janitor's orphan sweep
	Producer *kafka.Producer
	// Suppression, when set, learns the subject at once (in-process
	// crawlers); others reload the table.
	Suppression *suppress.Suppression
	// HMACKey keys a profile's pk into its author key (ig.privacy).
	HMACKey []byte
	// Mode is ModeRecord (the default) or ModeApply.
	Mode string
	// Settle is how long after the rows were first changed a second pass
	// runs, before the request is answered: until then crawlers may not know
	// the person, and records on their way may write them back.
	Settle time.Duration
	// KeptRaw: raw answers are kept, so a request is done only once
	// RawSweep has cleaned them (the contract's DONE covers them). Until
	// then it stays applied and is passed over again every day.
	KeptRaw bool
}

// Statuses of an erasure request: pending; recorded (record mode); applied
// (its rows are changed; see progress); then done, or refused. failed is
// tried again.

type request struct {
	id          uuid.UUID
	subject     string
	authorKey   []byte
	userPK      *int64
	replacement string
	// requestID is the lifecycle.erasure.v1 record's, which gets an answer;
	// empty for the admin API's.
	requestID string
	stats     map[string]int64
	progress  *progress
}

// progress is an applied request's state (erasure_requests.progress): what
// its last pass changed and still has to send. Cleared once done.
type progress struct {
	// First and Last are when the rows were changed.
	First time.Time `json:"first"`
	Last  time.Time `json:"last"`
	// Held: igs held something about the person.
	Held bool `json:"held,omitempty"`
	// Sent: the last pass's records are sent and its files deleted.
	Sent        bool     `json:"sent,omitempty"`
	Replacement string   `json:"replacement,omitempty"`
	Stand       int64    `json:"stand,omitempty"`
	Posts       []int64  `json:"posts,omitempty"`
	Comments    []int64  `json:"comments,omitempty"`
	Sounds      []string `json:"sounds,omitempty"`
	// Account is the profile pk, for the account topics' tombstones.
	Account int64 `json:"account,omitempty"`
	// PK and Names are what the raw answers know the person by.
	PK    int64    `json:"pk,omitempty"`
	Names []string `json:"names,omitempty"`
	// WaitRaw: only the raw sweep is left; RawClean: it is through.
	WaitRaw  bool     `json:"wait_raw,omitempty"`
	RawClean bool     `json:"raw_clean,omitempty"`
	Objects  []object `json:"objects,omitempty"`
}

type object struct {
	Bucket string `json:"bucket"`
	Key    string `json:"key"`
}

// retryAfter is when a failed try is repeated.
const retryAfter = time.Minute

// NewReplacement is a fresh replacement id for an erasure igs starts itself
// (the admin API); one from lifecycle.erasure.v1 carries its own.
func NewReplacement() string {
	b := make([]byte, 12)
	_, _ = rand.Read(b)
	return "ig:account:erased:" + hex.EncodeToString(b)
}

// Tick processes up to 10 requests, oldest first: pending ones and those
// whose last try failed, and in apply mode the ones only recorded so far and
// the ones not finished yet.
func (e *Eraser) Tick(ctx context.Context) error {
	apply := e.Mode == ModeApply
	rows, err := e.DB.Query(ctx, `SELECT id, subject_type, author_key, user_pk, coalesce(replacement_id, ''), coalesce(input->>'request_id', ''), stats, progress
		FROM erasure_requests WHERE (status IN ('pending', 'failed') OR (status IN ('recorded', 'applied') AND $1))
			AND (retry_at IS NULL OR retry_at <= now()) ORDER BY created_at LIMIT 10`, apply)
	if err != nil {
		return err
	}
	reqs, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (request, error) {
		var q request
		return q, r.Scan(&q.id, &q.subject, &q.authorKey, &q.userPK, &q.replacement, &q.requestID, &q.stats, &q.progress)
	})
	if err != nil {
		return err
	}
	for i := range reqs {
		r := &reqs[i]
		status, err := e.process(ctx, r, apply)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			slog.Error("igs erasure failed; trying again", "request", r.id, "err", err)
			metrics.ErasureOut.WithLabelValues("failed").Inc()
			if _, err := e.DB.Exec(ctx, `UPDATE erasure_requests SET status = CASE WHEN status = 'applied' THEN status ELSE 'failed' END,
				error = $2, retry_at = now() + $3::interval WHERE id = $1`, r.id, err.Error(), retryAfter); err != nil {
				return err
			}
			continue
		}
		slog.Info("igs erasure", "request", r.id, "status", status, "stats", r.stats)
	}
	return nil
}

// Erasure is one person to erase: by profile pk, or by author key alone.
type Erasure struct {
	UserPK      int64
	AuthorKey   []byte
	Replacement string
}

// process takes a request as far as it goes now, and returns its status.
func (e *Eraser) process(ctx context.Context, r *request, apply bool) (string, error) {
	if r.subject == subjectInvalid {
		return e.refuse(ctx, r, lifecyclev1.ErasureRefusal_ERASURE_REFUSAL_INVALID, apply)
	}
	if r.progress == nil || r.progress.Sent {
		x := Erasure{AuthorKey: r.authorKey, Replacement: r.replacement}
		if r.userPK != nil {
			x.UserPK = *r.userPK
		}
		switch r.subject {
		case "author", "profile":
		default:
			return "", fmt.Errorf("unknown subject type %q", r.subject)
		}
		if x.Replacement == "" {
			x.Replacement = NewReplacement()
			if _, err := e.DB.Exec(ctx, `UPDATE erasure_requests SET replacement_id = $2 WHERE id = $1`, r.id, x.Replacement); err != nil {
				return "", err
			}
		}
		err := e.change(ctx, r, x, apply)
		if errors.Is(err, errReplacementTaken) {
			return e.refuse(ctx, r, lifecyclev1.ErasureRefusal_ERASURE_REFUSAL_REPLACEMENT_TAKEN, apply)
		}
		if err != nil {
			return "", err
		}
		if !apply {
			return "recorded", e.recorded(ctx, r)
		}
	}
	p := r.progress
	if err := e.send(ctx, r); err != nil {
		return "", err
	}
	again := p.First.Add(e.Settle)
	wait := e.KeptRaw && !p.RawClean && !p.Last.Before(again)
	if wait {
		again = p.Last.Add(24 * time.Hour)
	}
	if p.Last.Before(again) {
		r.progress = &progress{First: p.First, Last: p.Last, Held: p.Held, Sent: true, Replacement: p.Replacement, PK: p.PK,
			Names: p.Names, WaitRaw: wait, RawClean: p.RawClean}
		_, err := e.DB.Exec(ctx, `UPDATE erasure_requests SET progress = $2, stats = $3, error = NULL, retry_at = $4 WHERE id = $1`,
			r.id, r.progress, r.stats, again)
		return "applied", err
	}
	res := lifecyclev1.ErasureResult_ERASURE_RESULT_DONE
	if !p.Held {
		res = lifecyclev1.ErasureResult_ERASURE_RESULT_NOTHING_HELD
	}
	if err := e.answer(ctx, r, res, 0); err != nil {
		return "", err
	}
	return "done", e.close(ctx, r, "done", "")
}

// recorded notes what a request would change (record mode).
func (e *Eraser) recorded(ctx context.Context, r *request) error {
	_, err := e.DB.Exec(ctx, `UPDATE erasure_requests SET status = 'recorded', stats = $2, completed_at = now(), error = NULL, retry_at = NULL
		WHERE id = $1`, r.id, r.stats)
	return err
}

// close finishes a request, which keeps no personal field (only the keyed
// hash).
func (e *Eraser) close(ctx context.Context, r *request, status, why string) error {
	_, err := e.DB.Exec(ctx, `UPDATE erasure_requests SET status = $2, stats = $3, error = NULLIF($4, ''), completed_at = now(),
		user_pk = NULL, input = '{}', progress = NULL, retry_at = NULL WHERE id = $1`, r.id, status, r.stats, why)
	return err
}

// refuse ends a request that can't be applied. In record mode it is only
// noted, and refused once the mode is apply.
func (e *Eraser) refuse(ctx context.Context, r *request, why lifecyclev1.ErasureRefusal, apply bool) (string, error) {
	r.stats = map[string]int64{"refused": 1}
	if !apply {
		return "recorded", e.recorded(ctx, r)
	}
	if err := e.answer(ctx, r, lifecyclev1.ErasureResult_ERASURE_RESULT_REFUSED, why); err != nil {
		return "", err
	}
	return "refused", e.close(ctx, r, "refused", strings.ToLower(strings.TrimPrefix(why.String(), "ERASURE_REFUSAL_")))
}

// errReplacementTaken: the replacement id already stands for someone else.
var errReplacementTaken = errors.New("the replacement id is taken")

// touched are the records an erasure changed, to republish.
type touched struct {
	posts    map[int64]bool
	comments map[int64]bool
	sounds   map[string]bool
	account  int64
	objects  []object
	names    []string
	// known: the person was erased before.
	known bool
}

// change applies D-098 to one person's rows, idempotently: replaying it
// gives the same rows. Without apply it only counts (and changes nothing);
// with it, what is to be sent is stored with the change (r.progress).
func (e *Eraser) change(ctx context.Context, r *request, x Erasure, apply bool) error {
	if len(x.AuthorKey) == 0 && x.UserPK != 0 {
		x.AuthorKey = emit.AuthorKey(e.HMACKey, x.UserPK)
	}
	if len(x.AuthorKey) == 0 || x.Replacement == "" {
		return fmt.Errorf("an erasure needs the person's key and a replacement id")
	}
	stats := map[string]int64{}
	t := touched{posts: map[int64]bool{}, comments: map[int64]bool{}, sounds: map[string]bool{}}
	tx, err := e.DB.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	er, err := e.erase(ctx, tx, &x, stats, &t)
	if err != nil {
		return err
	}
	if !apply {
		stats["applied"] = 0
		r.stats = stats
		return nil // rolled back: counts only
	}
	now := time.Now()
	p := &progress{First: now, Last: now, Replacement: er.Replacement, Stand: er.Stand, Account: t.account, Objects: t.objects,
		Posts: slices.Sorted(maps.Keys(t.posts)), Comments: slices.Sorted(maps.Keys(t.comments)), Sounds: slices.Sorted(maps.Keys(t.sounds)),
		PK: x.UserPK, Names: t.names}
	for _, n := range stats {
		p.Held = p.Held || n > 0
	}
	if r.progress == nil {
		p.Held = p.Held || t.known // a later pass knows them from the first
	}
	if q := r.progress; q != nil {
		p.First, p.Held, p.PK, p.WaitRaw, p.RawClean = q.First, p.Held || q.Held, cmp.Or(p.PK, q.PK), q.WaitRaw, q.RawClean
		p.Names = slices.Compact(slices.Sorted(slices.Values(append(p.Names, q.Names...))))
		for k, n := range r.stats {
			stats[k] += n
		}
	}
	stats["applied"] = 1
	if _, err := tx.Exec(ctx, `UPDATE erasure_requests SET status = 'applied', stats = $2, progress = $3, error = NULL, retry_at = NULL
		WHERE id = $1`, r.id, stats, p); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	r.stats, r.progress = stats, p
	if e.Suppression != nil {
		e.Suppression.AddErased(x.AuthorKey, er)
	}
	return nil
}

// send deletes the files of the request's last pass and republishes its
// records. It can be repeated.
func (e *Eraser) send(ctx context.Context, r *request) error {
	for _, o := range r.progress.Objects {
		if e.S3 == nil {
			return errors.New("no object store to delete their profile pictures from")
		}
		if err := e.S3.RemoveObject(ctx, o.Bucket, o.Key, minio.RemoveObjectOptions{}); err != nil {
			return err
		}
	}
	n, err := e.republish(ctx, r.progress)
	if err == nil {
		r.stats["republished"] += n
	}
	return err
}

// erase changes the rows in tx and notes what it touched.
func (e *Eraser) erase(ctx context.Context, tx pgx.Tx, x *Erasure, stats map[string]int64, t *touched) (suppress.Erased, error) {
	er := suppress.Erased{Replacement: x.Replacement, Stand: suppress.StandPK(x.Replacement)}
	var taken bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM suppression WHERE replacement_id = $1 AND (subject_type, subject_key) <> ('author', $2))`,
		x.Replacement, hex.EncodeToString(x.AuthorKey)).Scan(&taken); err != nil {
		return er, err
	}
	if taken {
		return er, errReplacementTaken
	}
	// The suppression entry: the keyed hash, mapped to the replacement. A
	// second erasure of the same person keeps the first replacement.
	if err := tx.QueryRow(ctx, `INSERT INTO suppression (subject_type, subject_key, replacement_id, stand_pk) VALUES ('author', $1, $2, $3)
		ON CONFLICT (subject_type, subject_key) DO UPDATE SET replacement_id = coalesce(suppression.replacement_id, EXCLUDED.replacement_id),
			stand_pk = coalesce(suppression.stand_pk, EXCLUDED.stand_pk)
		RETURNING replacement_id, stand_pk, xmax <> 0`, hex.EncodeToString(x.AuthorKey), er.Replacement, er.Stand).
		Scan(&er.Replacement, &er.Stand, &t.known); err != nil {
		return er, err
	}
	if x.UserPK == 0 {
		// Known by their comments only: their commenter row names their pk.
		if err := tx.QueryRow(ctx, `SELECT coalesce(author_pk, 0) FROM comment_authors WHERE author_key = $1`, x.AuthorKey).
			Scan(&x.UserPK); err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return er, err
		}
	}
	pk, stand := x.UserPK, er.Stand
	exec := func(name, sql string, args ...any) error {
		tag, err := tx.Exec(ctx, sql, args...)
		if err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		stats[name] += tag.RowsAffected()
		return nil
	}
	collect := func(name string, into map[int64]bool, sql string, args ...any) error {
		rows, err := tx.Query(ctx, sql, args...)
		if err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		ids, err := pgx.CollectRows(rows, pgx.RowTo[int64])
		if err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		stats[name] += int64(len(ids))
		for _, id := range ids {
			into[id] = true
		}
		return nil
	}
	if err := e.usernames(ctx, tx, x, t); err != nil {
		return er, err
	}
	if err := e.eraseSounds(ctx, tx, x, er, stats, t); err != nil {
		return er, err
	}
	// Their comments stay, as written, under the stand-in.
	if err := collect("comments_by_them", t.comments, `UPDATE comments SET author_pk = $2, extra = NULL
		WHERE author_key = $1 AND author_pk IS DISTINCT FROM $2 RETURNING comment_pk`, x.AuthorKey, stand); err != nil {
		return er, err
	}
	if err := exec("comment_authors", `DELETE FROM comment_authors WHERE author_key = $1`, x.AuthorKey); err != nil {
		return er, err
	}
	if pk <= 0 {
		return er, nil
	}
	t.account = pk
	var username string
	if err := tx.QueryRow(ctx, `SELECT coalesce(username, '') FROM profiles WHERE user_pk = $1`, pk).
		Scan(&username); err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return er, err
	}
	scheduled := []string{"id:" + strconv.FormatInt(pk, 10), "u:" + username}
	// Their posts and everything under them stay, owned by the stand-in.
	if err := collect("posts_owned", t.posts, `UPDATE posts SET owner_pk = $2 WHERE owner_pk = $1 RETURNING media_pk`, pk, stand); err != nil {
		return er, err
	}
	if err := collect("comments_under_their_posts", t.comments, `UPDATE comments SET owner_pk = $2 WHERE owner_pk = $1 RETURNING comment_pk`, pk, stand); err != nil {
		return er, err
	}
	for _, q := range []struct{ name, sql string }{
		{"post_index", `UPDATE post_index SET owner_pk = $2 WHERE owner_pk = $1`},
		{"post_owners", `UPDATE post_owners SET user_pk = $2 WHERE user_pk = $1`},
		{"post_metrics", `UPDATE post_metrics SET owner_pk = $2 WHERE owner_pk = $1`},
		{"post_edits", `UPDATE post_edits SET owner_pk = $2 WHERE owner_pk = $1`},
		{"comment_metrics", `UPDATE comment_metrics SET owner_pk = $2 WHERE owner_pk = $1`},
		{"comment_edits", `UPDATE comment_edits SET owner_pk = $2 WHERE owner_pk = $1`},
		{"highlights", `UPDATE highlights SET user_pk = $2 WHERE user_pk = $1`},
		{"post_refresh", `UPDATE post_refresh SET user_pk = $2 WHERE user_pk = $1`},
		// Their posts' pages won't be read.
		{"post_pages", `UPDATE post_pages SET user_pk = CASE WHEN user_pk = $1 THEN $2 ELSE user_pk END,
			owner_pk = CASE WHEN owner_pk = $1 THEN $2 ELSE owner_pk END,
			settled_at = CASE WHEN owner_pk = $1 THEN coalesce(settled_at, now()) ELSE settled_at END,
			outcome = CASE WHEN owner_pk = $1 AND settled_at IS NULL THEN 'erased' ELSE outcome END
			WHERE user_pk = $1 OR owner_pk = $1`},
		{"media_owned", `UPDATE media SET user_pk = $2 WHERE user_pk = $1 AND owner_type <> 'profile'`},
	} {
		if err := exec(q.name, q.sql, pk, stand); err != nil {
			return er, err
		}
	}
	// Where others' posts tag them or name them co-author: the stand-in and
	// the replacement id, without their handle, name or picture.
	for _, col := range []string{"usertags", "coauthors"} {
		if err := collect(col, t.posts, `UPDATE posts SET `+col+` = (SELECT jsonb_agg(CASE WHEN el->>'user_pk' = $1
				THEN (el - 'username' - 'full_name' - 'profile_pic_url' - 'is_verified') || jsonb_build_object('user_pk', $2::text, 'erased_id', $3::text)
				ELSE el END ORDER BY ord) FROM jsonb_array_elements(`+col+`) WITH ORDINALITY AS a(el, ord))
			WHERE `+col+` @> jsonb_build_array(jsonb_build_object('user_pk', $1::text)) RETURNING media_pk`,
			strconv.FormatInt(pk, 10), strconv.FormatInt(stand, 10), er.Replacement); err != nil {
			return er, err
		}
	}
	// Their profile pictures: files and rows.
	rows, err := tx.Query(ctx, `DELETE FROM media WHERE owner_type = 'profile' AND user_pk = $1
		RETURNING coalesce(s3_bucket, ''), coalesce(s3_key, '')`, pk)
	if err != nil {
		return er, err
	}
	objs, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (object, error) {
		var o object
		return o, r.Scan(&o.Bucket, &o.Key)
	})
	if err != nil {
		return er, err
	}
	t.objects = slices.DeleteFunc(slices.Clone(objs), func(o object) bool { return o.Bucket == "" || o.Key == "" })
	stats["profile_pictures"] += int64(len(objs))
	// What describes them goes.
	for _, q := range []struct {
		name, sql string
		args      []any
	}{
		{"profile_snapshots", `DELETE FROM profile_snapshots WHERE user_pk = $1`, []any{pk}},
		{"crawl_cursors", `DELETE FROM crawl_cursors WHERE scope_id = $1 AND scope_type IN ('profile_grid','profile_reels','profile_list','profile_gap')`, []any{pk}},
		{"discovery_sources", `WITH d AS (DELETE FROM discovery_sources WHERE source_pk = $1 RETURNING username)
			UPDATE discovery_candidates c SET sources = greatest(c.sources - 1, 0) FROM d WHERE c.username = d.username`, []any{pk}},
		{"discovery_own_sources", `DELETE FROM discovery_sources WHERE username IN
			(SELECT username FROM discovery_candidates WHERE user_pk = $1 OR username = $2)`, []any{pk, username}},
		{"discovery_vets", `DELETE FROM discovery_vets WHERE user_pk = $1 OR username = $2`, []any{pk, username}},
		{"discovery_candidates", `DELETE FROM discovery_candidates WHERE user_pk = $1 OR username = $2`, []any{pk, username}},
		{"fb_candidates", `DELETE FROM fb_candidates WHERE user_pk = $1`, []any{pk}},
		{"schedule", `DELETE FROM profile_schedule WHERE user_pk = $1 OR profile_ref = ANY($2)`, []any{pk, scheduled}},
		{"jobs", `UPDATE jobs SET profile_ref = 'erased', user_pk = NULL, params = params - 'profile' - 'candidate'
			WHERE user_pk = $1 OR profile_ref = ANY($2)`, []any{pk, scheduled}},
		{"profiles", `DELETE FROM profiles WHERE user_pk = $1`, []any{pk}},
	} {
		if err := exec(q.name, q.sql, q.args...); err != nil {
			return er, err
		}
	}
	return er, nil
}

// usernames collects what igs knew the person as, before it goes.
func (e *Eraser) usernames(ctx context.Context, tx pgx.Tx, x *Erasure, t *touched) error {
	rows, err := tx.Query(ctx, `SELECT DISTINCT lower(username) FROM (
			SELECT username FROM comment_authors WHERE author_key = $1
			UNION SELECT username FROM profiles WHERE user_pk = $2
			UNION SELECT username FROM profile_snapshots WHERE user_pk = $2
			UNION SELECT username FROM discovery_candidates WHERE user_pk = $2
			UNION SELECT username FROM discovery_vets WHERE user_pk = $2
			UNION SELECT substr(profile_ref, 3) FROM profile_schedule WHERE user_pk = $2 AND profile_ref LIKE 'u:%'
			UNION SELECT el->>'username' FROM posts, jsonb_array_elements(usertags) el
				WHERE usertags @> jsonb_build_array(jsonb_build_object('user_pk', $3::text)) AND el->>'user_pk' = $3
			UNION SELECT el->>'username' FROM posts, jsonb_array_elements(coauthors) el
				WHERE coauthors @> jsonb_build_array(jsonb_build_object('user_pk', $3::text)) AND el->>'user_pk' = $3
		) named WHERE username <> ''`, x.AuthorKey, x.UserPK, strconv.FormatInt(x.UserPK, 10))
	if err != nil {
		return fmt.Errorf("usernames: %w", err)
	}
	if t.names, err = pgx.CollectRows(rows, pgx.RowTo[string]); err != nil {
		return fmt.Errorf("usernames: %w", err)
	}
	return nil
}

// eraseSounds takes the person's name off the original sounds they made, in
// every post that uses one (artist is their username, and the title is made
// from it); the sound's ID stays. A row stored before artist_pk was kept is
// theirs by a username igs knew them by, or by its sound's ID.
func (e *Eraser) eraseSounds(ctx context.Context, tx pgx.Tx, x *Erasure, er suppress.Erased, stats map[string]int64, t *touched) error {
	rows, err := tx.Query(ctx, `WITH theirs AS (
			SELECT media_pk, taken_at, music->>'audio_id' AS sound FROM posts WHERE music @> '{"original_audio": true}'
				AND (music->>'artist_pk' = $1 OR (NOT music ? 'artist_pk' AND lower(music->>'artist') = ANY($2)))
		)
		UPDATE posts p SET music = (p.music - 'title' - 'artist') || jsonb_build_object('artist_pk', $3::text, 'artist_erased_id', $4::text)
		WHERE p.music @> '{"original_audio": true}' AND ((p.taken_at, p.media_pk) IN (SELECT taken_at, media_pk FROM theirs)
			OR (NOT p.music ? 'artist_pk' AND p.music->>'audio_id' IN (SELECT sound FROM theirs WHERE sound <> '')))
		RETURNING p.media_pk, coalesce(p.music->>'audio_id', '')`,
		strconv.FormatInt(x.UserPK, 10), t.names, strconv.FormatInt(er.Stand, 10), er.Replacement)
	if err != nil {
		return fmt.Errorf("sounds: %w", err)
	}
	var mpk int64
	var sound string
	tag, err := pgx.ForEachRow(rows, []any{&mpk, &sound}, func() error {
		t.posts[mpk] = true
		if sound != "" {
			t.sounds[sound] = true
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("sounds: %w", err)
	}
	stats["posts_with_their_sound"] += tag.RowsAffected()
	return nil
}

// republish sends the touched posts and comments again with the replacement
// id and a higher version (partial records: only their account fields), the
// person's original sounds without their name, and tombstones for the
// person's key on the account topics.
func (e *Eraser) republish(ctx context.Context, p *progress) (int64, error) {
	if e.Producer == nil {
		return 0, nil
	}
	er := suppress.Erased{Replacement: p.Replacement, Stand: p.Stand}
	b := e.Producer.NewBatch()
	now := time.Now()
	var n int64
	env := func(kind, entity string, native int64) *contentv1.Envelope {
		return envelope(kind, entity, strconv.FormatInt(native, 10), now)
	}
	account := func(pk int64) string {
		if pk == er.Stand {
			return er.Replacement
		}
		return normalize.ID("account", strconv.FormatInt(pk, 10))
	}
	for _, mpk := range p.Posts {
		var owner int64
		var shortcode string
		var taken *time.Time
		var tags, coauthors, music []byte
		if err := e.DB.QueryRow(ctx, `SELECT owner_pk, coalesce(shortcode, ''), taken_at, coalesce(usertags, '[]'), coalesce(coauthors, '[]'),
			coalesce(music, '{}') FROM posts WHERE media_pk = $1`, mpk).Scan(&owner, &shortcode, &taken, &tags, &coauthors, &music); errors.Is(err, pgx.ErrNoRows) {
			continue
		} else if err != nil {
			return n, err
		}
		p := postRecord(env(normalize.KindPost, "post", mpk), owner, account(owner), shortcode, taken, tags, coauthors, music, er)
		if err := b.AddProto(ctx, topics.ContentPost, p.Envelope.Id, p); err != nil {
			return n, err
		}
		n++
	}
	for _, cpk := range p.Comments {
		var mpk, owner int64
		var author *int64
		var created *time.Time
		if err := e.DB.QueryRow(ctx, `SELECT media_pk, owner_pk, author_pk, created_at FROM comments WHERE comment_pk = $1`, cpk).
			Scan(&mpk, &owner, &author, &created); errors.Is(err, pgx.ErrNoRows) {
			continue
		} else if err != nil {
			return n, err
		}
		c := commentRecord(env(normalize.KindComment, "comment", cpk), mpk, account(owner), author != nil && *author == er.Stand, created, er)
		if err := b.AddProto(ctx, topics.ContentComment, c.PostId, c); err != nil {
			return n, err
		}
		n++
	}
	for _, id := range p.Sounds {
		a := soundRecord(id, now, er)
		if err := b.AddProto(ctx, topics.ContentAudio, a.Envelope.Id, a); err != nil {
			return n, err
		}
		n++
	}
	if p.Account > 0 {
		id := normalize.ID("account", strconv.FormatInt(p.Account, 10))
		for _, topic := range []string{topics.ContentAccount, topics.ContentAccountSnapshot} {
			b.Add(ctx, &kgo.Record{Topic: e.Producer.Topic(topic), Key: []byte(id)}) // a tombstone
			n++
		}
	}
	return n, b.Wait(ctx)
}

// envelope is a republished record's envelope: partial, a higher version.
func envelope(kind, entity, nat string, now time.Time) *contentv1.Envelope {
	return &contentv1.Envelope{Platform: normalize.Platform, Kind: kind, Id: normalize.ID(entity, nat), NativeId: nat,
		ObservedAt: timestamppb.New(now), Version: now.UnixMicro(), Partial: true,
		Provenance: &contentv1.Provenance{Collector: "igs", Acquisition: contentv1.Acquisition_ACQUISITION_SCRAPED_LOGGED_OUT,
			ParserVersion: "erasure:1"}}
}

// postRecord is a republished post: partial, its account fields only.
func postRecord(v *contentv1.Envelope, owner int64, ownerID, shortcode string, taken *time.Time, tags, coauthors, music []byte,
	er suppress.Erased) *contentv1.Post {
	p := &contentv1.Post{Envelope: v, AccountId: ownerID, Account: ref(owner, ownerID, er)}
	if shortcode != "" {
		p.Url = "https://www.instagram.com/p/" + shortcode + "/"
	}
	if taken != nil {
		p.PublishedAt = &contentv1.Time{At: timestamppb.New(*taken), Precision: contentv1.TimePrecision_TIME_PRECISION_EXACT}
	}
	p.Tagged, p.Coauthors = refs(tags, er, 0), refs(coauthors, er, owner)
	var m struct {
		AudioID string `json:"audio_id"`
		Erased  string `json:"artist_erased_id"`
	}
	if json.Unmarshal(music, &m) == nil && m.Erased != "" {
		p.Audio = &contentv1.AudioRef{Original: proto.Bool(true), AuthorId: m.Erased}
		if m.AudioID != "" {
			p.Audio.AudioId = normalize.ID(normalize.KindAudio, m.AudioID)
		}
	}
	normalize.Seal(v, p)
	return p
}

// soundRecord is an erased person's original sound: whole, not partial, so
// that readers drop the title and the artist it had.
func soundRecord(id string, now time.Time, er suppress.Erased) *contentv1.Audio {
	v := envelope(normalize.KindAudio, normalize.KindAudio, id, now)
	v.Partial = false
	a := &contentv1.Audio{Envelope: v, Author: &contentv1.AccountRef{Id: er.Replacement}, Original: proto.Bool(true), Url: normalize.AudioURL(id),
		Status: &contentv1.Status{Availability: contentv1.Availability_AVAILABILITY_VISIBLE}}
	normalize.Seal(v, a)
	return a
}

// commentRecord is a republished comment: partial, its account fields only.
func commentRecord(v *contentv1.Envelope, mpk int64, ownerID string, byThem bool, created *time.Time, er suppress.Erased) *contentv1.Comment {
	c := &contentv1.Comment{Envelope: v, PostId: normalize.ID("post", strconv.FormatInt(mpk, 10)), AccountId: ownerID}
	if byThem {
		c.Author = &contentv1.Author{Account: &contentv1.AccountRef{Id: er.Replacement}}
	}
	if created != nil {
		c.PublishedAt = &contentv1.Time{At: timestamppb.New(*created), Precision: contentv1.TimePrecision_TIME_PRECISION_EXACT}
	}
	normalize.Seal(v, c)
	return c
}

// ref is a post owner's reference: the replacement id for the erased
// person, else the account's id.
func ref(pk int64, id string, er suppress.Erased) *contentv1.AccountRef {
	if pk == er.Stand {
		return &contentv1.AccountRef{Id: er.Replacement}
	}
	return &contentv1.AccountRef{Id: id, NativeId: strconv.FormatInt(pk, 10)}
}

// refs rebuilds a post's tagged accounts or co-authors from their stored
// JSON (protojson of ig.v1 UserTag or Coauthor), the erased person as their
// replacement id alone; skip leaves out the owner among co-authors.
func refs(b []byte, er suppress.Erased, skip int64) []*contentv1.AccountRef {
	var els []struct {
		UserPK   string `json:"user_pk"`
		Username string `json:"username"`
		FullName string `json:"full_name"`
		Pic      string `json:"profile_pic_url"`
		Verified *bool  `json:"is_verified"`
		ErasedID string `json:"erased_id"`
	}
	if json.Unmarshal(b, &els) != nil {
		return nil
	}
	var out []*contentv1.AccountRef
	for _, el := range els {
		pk, _ := strconv.ParseInt(el.UserPK, 10, 64)
		switch {
		case skip != 0 && pk == skip:
		case el.ErasedID != "":
			out = append(out, &contentv1.AccountRef{Id: el.ErasedID})
		default:
			r := &contentv1.AccountRef{Handle: el.Username, DisplayName: el.FullName, PictureUrl: el.Pic, Verified: el.Verified,
				Url: normalize.ProfileURL(el.Username)}
			if pk != 0 {
				r.NativeId = el.UserPK
				r.Id = normalize.ID("account", el.UserPK)
			}
			out = append(out, r)
		}
	}
	return out
}
