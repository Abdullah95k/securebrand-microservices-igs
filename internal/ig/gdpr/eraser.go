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
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/minio/minio-go/v7"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/types/known/timestamppb"

	contentv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/content/v1"

	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/emit"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/normalize"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/topics"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/kafka"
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
}

type request struct {
	id          uuid.UUID
	subject     string
	authorKey   []byte
	userPK      *int64
	replacement string
}

// NewReplacement is a fresh replacement id for an erasure igs starts itself
// (the admin API); one from lifecycle.erasure.v1 carries its own.
func NewReplacement() string {
	b := make([]byte, 12)
	_, _ = rand.Read(b)
	return "ig:account:erased:" + hex.EncodeToString(b)
}

// Tick processes up to 10 requests, oldest first: pending ones, and in apply
// mode the ones only recorded so far.
func (e *Eraser) Tick(ctx context.Context) error {
	apply := e.Mode == ModeApply
	rows, err := e.DB.Query(ctx, `SELECT id, subject_type, author_key, user_pk, coalesce(replacement_id, '') FROM erasure_requests
		WHERE status = 'pending' OR (status = 'recorded' AND $1) ORDER BY created_at LIMIT 10`, apply)
	if err != nil {
		return err
	}
	reqs, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (request, error) {
		var q request
		return q, r.Scan(&q.id, &q.subject, &q.authorKey, &q.userPK, &q.replacement)
	})
	if err != nil {
		return err
	}
	for _, r := range reqs {
		stats, err := e.process(ctx, r, apply)
		if err != nil {
			slog.Error("igs erasure failed", "request", r.id, "err", err)
			_, _ = e.DB.Exec(ctx, `UPDATE erasure_requests SET status = 'failed', error = $2 WHERE id = $1`, r.id, err.Error())
			continue
		}
		sb, _ := json.Marshal(stats)
		status := "recorded"
		if apply {
			status = "done"
		}
		// Done: the request keeps no personal field (only the keyed hash).
		if _, err := e.DB.Exec(ctx, `UPDATE erasure_requests SET status = $2, stats = $3, completed_at = now(),
				user_pk = CASE WHEN $4 THEN NULL ELSE user_pk END, input = CASE WHEN $4 THEN '{}'::jsonb ELSE input END
			WHERE id = $1`, r.id, status, sb, apply); err != nil {
			return err
		}
		slog.Info("igs erasure", "request", r.id, "status", status, "stats", stats)
	}
	return nil
}

// Erasure is one person to erase: by profile pk, or by author key alone.
type Erasure struct {
	UserPK      int64
	AuthorKey   []byte
	Replacement string
}

func (e *Eraser) process(ctx context.Context, r request, apply bool) (map[string]int64, error) {
	x := Erasure{AuthorKey: r.authorKey, Replacement: r.replacement}
	if r.userPK != nil {
		x.UserPK = *r.userPK
	}
	switch r.subject {
	case "author", "profile":
	default:
		return nil, fmt.Errorf("unknown subject type %q", r.subject)
	}
	if x.Replacement == "" {
		x.Replacement = NewReplacement()
		if _, err := e.DB.Exec(ctx, `UPDATE erasure_requests SET replacement_id = $2 WHERE id = $1`, r.id, x.Replacement); err != nil {
			return nil, err
		}
	}
	return e.Erase(ctx, x, apply)
}

// touched are the records an erasure changed, to republish.
type touched struct {
	posts    map[int64]bool
	comments map[int64]bool
	account  int64 // the profile pk, for the account topics' tombstones
	objects  []object
}

type object struct{ id, bucket, key string }

// Erase applies D-098 to one person, idempotently: replaying it gives the
// same rows. Without apply it only counts (and changes nothing).
func (e *Eraser) Erase(ctx context.Context, x Erasure, apply bool) (map[string]int64, error) {
	if len(x.AuthorKey) == 0 && x.UserPK != 0 {
		x.AuthorKey = emit.AuthorKey(e.HMACKey, x.UserPK)
	}
	if len(x.AuthorKey) == 0 || x.Replacement == "" {
		return nil, fmt.Errorf("an erasure needs the person's key and a replacement id")
	}
	stats := map[string]int64{}
	t := touched{posts: map[int64]bool{}, comments: map[int64]bool{}}
	var er suppress.Erased
	tx, err := e.DB.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if er, err = e.erase(ctx, tx, &x, stats, &t); err != nil {
		return nil, err
	}
	if !apply {
		stats["applied"] = 0
		return stats, nil // rolled back: counts only
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	stats["applied"] = 1
	if e.Suppression != nil {
		e.Suppression.AddErased(x.AuthorKey, er)
	}
	for _, o := range t.objects {
		if e.S3 != nil && o.bucket != "" && o.key != "" {
			if err := e.S3.RemoveObject(ctx, o.bucket, o.key, minio.RemoveObjectOptions{}); err != nil {
				return nil, err
			}
		}
	}
	n, err := e.republish(ctx, er, t)
	stats["republished"] = n
	return stats, err
}

// erase changes the rows in tx and notes what it touched.
func (e *Eraser) erase(ctx context.Context, tx pgx.Tx, x *Erasure, stats map[string]int64, t *touched) (suppress.Erased, error) {
	er := suppress.Erased{Replacement: x.Replacement, Stand: suppress.StandPK(x.Replacement)}
	// The suppression entry: the keyed hash, mapped to the replacement. A
	// second erasure of the same person keeps the first replacement.
	if err := tx.QueryRow(ctx, `INSERT INTO suppression (subject_type, subject_key, replacement_id, stand_pk) VALUES ('author', $1, $2, $3)
		ON CONFLICT (subject_type, subject_key) DO UPDATE SET replacement_id = coalesce(suppression.replacement_id, EXCLUDED.replacement_id),
			stand_pk = coalesce(suppression.stand_pk, EXCLUDED.stand_pk)
		RETURNING replacement_id, stand_pk`, hex.EncodeToString(x.AuthorKey), er.Replacement, er.Stand).Scan(&er.Replacement, &er.Stand); err != nil {
		return er, err
	}
	if x.UserPK == 0 {
		// Known by their comments only: their commenter row names their pk.
		_ = tx.QueryRow(ctx, `SELECT coalesce(author_pk, 0) FROM comment_authors WHERE author_key = $1`, x.AuthorKey).Scan(&x.UserPK)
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
	_ = tx.QueryRow(ctx, `SELECT coalesce(username, '') FROM profiles WHERE user_pk = $1`, pk).Scan(&username)
	ref := "u:" + username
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
		RETURNING media_id::text, coalesce(s3_bucket, ''), coalesce(s3_key, '')`, pk)
	if err != nil {
		return er, err
	}
	objs, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (object, error) {
		var o object
		return o, r.Scan(&o.id, &o.bucket, &o.key)
	})
	if err != nil {
		return er, err
	}
	t.objects = objs
	stats["profile_pictures"] += int64(len(objs))
	// What describes them goes.
	for _, q := range []struct {
		name, sql string
		args      []any
	}{
		{"profile_snapshots", `DELETE FROM profile_snapshots WHERE user_pk = $1`, []any{pk}},
		{"crawl_cursors", `DELETE FROM crawl_cursors WHERE scope_id = $1 AND scope_type IN ('profile_grid','profile_reels')`, []any{pk}},
		{"discovery_sources", `WITH d AS (DELETE FROM discovery_sources WHERE source_pk = $1 RETURNING username)
			UPDATE discovery_candidates c SET sources = greatest(c.sources - 1, 0) FROM d WHERE c.username = d.username`, []any{pk}},
		{"discovery_own_sources", `DELETE FROM discovery_sources WHERE username IN
			(SELECT username FROM discovery_candidates WHERE user_pk = $1 OR username = $2)`, []any{pk, username}},
		{"discovery_vets", `DELETE FROM discovery_vets WHERE user_pk = $1 OR username = $2`, []any{pk, username}},
		{"discovery_candidates", `DELETE FROM discovery_candidates WHERE user_pk = $1 OR username = $2`, []any{pk, username}},
		{"fb_candidates", `DELETE FROM fb_candidates WHERE user_pk = $1`, []any{pk}},
		{"schedule", `DELETE FROM profile_schedule WHERE user_pk = $1 OR profile_ref = $2`, []any{pk, ref}},
		{"jobs", `UPDATE jobs SET profile_ref = 'erased', user_pk = NULL, params = params - 'profile' - 'candidate'
			WHERE user_pk = $1 OR profile_ref = $2`, []any{pk, ref}},
		{"profiles", `DELETE FROM profiles WHERE user_pk = $1`, []any{pk}},
	} {
		if err := exec(q.name, q.sql, q.args...); err != nil {
			return er, err
		}
	}
	return er, nil
}

// republish sends the touched posts and comments again with the replacement
// id and a higher version (partial records: only their account fields), and
// tombstones for the person's key on the account topics.
func (e *Eraser) republish(ctx context.Context, er suppress.Erased, t touched) (int64, error) {
	if e.Producer == nil {
		return 0, nil
	}
	b := e.Producer.NewBatch()
	now := time.Now()
	var n int64
	env := func(kind, entity string, native int64) *contentv1.Envelope {
		return envelope(kind, entity, native, now)
	}
	account := func(pk int64) string {
		if pk == er.Stand {
			return er.Replacement
		}
		return normalize.ID("account", strconv.FormatInt(pk, 10))
	}
	for mpk := range t.posts {
		var owner int64
		var shortcode string
		var taken *time.Time
		var tags, coauthors []byte
		if err := e.DB.QueryRow(ctx, `SELECT owner_pk, coalesce(shortcode, ''), taken_at, coalesce(usertags, '[]'), coalesce(coauthors, '[]')
			FROM posts WHERE media_pk = $1`, mpk).Scan(&owner, &shortcode, &taken, &tags, &coauthors); err != nil {
			continue
		}
		p := postRecord(env(normalize.KindPost, "post", mpk), owner, account(owner), shortcode, taken, tags, coauthors, er)
		if err := b.AddProto(ctx, topics.ContentPost, p.Envelope.Id, p); err != nil {
			return n, err
		}
		n++
	}
	for cpk := range t.comments {
		var mpk, owner int64
		var author *int64
		var created *time.Time
		if err := e.DB.QueryRow(ctx, `SELECT media_pk, owner_pk, author_pk, created_at FROM comments WHERE comment_pk = $1`, cpk).
			Scan(&mpk, &owner, &author, &created); err != nil {
			continue
		}
		c := commentRecord(env(normalize.KindComment, "comment", cpk), mpk, account(owner), author != nil && *author == er.Stand, created, er)
		if err := b.AddProto(ctx, topics.ContentComment, c.PostId, c); err != nil {
			return n, err
		}
		n++
	}
	if t.account > 0 {
		id := normalize.ID("account", strconv.FormatInt(t.account, 10))
		for _, topic := range []string{topics.ContentAccount, topics.ContentAccountSnapshot} {
			b.Add(ctx, &kgo.Record{Topic: e.Producer.Topic(topic), Key: []byte(id)}) // a tombstone
			n++
		}
	}
	return n, b.Wait(ctx)
}

// envelope is a republished record's envelope: partial, a higher version.
func envelope(kind, entity string, native int64, now time.Time) *contentv1.Envelope {
	nat := strconv.FormatInt(native, 10)
	return &contentv1.Envelope{Platform: normalize.Platform, Kind: kind, Id: normalize.ID(entity, nat), NativeId: nat,
		ObservedAt: timestamppb.New(now), Version: now.UnixMicro(), Partial: true,
		Provenance: &contentv1.Provenance{Collector: "igs", Acquisition: contentv1.Acquisition_ACQUISITION_SCRAPED_LOGGED_OUT,
			ParserVersion: "erasure:1"}}
}

// postRecord is a republished post: partial, its account fields only.
func postRecord(v *contentv1.Envelope, owner int64, ownerID, shortcode string, taken *time.Time, tags, coauthors []byte,
	er suppress.Erased) *contentv1.Post {
	p := &contentv1.Post{Envelope: v, AccountId: ownerID, Account: ref(owner, ownerID, er)}
	if shortcode != "" {
		p.Url = "https://www.instagram.com/p/" + shortcode + "/"
	}
	if taken != nil {
		p.PublishedAt = &contentv1.Time{At: timestamppb.New(*taken), Precision: contentv1.TimePrecision_TIME_PRECISION_EXACT}
	}
	p.Tagged, p.Coauthors = refs(tags, er, 0), refs(coauthors, er, owner)
	normalize.Seal(v, p)
	return p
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
