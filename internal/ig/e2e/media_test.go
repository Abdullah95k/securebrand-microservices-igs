package e2e

import (
	"context"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/abdullah95k/securebrand-contracts/conformance"
	mediav1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/media/v1"

	igstaskv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/igs/task/v1"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/config"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/fakeig"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/httpapi"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/api"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/dispatch"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/normalize"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/parse"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/topics"
)

// A job that asks for media files gets each post's renditions downloaded
// into object storage (ready, with a size and hash); once the analysis
// service acknowledges them, the janitor deletes the objects.
func TestMediaPipeline(t *testing.T) {
	sp := spec()
	sp.Profiles, sp.PostsPerProfile = 1, 12
	s := Start(t, Options{Spec: sp})
	s.StartMedia(t)
	ctx := context.Background()
	lim := s.Limits()
	lim.IncludeMedia, lim.VideoPolicy = true, igstaskv1.VideoPolicy_VIDEO_POLICY_SD
	p := s.World.Profiles()[0]
	job := s.Crawl(t, p.Username, full, lim, nil)
	if st := s.Wait(t, 3*time.Minute, job); st[job].Counters["media_queued"] == 0 {
		t.Fatalf("no media queued: %v", st[job].Counters)
	}
	var ready int
	deadline := time.Now().Add(time.Minute)
	for {
		if err := s.DB.QueryRow(ctx, `SELECT count(*) FROM media WHERE status = 'ready' AND user_pk = $1`, p.PK).Scan(&ready); err != nil {
			t.Fatal(err)
		}
		var pending int
		_ = s.DB.QueryRow(ctx, `SELECT count(*) FROM media WHERE status = 'discovered' AND user_pk = $1 AND owner_type = 'post'`, p.PK).Scan(&pending)
		if ready > 0 && pending == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("media not downloaded: %d ready, %d discovered", ready, pending)
		}
		time.Sleep(200 * time.Millisecond)
	}
	// Every reel has its video, and every picture and video of a carousel is
	// there: the pages give a video's one address three times.
	for name, q := range map[string]string{
		"reels": `SELECT count(*), count(*) FILTER (WHERE EXISTS (SELECT 1 FROM media m WHERE m.media_pk = p.media_pk AND m.kind = 'reel' AND m.status = 'ready'))
			FROM posts p WHERE p.owner_pk = $1 AND p.product_type = 'clips' AND p.status = 'visible'`,
		"videos in carousels": `SELECT count(*), count(*) FILTER (WHERE status = 'ready') FROM media WHERE user_pk = $1 AND kind = 'video' AND parent_media_pk IS NOT NULL`,
	} {
		var all, with int
		if err := s.DB.QueryRow(ctx, q, p.PK).Scan(&all, &with); err != nil {
			t.Fatal(err)
		}
		if all == 0 || with != all {
			t.Fatalf("%s: %d of %d have their video", name, with, all)
		}
	}
	// fakeig signs its CDN URLs for days, as Instagram does: none may be
	// found expired before its download.
	var expired int
	if err := s.DB.QueryRow(ctx, `SELECT count(*) FROM media WHERE status = 'expired' AND user_pk = $1`, p.PK).Scan(&expired); err != nil {
		t.Fatal(err)
	}
	if expired > 0 {
		t.Fatalf("%d media expired before download (ready %d)", expired, ready)
	}
	rows, err := s.DB.Query(ctx, `SELECT media_id::text, s3_bucket, s3_key, size_bytes, sha256 FROM media WHERE status = 'ready' AND user_pk = $1`, p.PK)
	if err != nil {
		t.Fatal(err)
	}
	type obj struct {
		id, bucket, key string
		size            int64
		sha             []byte
	}
	var objs []obj
	for rows.Next() {
		var o obj
		if err := rows.Scan(&o.id, &o.bucket, &o.key, &o.size, &o.sha); err != nil {
			t.Fatal(err)
		}
		objs = append(objs, o)
	}
	rows.Close()
	for _, o := range objs {
		if o.size == 0 || len(o.sha) != 32 {
			t.Fatalf("media %s: size %d sha %x", o.id, o.size, o.sha)
		}
		if _, err := s.S3.StatObject(ctx, o.bucket, o.key, minio.StatObjectOptions{}); err != nil {
			t.Fatalf("object %s: %v", o.key, err)
		}
	}
	// Each stored file is announced on content.media.ready.v1 in the
	// contract's form (REQ-019 slice 2).
	opt := conformance.Options{Production: true}
	announced := map[string]bool{}
	for _, r := range s.ReadTopic(t, topics.ContentMediaReady, 3*time.Second) {
		var m mediav1.MediaReady
		if err := proto.Unmarshal(r.Value, &m); err != nil {
			t.Fatal(err)
		}
		checkHeaders(t, r, &m)
		if err := conformance.MediaReady(&m, opt); err != nil {
			t.Errorf("%s: %v", m.MediaId, err)
		}
		if string(r.Key) != m.MediaId || m.Attempt != 1 || m.DeleteAfter.AsTime().Sub(m.StoredAt.AsTime()) != 72*time.Hour {
			t.Errorf("%s: key %s attempt %d deadline %v", m.MediaId, r.Key, m.Attempt, m.DeleteAfter.AsTime().Sub(m.StoredAt.AsTime()))
		}
		announced[m.MediaId] = true
	}
	for _, o := range objs {
		if !announced[normalize.MediaID(o.id)] {
			t.Errorf("media %s stored but not announced", o.id)
		}
	}
	// The analysis service acknowledges every object; another platform's
	// ack on the shared topic is left alone.
	ack := func(id string) *mediav1.MediaProcessed {
		return &mediav1.MediaProcessed{EventId: id + ":ack", MediaId: id, Consumer: s.Cfg.Media.RequiredConsumers[0],
			Status: mediav1.ProcessStatus_PROCESS_STATUS_PROCESSED, ProcessedAt: timestamppb.Now(), Platform: "ig"}
	}
	b := s.Producer.NewBatch()
	if err := b.AddProto(ctx, topics.ContentMediaProcessed, "tt:media:x", ack("tt:media:x")); err != nil {
		t.Fatal(err)
	}
	for _, o := range objs {
		id := normalize.MediaID(o.id)
		if err := b.AddProto(ctx, topics.ContentMediaProcessed, id, ack(id)); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(time.Minute)
	for {
		var left int
		_ = s.DB.QueryRow(ctx, `SELECT count(*) FROM media WHERE status = 'ready' AND user_pk = $1`, p.PK).Scan(&left)
		if left == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d objects still ready after the acks", left)
		}
		time.Sleep(200 * time.Millisecond)
	}
	for _, o := range objs {
		if _, err := s.S3.StatObject(ctx, o.bucket, o.key, minio.StatObjectOptions{}); err == nil {
			t.Fatalf("object %s still stored", o.key)
		}
	}
	deleted := 0
	for _, r := range s.ReadTopic(t, topics.ContentMediaDeleted, 3*time.Second) {
		var m mediav1.MediaDeleted
		if err := proto.Unmarshal(r.Value, &m); err != nil {
			t.Fatal(err)
		}
		checkHeaders(t, r, &m)
		if err := conformance.MediaDeleted(&m, opt); err != nil || m.Reason != mediav1.DeleteReason_DELETE_REASON_PROCESSED {
			t.Errorf("%s: %v, reason %v", m.MediaId, err, m.Reason)
		}
		deleted++
	}
	if deleted != len(objs) {
		t.Errorf("%d deletions recorded for %d files", deleted, len(objs))
	}
}

// Erasing a commenter redacts their comments, and a crawl after it stores
// their new sightings redacted; erasing a profile deletes everything read
// from it, and a crawl after it stores nothing.
func TestErasure(t *testing.T) {
	sp := spec()
	sp.Profiles = 2
	s := Start(t, Options{Spec: sp})
	s.StartEraser()
	ctx := context.Background()
	admin := s.Key(t, httpapi.ScopeAdmin)
	lim := s.Limits()
	p, other := s.World.Profiles()[0], s.World.Profiles()[1]
	s.Wait(t, 3*time.Minute, s.Crawl(t, p.Username, full, lim, nil), s.Crawl(t, other.Username, full, lim, nil))

	// A commenter with stored comments.
	var name string
	var authorPK int64
	if err := s.DB.QueryRow(ctx, `SELECT a.username, a.author_pk FROM comment_authors a JOIN comments c ON c.author_key = a.author_key
		WHERE c.owner_pk = $1 GROUP BY a.username, a.author_pk ORDER BY count(*) DESC LIMIT 1`, p.PK).Scan(&name, &authorPK); err != nil {
		t.Fatal(err)
	}
	// Profile discovery met both: the erasures must forget them there too.
	for _, x := range []struct {
		u  string
		pk int64
	}{{name, authorPK}, {p.Username, p.PK}} {
		if _, err := s.DB.Exec(ctx, `INSERT INTO discovery_candidates (username, user_pk, status, vet) VALUES ($1, $2, 'below', '{"found":true}')`,
			x.u, x.pk); err != nil {
			t.Fatal(err)
		}
		if _, err := s.DB.Exec(ctx, `INSERT INTO discovery_vets (username, vetted_at, user_pk, status, sightings, vet)
			VALUES ($1, now(), $2, 'below', '{}', '{"found":true}')`, x.u, x.pk); err != nil {
			t.Fatal(err)
		}
	}
	// The profile is also a source of another candidate's audience.
	if _, err := s.DB.Exec(ctx, `INSERT INTO discovery_candidates (username, sources) VALUES ('fan_of_p', 1)`); err != nil {
		t.Fatal(err)
	}
	if _, err := s.DB.Exec(ctx, `INSERT INTO discovery_sources (username, source_pk) VALUES ('fan_of_p', $1)`, p.PK); err != nil {
		t.Fatal(err)
	}
	discovered := func(pk int64) int {
		return count(t, s, `SELECT (SELECT count(*) FROM discovery_candidates WHERE user_pk = $1) + (SELECT count(*) FROM discovery_vets WHERE user_pk = $1)`, pk)
	}
	one := func(q string, args ...any) int64 {
		t.Helper()
		var n int64
		if err := s.DB.QueryRow(ctx, q, args...).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	var key []byte
	if err := s.DB.QueryRow(ctx, `SELECT author_key FROM comment_authors WHERE author_pk = $1`, authorPK).Scan(&key); err != nil {
		t.Fatal(err)
	}
	theirs := one(`SELECT count(*) FROM comments WHERE author_pk = $1`, authorPK)
	// D-098: the author's comments stay, as written, under their
	// replacement; what describes them goes.
	var e api.Erasure
	if code := s.Do(t, admin, "POST", "/v1/erasure-requests", map[string]any{"subject_type": "author", "username": name}, &e); code != http.StatusAccepted {
		t.Fatalf("author erasure: %d", code)
	}
	waitErasure(t, s, admin, e.ID.String())
	var stand int64
	var repl string
	if err := s.DB.QueryRow(ctx, `SELECT stand_pk, replacement_id FROM suppression WHERE subject_key = encode($1, 'hex')`, key).Scan(&stand, &repl); err != nil {
		t.Fatal(err)
	}
	if stand >= 0 || !strings.HasPrefix(repl, "ig:account:erased:") {
		t.Fatalf("replacement %q, stand-in %d", repl, stand)
	}
	if n := one(`SELECT count(*) FROM comments WHERE author_pk = $1`, authorPK); n != 0 {
		t.Fatalf("%d comments still name the erased author", n)
	}
	if n := one(`SELECT count(*) FROM comments WHERE author_pk = $1 AND NOT redacted AND text IS NOT NULL`, stand); n != theirs || n == 0 {
		t.Fatalf("%d of the author's %d comments kept as written", n, theirs)
	}
	if n := one(`SELECT count(*) FROM comment_authors WHERE author_key = $1`, key); n != 0 {
		t.Fatalf("the author's row survived")
	}
	if n := discovered(authorPK); n != 0 {
		t.Fatalf("%d discovery rows of the erased author left", n)
	}
	// Seen again: stored under the same replacement, nothing personal.
	s.Wait(t, 3*time.Minute, s.Crawl(t, p.Username, full, lim, nil))
	if n := one(`SELECT count(*) FROM comments WHERE author_pk = $1`, authorPK) + one(`SELECT count(*) FROM comment_authors WHERE author_key = $1`, key); n != 0 {
		t.Fatalf("the erased author was written back: %d", n)
	}
	if n := one(`SELECT count(*) FROM comments WHERE author_pk = $1 AND NOT redacted AND text IS NOT NULL`, stand); n < theirs {
		t.Fatalf("read again, %d of the author's %d comments still have their text", n, theirs)
	}

	// The whole profile: its posts and comments stay under the replacement;
	// the profile, its history and its pictures go.
	posts := one(`SELECT count(*) FROM posts WHERE owner_pk = $1`, p.PK)
	// One of the other profile's reels uses this one's original sound.
	const named = `SELECT count(*) FROM posts WHERE (music->>'artist_pk')::bigint = $1 AND music->>'artist' <> ''`
	sounds := one(named, p.PK)
	if tag, err := s.DB.Exec(ctx, `UPDATE posts SET music = (SELECT music FROM posts WHERE (music->>'artist_pk')::bigint = $1 LIMIT 1)
		WHERE media_pk = (SELECT media_pk FROM posts WHERE owner_pk = $2 AND music IS NOT NULL LIMIT 1)`, p.PK, other.PK); err != nil || tag.RowsAffected() != 1 || sounds == 0 {
		t.Fatalf("the sound: %v %v, %d of their own", tag, err, sounds)
	}
	if code := s.Do(t, admin, "POST", "/v1/erasure-requests", map[string]any{"subject_type": "profile", "username": p.Username}, &e); code != http.StatusAccepted {
		t.Fatalf("profile erasure: %d", code)
	}
	waitErasure(t, s, admin, e.ID.String())
	var pstand int64
	if err := s.DB.QueryRow(ctx, `SELECT stand_pk FROM suppression s JOIN erasure_requests r ON r.replacement_id = s.replacement_id WHERE r.id = $1`,
		e.ID).Scan(&pstand); err != nil {
		t.Fatal(err)
	}
	if n := one(`SELECT count(*) FROM posts WHERE owner_pk = $1`, pstand); n != posts || n == 0 {
		t.Fatalf("%d of the profile's %d posts kept under its replacement", n, posts)
	}
	for _, q := range []string{`SELECT count(*) FROM posts WHERE owner_pk = $1`, `SELECT count(*) FROM comments WHERE owner_pk = $1`,
		`SELECT count(*) FROM profile_snapshots WHERE user_pk = $1`, `SELECT count(*) FROM profiles WHERE user_pk = $1`,
		`SELECT count(*) FROM media WHERE user_pk = $1`, `SELECT count(*) FROM profile_schedule WHERE user_pk = $1`} {
		if n := one(q, p.PK); n != 0 {
			t.Fatalf("%s: %d rows of the erased profile left", q, n)
		}
	}
	if n := discovered(p.PK); n != 0 {
		t.Fatalf("%d discovery rows of the erased profile left", n)
	}
	if n := one(`SELECT count(*) FROM discovery_sources WHERE source_pk = $1`, p.PK) +
		one(`SELECT sources FROM discovery_candidates WHERE username = 'fan_of_p' AND $1::bigint > 0`, p.PK); n != 0 {
		t.Fatalf("the erased profile still counts in another candidate's audience (%d)", n)
	}
	if n := one(`SELECT coalesce((stats->>'republished')::bigint, 0) FROM erasure_requests WHERE id = $1`, e.ID); n == 0 {
		t.Fatal("nothing republished")
	}
	// A crawl after the erasure stores nothing personal and nothing under
	// the real id; the other profile is untouched.
	s.Wait(t, 3*time.Minute, s.Crawl(t, p.Username, full, lim, &igstaskv1.ProfileScope{UserPk: p.PK}))
	if n := one(`SELECT count(*) FROM posts WHERE owner_pk = $1`, p.PK) + one(`SELECT count(*) FROM profiles WHERE user_pk = $1`, p.PK); n != 0 {
		t.Fatalf("%d rows written back under the real id after the erasure", n)
	}
	if n := one(named, p.PK) + one(`SELECT count(*) FROM posts WHERE music->>'artist' = $1`, p.Username); n != 0 {
		t.Fatalf("%d posts still name the erased maker of their sound", n)
	}
	if n := one(`SELECT count(*) FROM posts WHERE music->>'artist_erased_id' <> '' AND (music->>'artist_pk')::bigint = $1 AND music->>'audio_id' <> ''`, pstand); n != sounds+1 {
		t.Fatalf("%d posts keep the erased maker's sound, want %d", n, sounds+1)
	}
	if one(named, other.PK) == 0 {
		t.Fatal("the other profile's sounds lost their name")
	}
	if one(`SELECT count(*) FROM posts WHERE owner_pk = $1`, other.PK) == 0 {
		t.Fatal("the other profile's posts went too")
	}
}

func waitErasure(t *testing.T, s *Stack, key, id string) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		var e api.Erasure
		if code := s.Do(t, key, "GET", "/v1/erasure-requests/"+id, nil, &e); code != http.StatusOK {
			t.Fatalf("get erasure: %d", code)
		}
		if e.Status == "done" {
			return
		}
		if e.Status == "failed" || time.Now().After(deadline) {
			t.Fatalf("erasure %s: %s %v", id, e.Status, e.Error)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// D-097: with media collected, each commenter's profile picture is stored
// as media owned by their account and downloaded, once per picture.
func TestCommenterAvatars(t *testing.T) {
	sp := spec()
	sp.Profiles, sp.PostsPerProfile = 1, 2
	s := Start(t, Options{Spec: sp})
	s.StartMedia(t)
	ctx := context.Background()
	lim := s.Limits()
	lim.IncludeMedia, lim.IncludeComments = true, true
	p := s.World.Profiles()[0]
	s.Wait(t, 3*time.Minute, s.Crawl(t, p.Username, full, lim, nil))
	var commenters int
	if err := s.DB.QueryRow(ctx, `SELECT count(DISTINCT author_pk) FROM comments c JOIN posts p ON p.media_pk = c.media_pk
		WHERE p.owner_pk = $1 AND author_pk IS NOT NULL AND author_pk <> $1`, p.PK).Scan(&commenters); err != nil {
		t.Fatal(err)
	}
	if commenters == 0 {
		t.Skip("the fake world gave this profile's posts no comments")
	}
	for deadline := time.Now().Add(time.Minute); ; time.Sleep(200 * time.Millisecond) {
		var ready, rows int
		if err := s.DB.QueryRow(ctx, `SELECT count(*) FILTER (WHERE status = 'ready'), count(*) FROM media
			WHERE owner_type = 'profile' AND user_pk <> $1`, p.PK).Scan(&ready, &rows); err != nil {
			t.Fatal(err)
		}
		if rows != commenters {
			if time.Now().After(deadline) {
				t.Fatalf("%d commenter pictures for %d commenters, want one each", rows, commenters)
			}
			continue
		}
		if ready == rows {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d of %d commenter pictures downloaded", ready, rows)
		}
	}
}

// A first read fetches the videos of the last days only. Of an older post's
// video it takes the still picture (limits.backfill_video_policy).
func TestFirstReadLeavesOldVideos(t *testing.T) {
	sp := spec()
	sp.Profiles, sp.PostsPerProfile = 1, 24
	window := time.Since(fakeig.Epoch) + 5*24*time.Hour
	s := Start(t, Options{Spec: sp, Config: func(c *config.Config) {
		c.IG.Limits.IncludeMedia = true
		c.IG.Schedule.PostRefreshWindow = window
	}})
	s.StartMedia(t)
	ctx := context.Background()
	p := s.World.Profiles()[0]
	client, err := dispatch.SystemClient(ctx, s.DB, "igsctl")
	if err != nil {
		t.Fatal(err)
	}
	r, err := s.Dispatch.Register(ctx, s.Cfg, dispatch.Registration{ClientID: client, Ref: "u:" + p.Username, Tier: "warm", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	if st := s.Wait(t, 3*time.Minute, r.Backfill.ID.String())[r.Backfill.ID.String()]; st.Counters["media_queued"] == 0 {
		t.Fatalf("no media queued: %v", st.Counters)
	}
	const q = `SELECT count(*) FILTER (WHERE m.variant = 'hd' AND p.taken_at > $2), count(*) FILTER (WHERE m.variant = 'hd' AND p.taken_at > $2 AND m.status = 'ready'),
			count(*) FILTER (WHERE m.variant = 'hd' AND p.taken_at <= $2), count(*) FILTER (WHERE m.variant = 'hd' AND p.taken_at <= $2 AND m.status <> 'discovered'),
			count(*) FILTER (WHERE m.variant <> 'hd' AND m.status <> 'ready')
		FROM media m JOIN posts p ON p.media_pk = coalesce(m.parent_media_pk, m.media_pk) WHERE m.user_pk = $1 AND m.owner_type = 'post'`
	var recent, recentReady, old, oldTouched, pictures int
	for deadline := time.Now().Add(time.Minute); ; time.Sleep(200 * time.Millisecond) {
		if err := s.DB.QueryRow(ctx, q, p.PK, time.Now().Add(-window)).Scan(&recent, &recentReady, &old, &oldTouched, &pictures); err != nil {
			t.Fatal(err)
		}
		if recent > 0 && recentReady == recent && pictures == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d of %d recent videos ready, %d pictures not", recentReady, recent, pictures)
		}
	}
	if old == 0 || oldTouched != 0 {
		t.Fatalf("%d of %d old videos were fetched", oldTouched, old)
	}
	t.Logf("%d recent videos fetched, %d old ones left", recent, old)
}

// A file whose address ran out before its download was never handed over: the
// next read of its post brings an address that works, and it is fetched then.
func TestExpiredFileIsFetchedLater(t *testing.T) {
	sp := spec()
	sp.Profiles, sp.PostsPerProfile = 1, 6
	s := Start(t, Options{Spec: sp})
	s.StartMedia(t)
	ctx := context.Background()
	p := s.World.Profiles()[0]
	lim := s.Limits()
	lim.IncludeMedia = true
	id := ""
	for _, pt := range p.Posts {
		if pt.MediaType == 1 {
			id = parse.MediaID(strconv.FormatInt(pt.PK, 10), "original")
			break
		}
	}
	if id == "" {
		t.Fatal("the account has no photo")
	}
	if _, err := s.DB.Exec(ctx, `INSERT INTO media (media_id, source_media_id, variant, kind, owner_type, user_pk, status, last_error)
		VALUES ($1, 'x', 'original', 'photo', 'post', $2, 'expired', 'source url expired before download')`, id, p.PK); err != nil {
		t.Fatal(err)
	}
	s.Wait(t, 3*time.Minute, s.Crawl(t, p.Username, full, lim, nil))
	for deadline := time.Now().Add(time.Minute); ; time.Sleep(200 * time.Millisecond) {
		if st := one[string](t, s, `SELECT status FROM media WHERE media_id = $1`, id); st == "ready" {
			return
		} else if time.Now().After(deadline) {
			t.Fatalf("the file is still %q", st)
		}
	}
}
