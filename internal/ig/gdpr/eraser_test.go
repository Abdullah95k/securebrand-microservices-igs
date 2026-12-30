package gdpr

import (
	"context"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/abdullah95k/securebrand-contracts/conformance"

	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/normalize"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/store"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/suppress"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/testenv"
)

// D-098: record mode counts and changes nothing; apply keeps the person's
// posts and comments under the stand-in and deletes what describes them; a
// replay changes nothing more and keeps the first replacement.
func TestEraseRecordApplyReplay(t *testing.T) {
	db := testenv.PostgresIG(t)
	ctx := context.Background()
	if _, err := store.IGLayout.EnsurePartitions(ctx, db, time.Now(), store.PartitionWindow{}); err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{
		`INSERT INTO profiles (user_pk, username, author_key, biography) VALUES (7, 'gone', '\x01', 'about me')`,
		`INSERT INTO posts (media_pk, owner_pk, taken_at, shortcode, media_type, content_hash, first_seen_at, last_seen_at, usertags)
			VALUES (100, 7, now(), 'C1', 1, '\x00', now(), now(), '[{"user_pk":"8","username":"kept"}]'),
			(101, 8, now(), 'C2', 1, '\x00', now(), now(), '[{"user_pk":"7","username":"gone","full_name":"Gone"},{"user_pk":"9","username":"other"}]')`,
		`INSERT INTO comments (taken_at, comment_pk, media_pk, owner_pk, author_pk, author_key, text, created_at, content_hash, first_seen_at, last_seen_at)
			VALUES (now(), 1, 101, 8, 7, '\x07', 'as written', now(), '\x00', now(), now()),
			(now(), 2, 100, 7, 9, '\x09', 'under their post', now(), '\x00', now(), now())`,
		`INSERT INTO comment_authors (author_key, author_pk, username, first_seen_at, last_seen_at) VALUES ('\x07', 7, 'gone', now(), now())`,
		`INSERT INTO media (media_id, source_media_id, variant, kind, owner_type, user_pk) VALUES (gen_random_uuid(), 'profile:7', 'original', 'profile_pic', 'profile', 7)`,
		`INSERT INTO post_pages (media_pk, user_pk, owner_pk, shortcode, taken_at, next_try_at) VALUES (100, 7, 7, 'C1', now(), now()), (101, 7, 8, 'C2', now(), now())`,
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	e := &Eraser{DB: db, HMACKey: []byte("k")}
	x := Erasure{UserPK: 7, AuthorKey: []byte{0x07}, Replacement: "ig:account:erased:first"}
	n := func(q string) int64 {
		var v int64
		if err := db.QueryRow(ctx, q).Scan(&v); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		return v
	}
	var r request
	if err := e.change(ctx, &r, x, false); err != nil || r.stats["posts_owned"] != 1 || r.stats["profiles"] != 1 || r.stats["applied"] != 0 ||
		r.progress != nil {
		t.Fatalf("record: %+v %v", r, err)
	}
	if n(`SELECT count(*) FROM profiles`)+n(`SELECT count(*) FROM suppression`) != 1 {
		t.Fatal("record mode changed something")
	}
	if err := e.change(ctx, &r, x, true); err != nil || !r.progress.Held {
		t.Fatalf("apply: %+v %v", r, err)
	}
	stand := suppress.StandPK(x.Replacement)
	checks := map[string]int64{
		`SELECT count(*) FROM profiles`:                                                                                                 0,
		`SELECT count(*) FROM profile_snapshots`:                                                                                        0,
		`SELECT count(*) FROM comment_authors`:                                                                                          0,
		`SELECT count(*) FROM media WHERE owner_type = 'profile'`:                                                                       0,
		`SELECT count(*) FROM posts WHERE owner_pk = 7`:                                                                                 0,
		`SELECT count(*) FROM post_pages WHERE user_pk = 7 OR owner_pk = 7`:                                                             0,
		`SELECT count(*) FROM post_pages WHERE media_pk = 100 AND outcome = 'erased'`:                                                   1,
		`SELECT count(*) FROM post_pages WHERE media_pk = 101 AND settled_at IS NULL`:                                                   1,
		`SELECT count(*) FROM comments WHERE text = 'as written' AND author_pk < 0`:                                                     1,
		`SELECT count(*) FROM comments WHERE text = 'under their post' AND owner_pk < 0`:                                                1,
		`SELECT count(*) FROM posts WHERE usertags @> '[{"erased_id":"ig:account:erased:first"}]' AND NOT usertags::text LIKE '%gone%'`: 1,
	}
	for q, want := range checks {
		if got := n(q); got != want {
			t.Errorf("%s: %d, want %d", q, got, want)
		}
	}
	if got := n(`SELECT owner_pk FROM posts WHERE media_pk = 100`); got != stand {
		t.Errorf("owner %d, want the stand-in %d", got, stand)
	}
	// A replay (another replacement id offered) changes nothing more.
	x2 := x
	x2.Replacement = "ig:account:erased:second"
	r = request{}
	if err := e.change(ctx, &r, x2, true); err != nil || r.stats["posts_owned"] != 0 || r.stats["comments_by_them"] != 0 {
		t.Fatalf("replay: %+v %v", r, err)
	}
	var repl string
	if err := db.QueryRow(ctx, `SELECT replacement_id FROM suppression`).Scan(&repl); err != nil || repl != x.Replacement {
		t.Fatalf("replacement after a replay: %q %v", repl, err)
	}
}

// The republished records are partial, conformant, and name the person by
// the replacement id alone.
func TestRepublishedRecords(t *testing.T) {
	er := suppress.Erased{Replacement: "ig:account:erased:abc", Stand: suppress.StandPK("ig:account:erased:abc")}
	now := time.Now()
	p := postRecord(envelope(normalize.KindPost, "post", "100", now), er.Stand, er.Replacement, "C1", &now,
		[]byte(`[{"user_pk":"8","username":"kept"},{"user_pk":"-5","erased_id":"ig:account:erased:abc"}]`), nil,
		[]byte(`{"audio_id":"900","original_audio":true,"artist_pk":"-5","artist_erased_id":"ig:account:erased:abc"}`), er)
	if err := conformance.Post(p, conformance.Options{Production: true}); err != nil {
		t.Fatalf("post: %v", err)
	}
	if !p.GetEnvelope().GetPartial() || p.GetAccountId() != er.Replacement || p.GetAccount().GetHandle() != "" || len(p.GetTagged()) != 2 ||
		p.GetTagged()[1].GetId() != er.Replacement || p.GetTagged()[0].GetHandle() != "kept" {
		t.Fatalf("post %v", p)
	}
	if a := p.GetAudio(); a.GetAudioId() != "ig:audio:900" || a.GetAuthorId() != er.Replacement || !a.GetOriginal() || a.GetArtist()+a.GetTitle() != "" {
		t.Fatalf("their sound on the post %v", a)
	}
	// Another's sound is left out: the partial record doesn't change it.
	if q := postRecord(envelope(normalize.KindPost, "post", "100", now), 8, "ig:account:8", "C1", &now, nil, nil,
		[]byte(`{"title":"Song","artist":"Band","audio_id":"1"}`), er); q.Audio != nil {
		t.Fatalf("another's sound %v", q.Audio)
	}
	a := soundRecord("900", now, er)
	if err := conformance.Envelope(a.Envelope, "audio", conformance.Options{Production: true}).Err(); err != nil {
		t.Fatalf("sound: %v", err)
	}
	if a.Envelope.Partial || a.Envelope.Id != "ig:audio:900" || a.Author.GetId() != er.Replacement || a.Artist+a.Title != "" || !a.GetOriginal() {
		t.Fatalf("sound %v", a)
	}
	c := commentRecord(envelope(normalize.KindComment, "comment", "1", now), 101, "ig:account:8", true, &now, er)
	if err := conformance.Comment(c, conformance.Options{Production: true}); err != nil {
		t.Fatalf("comment: %v", err)
	}
	if c.GetAuthor().GetAccount().GetId() != er.Replacement || c.GetText() != nil {
		t.Fatalf("comment %v", c)
	}
}

// An erased person's original sounds lose their name in every post that
// uses them: by the maker's ID, and in rows from before it was kept by a
// username igs knew, or by the sound's ID. Other sounds keep theirs.
func TestEraseSounds(t *testing.T) {
	db := testenv.PostgresIG(t)
	ctx := context.Background()
	if _, err := store.IGLayout.EnsurePartitions(ctx, db, time.Now(), store.PartitionWindow{}); err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{
		`INSERT INTO profiles (user_pk, username, author_key) VALUES (7, 'gone', '\x01')`,
		`INSERT INTO profile_snapshots (user_pk, captured_at, username) VALUES (7, now(), 'gone_before')`,
		`INSERT INTO posts (media_pk, owner_pk, taken_at, shortcode, media_type, content_hash, first_seen_at, last_seen_at, music)
			SELECT v.pk, v.owner, now(), 'C' || v.pk, 2, '\x00', now(), now(), v.music::jsonb FROM (VALUES
			(1, 7, '{"title":"gone - Original audio","artist":"gone","audio_id":"900","original_audio":true,"artist_pk":"7"}'),
			(2, 8, '{"title":"gone - Original audio","artist":"Gone","audio_id":"900","original_audio":true}'),
			(3, 8, '{"title":"Original audio","artist":"gone_before","audio_id":"901","original_audio":true}'),
			(4, 8, '{"title":"Original audio","artist":"a_name_igs_never_knew","audio_id":"901","original_audio":true}'),
			(5, 7, '{"title":"Original audio","artist":"kept","audio_id":"902","original_audio":true,"artist_pk":"8"}'),
			(6, 7, '{"title":"gone","artist":"gone","audio_id":"903"}'),
			(7, 8, '{"title":"Original audio","artist":"gone","audio_id":"904","original_audio":true,"artist_pk":"9"}'),
			(8, 8, NULL)) v(pk, owner, music)`,
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	e := &Eraser{DB: db, HMACKey: []byte("k")}
	x := Erasure{UserPK: 7, Replacement: "ig:account:erased:abc"}
	var r request
	if err := e.change(ctx, &r, x, true); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(r.progress.Posts, []int64{1, 2, 3, 4, 5, 6}) || !slices.Equal(r.progress.Sounds, []string{"900", "901"}) ||
		r.stats["posts_with_their_sound"] != 4 {
		t.Fatalf("touched %+v, stats %v", r.progress, r.stats)
	}
	rows, err := db.Query(ctx, `SELECT media_pk FROM posts WHERE music->>'artist_erased_id' = $1 AND music->>'artist_pk' = $2
		AND NOT music ? 'artist' AND NOT music ? 'title' AND music ? 'audio_id' ORDER BY 1`, x.Replacement, strconv.FormatInt(suppress.StandPK(x.Replacement), 10))
	if err != nil {
		t.Fatal(err)
	}
	if got, err := pgx.CollectRows(rows, pgx.RowTo[int64]); err != nil || !slices.Equal(got, []int64{1, 2, 3, 4}) {
		t.Fatalf("cleared %v %v, want 1 to 4", got, err)
	}
	var kept int
	if err := db.QueryRow(ctx, `SELECT count(*) FROM posts WHERE media_pk IN (5, 6, 7) AND music->>'artist' <> '' AND music->>'title' <> ''`).
		Scan(&kept); err != nil || kept != 3 {
		t.Fatalf("%d other sounds kept, want 3 (%v)", kept, err)
	}
	// Again: nothing more to change.
	if err := e.change(ctx, &r, x, true); err != nil || len(r.progress.Sounds) != 0 || r.stats["posts_with_their_sound"] != 4 {
		t.Fatalf("again: %+v %v %v", r.progress, r.stats, err)
	}
}
