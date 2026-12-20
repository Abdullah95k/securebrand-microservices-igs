package gdpr

import (
	"context"
	"testing"
	"time"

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
	stats, err := e.Erase(ctx, x, false)
	if err != nil || stats["posts_owned"] != 1 || stats["profiles"] != 1 || stats["applied"] != 0 {
		t.Fatalf("record: %v %v", stats, err)
	}
	if n(`SELECT count(*) FROM profiles`)+n(`SELECT count(*) FROM suppression`) != 1 {
		t.Fatal("record mode changed something")
	}
	if _, err := e.Erase(ctx, x, true); err != nil {
		t.Fatal(err)
	}
	stand := suppress.StandPK(x.Replacement)
	checks := map[string]int64{
		`SELECT count(*) FROM profiles`:                                                  0,
		`SELECT count(*) FROM profile_snapshots`:                                         0,
		`SELECT count(*) FROM comment_authors`:                                           0,
		`SELECT count(*) FROM media WHERE owner_type = 'profile'`:                        0,
		`SELECT count(*) FROM posts WHERE owner_pk = 7`:                                  0,
		`SELECT count(*) FROM comments WHERE text = 'as written' AND author_pk < 0`:      1,
		`SELECT count(*) FROM comments WHERE text = 'under their post' AND owner_pk < 0`: 1,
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
	stats, err = e.Erase(ctx, x2, true)
	if err != nil || stats["posts_owned"] != 0 || stats["comments_by_them"] != 0 {
		t.Fatalf("replay: %v %v", stats, err)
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
	p := postRecord(envelope(normalize.KindPost, "post", 100, now), er.Stand, er.Replacement, "C1", &now,
		[]byte(`[{"user_pk":"8","username":"kept"},{"user_pk":"-5","erased_id":"ig:account:erased:abc"}]`), nil, er)
	if err := conformance.Post(p, conformance.Options{Production: true}); err != nil {
		t.Fatalf("post: %v", err)
	}
	if !p.GetEnvelope().GetPartial() || p.GetAccountId() != er.Replacement || p.GetAccount().GetHandle() != "" || len(p.GetTagged()) != 2 ||
		p.GetTagged()[1].GetId() != er.Replacement || p.GetTagged()[0].GetHandle() != "kept" {
		t.Fatalf("post %v", p)
	}
	c := commentRecord(envelope(normalize.KindComment, "comment", 1, now), 101, "ig:account:8", true, &now, er)
	if err := conformance.Comment(c, conformance.Options{Production: true}); err != nil {
		t.Fatalf("comment: %v", err)
	}
	if c.GetAuthor().GetAccount().GetId() != er.Replacement || c.GetText() != nil {
		t.Fatalf("comment %v", c)
	}
}
