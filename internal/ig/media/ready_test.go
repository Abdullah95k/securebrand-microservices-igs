package media

import (
	"context"
	"testing"

	"github.com/abdullah95k/securebrand-microservices-igs/internal/suppress"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/testenv"
)

// content.media.ready.v1's account_id: the account's id, or for an erased
// person's stand-in their replacement id (D-098), never the stand-in.
func TestReadyAccountID(t *testing.T) {
	db := testenv.PostgresIG(t)
	ctx := context.Background()
	rep := "ig:account:erased:abc"
	stand := suppress.StandPK(rep)
	for _, q := range []struct {
		sql  string
		args []any
	}{
		{`INSERT INTO suppression (subject_type, subject_key, replacement_id, stand_pk) VALUES ('author', 'aa', $1, $2)`, []any{rep, stand}},
		{`INSERT INTO media (media_id, source_media_id, variant, kind, owner_type, user_pk, media_pk) VALUES
			('00000000-0000-0000-0000-000000000001', 'post:1', 'original', 'photo', 'post', 7, 1),
			('00000000-0000-0000-0000-000000000002', 'post:2', 'original', 'photo', 'post', $1, 2),
			('00000000-0000-0000-0000-000000000003', 'profile:9', 'original', 'profile_pic', 'profile', 9, NULL)`, []any{stand}},
	} {
		if _, err := db.Exec(ctx, q.sql, q.args...); err != nil {
			t.Fatal(err)
		}
	}
	for id, want := range map[string]string{
		"00000000-0000-0000-0000-000000000001": "ig:account:7",
		"00000000-0000-0000-0000-000000000002": rep,
		"00000000-0000-0000-0000-000000000003": "ig:account:9",
	} {
		r, err := readyEvent(ctx, db, id, 1, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		if r.GetAccountId() != want {
			t.Errorf("%s: account_id %q, want %q", id, r.GetAccountId(), want)
		}
	}
}
