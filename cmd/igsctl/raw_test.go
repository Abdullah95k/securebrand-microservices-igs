package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/johannesboyne/gofakes3"
	"github.com/johannesboyne/gofakes3/backend/s3mem"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"

	"github.com/abdullah95k/securebrand-microservices-igs/internal/config"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/crawl/rawsink"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/parse"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/scrape/detect"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/scrape/graphql"
)

// rawBucket is an empty bucket "raw" in memory.
func rawBucket(t *testing.T) *minio.Client {
	t.Helper()
	srv := httptest.NewServer(gofakes3.New(s3mem.New()).Server())
	t.Cleanup(srv.Close)
	u, _ := url.Parse(srv.URL)
	s3, err := minio.New(u.Host, &minio.Options{Creds: credentials.NewStaticV4("k", "s", ""), Region: "us-east-1"})
	if err != nil {
		t.Fatal(err)
	}
	if err := s3.MakeBucket(context.Background(), "raw", minio.MakeBucketOptions{}); err != nil {
		t.Fatal(err)
	}
	return s3
}

// The command reads what the crawlers kept: the failures of the query, and
// as many readable responses as asked to compare with.
func TestRawShapes(t *testing.T) {
	ctx := context.Background()
	s3 := rawBucket(t)
	c := config.S3{RawBucket: "raw", RawPrefix: "igs/30d/", RawKeepPrefix: "igs/keep/failures/", RawSamplePrefix: "igs/keep/sample/"}
	sink := rawsink.New(s3, c.RawBucket, rawsink.Options{Prefix: c.RawPrefix, KeepPrefix: c.RawKeepPrefix, SamplePrefix: c.RawSamplePrefix, All: true})
	page := func(route, data string) []byte {
		return []byte(`<html><script type="application/json">{"canonicalRouteName":"` + route + `","result":{"data":` + data + `}}</script></html>`)
	}
	keep := func(query string, cls detect.Class, body []byte) {
		if sink.Capture(ctx, graphql.Raw{Query: query, Class: cls, Body: body, Vars: map[string]any{"shortcode": "AAA"}}) == "" {
			t.Fatal("not kept")
		}
		sink.FlushAll(ctx)
	}
	for range 3 {
		keep("post_page", detect.SchemaDrift, page("Unavailable", `{"viewer":{}}`))
		keep("post_page", detect.OK, page("Post", `{"xig_polaris_media":{"if_not_gated_logged_out":{"pk":"1","code":"AAA","taken_at":1766000000}}}`))
	}
	keep("post_page", detect.SchemaDrift, page("Another", `{"viewer":{}}`))
	keep("profile", detect.SchemaDrift, page("Profile", `{"user":null}`))

	res, err := shapes(ctx, s3, c, "post_page", time.Now().Add(-time.Hour), 200, 2)
	if err != nil {
		t.Fatal(err)
	}
	if res.Unreadable.Count != 4 || len(res.Unreadable.Groups) != 2 || res.Readable.Count != 2 {
		t.Fatalf("read %+v", res)
	}
	if g := res.Unreadable.Groups[0]; g.Count != 3 || g.Held != parse.HeldNoPost || len(g.Routes) != 1 || g.Routes[0] != "Unavailable" {
		t.Errorf("the most frequent shape first: %+v", g)
	}
	if g := res.Readable.Groups[0]; g.Held != "" || !g.NamesPost {
		t.Errorf("readable: %+v", g)
	}
	if res, err = shapes(ctx, s3, c, "post_page", time.Now().Add(-time.Hour), 1, 0); err != nil || res.Unreadable.Count != 1 || res.Readable.Count != 0 {
		t.Errorf("--max 1 --compare 0: %+v, %v", res, err)
	}
	if res, err = shapes(ctx, s3, c, "post_page", time.Now().Add(time.Hour), 200, 40); err != nil || res.Unreadable.Count != 0 || res.Readable.Count != 0 {
		t.Errorf("nothing since: %+v, %v", res, err)
	}
}

// raw lists finds the kept answers of the accounts whose list came back
// empty, by name and then by the id those answers give, beside accounts
// with posts.
func TestRawLists(t *testing.T) {
	ctx := context.Background()
	s3 := rawBucket(t)
	c := config.S3{RawBucket: "raw", RawPrefix: "igs/30d/", RawKeepPrefix: "igs/keep/failures/", RawSamplePrefix: "igs/keep/sample/"}
	sink := rawsink.New(s3, c.RawBucket, rawsink.Options{Prefix: c.RawPrefix, KeepPrefix: c.RawKeepPrefix, SamplePrefix: c.RawSamplePrefix, All: true})
	keep := func(query, body, exit string, vars map[string]any) {
		if sink.Capture(ctx, graphql.Raw{Query: query, Class: detect.OK, Body: []byte(body), Vars: vars, Exit: exit}) == "" {
			t.Fatal("not kept")
		}
		sink.FlushAll(ctx)
	}
	const post = `{"node":{"pk":"3000000000000000001","code":"AAA"}}`
	account := func(name, id, edges string, clips bool) {
		v := map[string]any{"username": name}
		keep("profile", fmt.Sprintf(`{"data":{"xig_user_by_username":{"pk":"1","id":"%s","username":"%s","has_any_clips":%v}}}`, id, name, clips), "isp#1", v)
		keep("grid_first", fmt.Sprintf(`{"data":{"xig_user_by_username":{"id":"%s","polaris_ordered_timeline_connection":{"edges":[%s],
			"page_info":{"has_next_page":false}}}}}`, id, edges), "isp#2", v)
		keep("reels", `{"data":{"node":{"polaris_clips_connection":{"edges":[],"page_info":{"has_next_page":false}}}}}`, "isp#3", map[string]any{"user_id": id})
		keep("reels", `{"data":{"node":null}}`, "isp#3", map[string]any{"user_id": id, "cursor": "later"})
	}
	account("Empty_One", "178001", "", true)
	account("empty_two", "178002", "", false)
	account("empty_two", "178002", post, false)
	account("with_posts", "178003", post, true)
	account("someone_else", "178004", post, true)
	for _, edges := range []string{"", post, post} { // asked again, as a browser asks
		keep("grid_first", fmt.Sprintf(`{"data":{"xig_user_by_username":{"id":"178004","polaris_ordered_timeline_connection":{"edges":[%s]}}}}`, edges),
			"isp#4", map[string]any{"username": "someone_else", "first": 12})
	}
	res, err := lists(ctx, s3, c, []listAccount{{pk: 1, names: []string{"empty_one"}, empty: true}, {pk: 2, names: []string{"empty_two"}, empty: true},
		{pk: 3, names: []string{"with_posts"}}}, time.Now().Add(-time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if res.EmptyAccounts != 2 || res.OtherAccounts != 1 || res.OnceWithPosts != 1 || res.ClipsTrue != 1 {
		t.Errorf("accounts: %+v", res)
	}
	for query, want := range map[string][3]int{"profile": {3, 0, 1}, "grid_first": {3, 1, 1}, "reels": {3, 0, 1}} {
		q := res.Queries[query]
		if got := [3]int{q.Empty.Answers, q.Empty.WithPosts, q.Others.Answers}; got != want || q.Empty.Accounts != 2 {
			t.Errorf("%s: %v (%d accounts), want %v", query, got, q.Empty.Accounts, want)
		}
	}
	if l := res.SecondLooks["grid_first"]; l.Answers != 3 || l.WithPosts != 2 || l.Accounts != 1 || l.Found != 1 || res.SecondLooks["reels"].Answers != 0 {
		t.Errorf("second looks: %+v", l)
	}
	b, _ := json.Marshal(res)
	for _, bad := range []string{"empty_one", "Empty_One", "empty_two", "17800", "AAA", "someone"} {
		if strings.Contains(string(b), bad) {
			t.Errorf("%q came out: %s", bad, b)
		}
	}
}

// Which accounts are looked at: the enabled public ones whose list ended
// without a post, and as many with posts as asked, the last read.
func TestListAccounts(t *testing.T) {
	cfg := importEnv(t)
	ctx := context.Background()
	db, err := openDB(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, q := range []string{
		`INSERT INTO profiles (user_pk, username, author_key, status) SELECT n, 'name_' || n, int4send(n), CASE n WHEN 4 THEN 'private' ELSE 'active' END
			FROM generate_series(1, 8) n`,
		`INSERT INTO profile_schedule (profile_ref, user_pk, next_run_at, enabled) SELECT CASE n WHEN 1 THEN 'u:old_name' ELSE 'id:' || n END, n, now(), n <> 3
			FROM generate_series(1, 8) n`,
		// 1 and 2 empty, 3 off, 4 private, 5 only older posts, 6 to 8 with posts.
		`INSERT INTO crawl_cursors (scope_type, scope_id, ordering, state, truncated_reason, newest_seen_at, updated_at)
			SELECT 'profile_grid', n, 'default', 'complete', CASE n WHEN 2 THEN 'empty' WHEN 5 THEN 'age' ELSE 'end' END,
				CASE WHEN n >= 6 THEN now() END, now() - n * interval '1 minute' FROM generate_series(1, 8) n`,
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	got, err := listAccounts(ctx, db, 2)
	if err != nil {
		t.Fatal(err)
	}
	slices.SortFunc(got, func(a, b listAccount) int { return int(a.pk - b.pk) })
	want := []listAccount{{1, []string{"name_1", "old_name"}, true}, {2, []string{"name_2"}, true}, {6, []string{"name_6"}, false}, {7, []string{"name_7"}, false}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("accounts %+v, want %+v", got, want)
	}
}
