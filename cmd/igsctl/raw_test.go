package main

import (
	"context"
	"net/http/httptest"
	"net/url"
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

// The command reads what the crawlers kept: the failures of the query, and
// as many readable responses as asked to compare with.
func TestRawShapes(t *testing.T) {
	ctx := context.Background()
	srv := httptest.NewServer(gofakes3.New(s3mem.New()).Server())
	t.Cleanup(srv.Close)
	u, _ := url.Parse(srv.URL)
	s3, err := minio.New(u.Host, &minio.Options{Creds: credentials.NewStaticV4("k", "s", ""), Region: "us-east-1"})
	if err != nil {
		t.Fatal(err)
	}
	if err := s3.MakeBucket(ctx, "raw", minio.MakeBucketOptions{}); err != nil {
		t.Fatal(err)
	}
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
