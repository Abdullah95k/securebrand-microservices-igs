package e2e

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/minio/minio-go/v7"
	"google.golang.org/protobuf/proto"

	igv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/ig/v1"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/config"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/crawl/rawsink"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/api"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/parse"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/topics"
)

// With ig.capture_raw all, every response the crawl read is kept in the raw
// bucket: the GraphQL answers (profile, grid, reels, highlights, comments)
// and the post pages, so a parser fix can be applied to past data. A share
// of them (ig.raw_sample, here a quarter) is kept for good under the
// sample prefix instead (D-004, REQ-008 fix 17). Every line names its
// query, its parser and that parser's version, and the GraphQL answers
// their doc_id. Every post event's raw_ref names a line that exists and
// holds a post page.
func TestRawResponsesKept(t *testing.T) {
	sp := spec()
	sp.Profiles = 1
	s := Start(t, Options{Spec: sp, RawCapture: true, Config: func(c *config.Config) { c.IG.RawSample = 0.25 }})
	p := s.World.Profiles()[0]
	s.Wait(t, 2*time.Minute, s.Crawl(t, p.Username, full, s.Limits(), nil))
	s.stop("crawler") // the sink flushes on stop
	ctx := context.Background()
	bucket := s.Cfg.S3.RawBucket

	read := func(key string) []rawsink.Line {
		t.Helper()
		obj, err := s.S3.GetObject(ctx, bucket, key, minio.GetObjectOptions{})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = obj.Close() }()
		zr, err := zstd.NewReader(obj)
		if err != nil {
			t.Fatal(err)
		}
		defer zr.Close()
		sc := bufio.NewScanner(zr)
		sc.Buffer(make([]byte, 4<<20), 4<<20)
		var lines []rawsink.Line
		for sc.Scan() {
			var l rawsink.Line
			if err := json.Unmarshal(sc.Bytes(), &l); err != nil {
				t.Fatal(err)
			}
			lines = append(lines, l)
		}
		if err := sc.Err(); err != nil {
			t.Fatalf("%s: %v", key, err)
		}
		return lines
	}
	versions := map[string]int{"profile": parse.ProfileVersion, "grid": parse.GridVersion, "comments": parse.CommentsVersion,
		"reels": parse.ReelsVersion, "highlights": parse.HighlightsVersion, parse.ParserPost: parse.PostVersion}
	seen := map[string]map[string]int{} // prefix -> query -> lines
	objects := map[string][]rawsink.Line{}
	for _, prefix := range []string{s.Cfg.S3.RawPrefix, s.Cfg.S3.RawSamplePrefix} {
		seen[prefix] = map[string]int{}
		for obj := range s.S3.ListObjects(ctx, bucket, minio.ListObjectsOptions{Prefix: prefix, Recursive: true}) {
			if obj.Err != nil {
				t.Fatal(obj.Err)
			}
			lines := read(obj.Key)
			objects[obj.Key] = lines
			for _, l := range lines {
				seen[prefix][l.Query]++
				want, known := versions[l.Parser]
				if !known || l.ParserVersion != want || l.ParserVersion == 0 {
					t.Errorf("%s: a %s line names parser %q version %d", obj.Key, l.Query, l.Parser, l.ParserVersion)
				}
				if l.Query != "post_page" && l.DocID == "" {
					t.Errorf("%s: a %s line has no doc_id", obj.Key, l.Query)
				}
			}
		}
	}
	for _, q := range []string{"profile", "comments", "post_page", "reels"} {
		if seen[s.Cfg.S3.RawPrefix][q]+seen[s.Cfg.S3.RawSamplePrefix][q] == 0 {
			t.Errorf("no raw %s responses kept: %v", q, seen)
		}
	}
	var sampled, kept int
	for _, n := range seen[s.Cfg.S3.RawSamplePrefix] {
		sampled += n
	}
	for _, n := range seen[s.Cfg.S3.RawPrefix] {
		kept += n
	}
	if sampled == 0 || kept == 0 || sampled > kept {
		t.Errorf("%d lines in the sample, %d under the prefix: want about a quarter sampled", sampled, kept)
	}

	// Every post event's raw_ref resolves to its post page.
	var refs int
	for _, r := range s.ReadTopic(t, topics.Post, 3*time.Second) {
		var post igv1.Post
		if err := proto.Unmarshal(r.Value, &post); err != nil {
			t.Fatal(err)
		}
		ref := post.GetObs().GetRawRef()
		if ref == "" {
			continue
		}
		refs++
		rest, ok := strings.CutPrefix(ref, "s3://"+bucket+"/")
		key, n, ok2 := strings.Cut(rest, "#")
		i, _ := strconv.Atoi(n)
		lines, found := objects[key]
		if !ok || !ok2 || !found || i < 1 || i > len(lines) {
			t.Errorf("post %d: raw_ref %s names no stored line", post.GetMediaPk(), ref)
			continue
		}
		if l := lines[i-1]; l.Query != "post_page" || l.Text == "" {
			t.Errorf("post %d: raw_ref %s holds a %s line", post.GetMediaPk(), ref, l.Query)
		}
	}
	if refs == 0 {
		t.Error("no post event carried a raw_ref")
	}
}

// D-098: an erasure also takes the person out of the raw answers igs keeps,
// before it is done, and out of the ones kept later. Posts, texts, other
// people and the line numbers stay.
func TestErasureCleansRawAnswers(t *testing.T) {
	sp := spec()
	sp.Profiles = 2
	s := Start(t, Options{Spec: sp, RawCapture: true, Config: func(c *config.Config) { c.IG.RawSample = 0.25 }})
	ctx := context.Background()
	admin := s.Key(t, "admin")
	p, other := s.World.Profiles()[0], s.World.Profiles()[1]
	crawl := func(names ...string) {
		t.Helper()
		for _, n := range names {
			s.Wait(t, 2*time.Minute, s.Crawl(t, n, full, s.Limits(), nil))
		}
	}
	crawl(p.Username, other.Username)

	// A commenter on the other profile's posts, then a whole profile.
	var authorPK int64
	var author string
	if err := s.DB.QueryRow(ctx, `SELECT a.author_pk, a.username FROM comment_authors a JOIN comments c USING (author_key)
		WHERE c.owner_pk = $1 AND a.author_pk NOT IN ($1, $2) GROUP BY 1, 2 ORDER BY count(*) DESC LIMIT 1`, other.PK, p.PK).Scan(&authorPK, &author); err != nil {
		t.Fatal(err)
	}
	read := func() map[string][]string {
		t.Helper()
		out := map[string][]string{}
		for o := range s.S3.ListObjects(ctx, s.Cfg.S3.RawBucket, minio.ListObjectsOptions{Recursive: true}) {
			if o.Err != nil {
				t.Fatal(o.Err)
			}
			obj, err := s.S3.GetObject(ctx, s.Cfg.S3.RawBucket, o.Key, minio.GetObjectOptions{})
			if err != nil {
				t.Fatal(err)
			}
			zr, err := zstd.NewReader(obj)
			if err != nil {
				t.Fatal(err)
			}
			b, err := io.ReadAll(zr)
			if err != nil {
				t.Fatal(err)
			}
			zr.Close()
			_ = obj.Close()
			out[o.Key] = strings.Split(strings.TrimSuffix(string(b), "\n"), "\n")
		}
		return out
	}
	named := func(files map[string][]string, pk int64, username string) (n int) {
		word := regexp.MustCompile(`(^|[^A-Za-z0-9._])(` + regexp.QuoteMeta(username) + `|` + strconv.FormatInt(pk, 10) + `)([^A-Za-z0-9._]|$)`)
		for _, lines := range files {
			for _, l := range lines {
				if word.MatchString(l) {
					n++
				}
			}
		}
		return n
	}
	s.RestartCrawler(t) // the sink flushes on stop
	s.StartEraser()
	before := read()
	if named(before, p.PK, p.Username) == 0 || named(before, authorPK, author) == 0 || named(before, other.PK, other.Username) == 0 {
		t.Fatal("the raw answers don't name them to begin with")
	}
	for typ, name := range map[string]string{"author": author, "profile": p.Username} {
		var e api.Erasure
		if code := s.Do(t, admin, "POST", "/v1/erasure-requests", map[string]any{"subject_type": typ, "username": name}, &e); code != http.StatusAccepted {
			t.Fatalf("%s erasure: %d", typ, code)
		}
		waitErasure(t, s, admin, e.ID.String())
	}
	after := read()
	if n, m := named(after, p.PK, p.Username), named(after, authorPK, author); n+m != 0 {
		t.Fatalf("%d raw answers still name the profile, %d the commenter", n, m)
	}
	if n, want := named(after, other.PK, other.Username), named(before, other.PK, other.Username); n != want {
		t.Fatalf("%d raw answers name the other profile, want %d", n, want)
	}
	text := regexp.MustCompile(`"text\\*": ?\\*"`)
	for key, lines := range before {
		if len(after[key]) != len(lines) {
			t.Fatalf("%s: %d lines, want %d", key, len(after[key]), len(lines))
		}
		for i := range lines {
			if a, b := len(text.FindAllString(after[key][i], -1)), len(text.FindAllString(lines[i], -1)); a != b {
				t.Fatalf("%s#%d: %d texts, want %d", key, i+1, a, b)
			}
		}
	}

	// Read again: what is kept from now on doesn't name them either.
	crawl(other.Username)
	s.stop("crawler")
	again := read()
	if len(again) <= len(after) {
		t.Fatal("no new raw answers")
	}
	if n := named(again, authorPK, author); n != 0 {
		t.Fatalf("%d new raw answers name the erased commenter", n)
	}
}
