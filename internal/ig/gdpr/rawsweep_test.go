package gdpr

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/johannesboyne/gofakes3"
	"github.com/johannesboyne/gofakes3/backend/s3mem"
	"github.com/klauspost/compress/zstd"
	"github.com/minio/minio-go/v7"

	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/emit"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/s3x"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/store"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/testenv"
)

// The sweep takes the people out of every raw file, for all the erasures
// that wait, goes on where it stopped, and hands them back to the eraser,
// which answers only then.
func TestRawSweep(t *testing.T) {
	db := testenv.PostgresIG(t)
	ctx := context.Background()
	if _, err := store.IGLayout.EnsurePartitions(ctx, db, time.Now(), store.PartitionWindow{}); err != nil {
		t.Fatal(err)
	}
	// An object store that can be told to fail a file's write.
	var failPut string
	fake := gofakes3.New(s3mem.New()).Server()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut && failPut != "" && strings.HasSuffix(r.URL.Path, failPut) {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		fake.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	u, _ := url.Parse(srv.URL)
	s3, err := s3x.Open(ctx, u.Host, "k", "s", "us-east-1", false, "raw")
	if err != nil {
		t.Fatal(err)
	}
	enc, _ := zstd.NewWriter(nil)
	dec, _ := zstd.NewReader(nil)
	put := func(key string, b []byte) {
		t.Helper()
		if _, err := s3.PutObject(ctx, "raw", key, bytes.NewReader(b), int64(len(b)), minio.PutObjectOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	get := func(key string) []byte {
		t.Helper()
		o, err := s3.GetObject(ctx, "raw", key, minio.GetObjectOptions{})
		if err != nil {
			t.Fatal(err)
		}
		b, err := io.ReadAll(o)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	user := func(pk int64, name string) string {
		return fmt.Sprintf(`{"query":"q","parser_version":1,"class":"ok","body":{"user":{"pk":"%d","username":"%s"},"text":"by %s"}}`+"\n", pk, name, name)
	}
	files := map[string]string{
		"igs/30d/q/a":            user(70000007, "gone") + user(80000008, "kept") + user(70000007, "gone"),
		"igs/30d/q/b":            user(80000008, "kept"),
		"igs/keep/failures/q/a":  `{"query":"q","class":"walled","text":"<html>gone_before</html>","parser_version":1}` + "\n" + user(80000008, "kept"),
		"igs/keep/sample/q/a":    user(90000009, "also_gone"),
		"igs/keep/sample/q/b":    user(70000007, "gone"),
		"other/keep/not/ours/a1": user(70000007, "gone"),
	}
	for k, v := range files {
		put(k, enc.EncodeAll([]byte(v), nil))
	}
	put("igs/30d/q/broken", []byte("not zstd"))

	key := []byte("k")
	if _, err := db.Exec(ctx, `INSERT INTO profiles (user_pk, username, author_key) VALUES (70000007, 'gone', '\x01')`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, `INSERT INTO profile_snapshots (user_pk, captured_at, username) VALUES (70000007, now(), 'gone_before')`); err != nil {
		t.Fatal(err)
	}
	add := func(pk *int64, authorKey []byte, repl string) uuid.UUID {
		t.Helper()
		id, typ := uuid.New(), "profile"
		if pk == nil {
			typ = "author"
		}
		if _, err := db.Exec(ctx, `INSERT INTO erasure_requests (id, subject_type, author_key, user_pk, input, status, replacement_id)
			VALUES ($1, $2, $3, $4, '{}', 'pending', $5)`, id, typ, authorKey, pk, repl); err != nil {
			t.Fatal(err)
		}
		return id
	}
	pk, none := int64(70000007), int64(60000006)
	gone := add(&pk, emit.AuthorKey(key, pk), "ig:account:erased:aaa")
	also := add(nil, emit.AuthorKey(key, 90000009), "ig:account:erased:bbb") // known by the key alone
	nothing := add(&none, emit.AuthorKey(key, none), "ig:account:erased:ccc")
	status := func(id uuid.UUID) (s string, st map[string]int64) {
		t.Helper()
		if err := db.QueryRow(ctx, `SELECT status, stats FROM erasure_requests WHERE id = $1`, id).Scan(&s, &st); err != nil {
			t.Fatal(err)
		}
		return s, st
	}

	e := &Eraser{DB: db, HMACKey: key, Mode: ModeApply, KeptRaw: true}
	s := &RawSweep{DB: db, S3: s3, Bucket: "raw", Prefixes: []string{"igs/keep/sample/", "igs/keep/failures/", "igs/30d/"}, HMACKey: key, Every: time.Hour}
	if err := s.Tick(ctx); err != nil { // nothing waits: no sweep
		t.Fatal(err)
	}
	if err := e.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if st, _ := status(gone); st != "applied" {
		t.Fatalf("before the sweep: %s", st)
	}
	failPut = "igs/keep/sample/q/b"
	if err := s.Tick(ctx); err == nil {
		t.Fatal("a file that can't be written was passed over")
	}
	if err := e.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if st, _ := status(gone); st != "applied" {
		t.Fatalf("with a sweep that isn't through: %s", st)
	}
	failPut = ""
	late := add(&none, emit.AuthorKey(key, none), "ig:account:erased:ccc") // waits for the next sweep
	if err := e.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if err := s.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	for k, v := range files {
		b, err := dec.DecodeAll(get(k), nil)
		if err != nil {
			t.Fatal(err)
		}
		got := string(b)
		if strings.Count(got, "\n") != strings.Count(v, "\n") {
			t.Errorf("%s: %d lines, want %d: raw_ref would point elsewhere", k, strings.Count(got, "\n"), strings.Count(v, "\n"))
		}
		if strings.Count(got, `"kept"`) != strings.Count(v, `"kept"`) || strings.Count(got, "by ") != strings.Count(v, "by ") {
			t.Errorf("%s: another person or a text changed", k)
		}
		if strings.HasPrefix(k, "other/") || k == "igs/30d/q/b" {
			if got != v {
				t.Errorf("%s changed", k)
			}
			continue
		}
		for _, left := range []string{"70000007", "90000009", `"gone"`, `"also_gone"`, "gone_before"} {
			if strings.Contains(got, left) {
				t.Errorf("%s: %s is left", k, left)
			}
		}
		for line := range strings.Lines(got) {
			if !json.Valid([]byte(line)) {
				t.Errorf("%s: a line isn't JSON", k)
			}
		}
	}
	if string(get("igs/30d/q/broken")) != "not zstd" {
		t.Error("the unreadable file changed")
	}
	if err := e.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	for id, want := range map[uuid.UUID]int64{gone: 5, also: 1, nothing: 0} {
		if st, stats := status(id); st != "done" || (id != gone && stats["raw_answers"] != want) || (id == gone && stats["raw_answers"] < 4) {
			t.Errorf("after the sweep: %s %v, want %d answers", st, stats, want)
		}
	}
	if st, _ := status(late); st != "applied" {
		t.Errorf("one that came during the sweep: %s", st)
	}
	// The next sweep waits its time, then takes the late one.
	if err := s.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	var sweeps, left int
	count := func() {
		t.Helper()
		if err := db.QueryRow(ctx, `SELECT count(*), (SELECT count(*) FROM erasure_requests WHERE progress IS NOT NULL OR user_pk IS NOT NULL)
			FROM raw_sweeps WHERE finished_at IS NOT NULL`).Scan(&sweeps, &left); err != nil {
			t.Fatal(err)
		}
	}
	if count(); sweeps != 1 {
		t.Fatalf("%d sweeps, want 1", sweeps)
	}
	s.Every = 0
	if err := errors.Join(s.Tick(ctx), e.Tick(ctx)); err != nil {
		t.Fatal(err)
	}
	if st, _ := status(late); st != "done" {
		t.Errorf("the late one: %s", st)
	}
	if count(); sweeps != 2 || left != 0 {
		t.Fatalf("%d sweeps, want 2; %d requests still name a person", sweeps, left)
	}
}
