package gdpr

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/klauspost/compress/zstd"
	"github.com/minio/minio-go/v7"

	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/emit"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/rawclean"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/metrics"
)

// RawSweep takes erased people out of the raw answers igs keeps (D-098),
// rewriting each file that names one in place. A sweep reads every file
// once, for all the erasures that wait for it, at half speed; it goes on
// where it stopped after a restart. Answers kept later are cleaned before
// they are written (rawsink.Options.Clean).
type RawSweep struct {
	DB     *pgxpool.Pool
	S3     *minio.Client
	Bucket string
	// Prefixes hold the raw files; none starts another.
	Prefixes []string
	HMACKey  []byte
	// Every is the least time from one sweep's start to the next one's.
	Every time.Duration
}

// sweep is a row of raw_sweeps.
type sweep struct {
	started   time.Time
	after     string
	requests  map[string]int64
	objects   int64
	rewritten int64
}

// Tick runs the open sweep, or starts one when erasures wait for it, to its
// end. A failure counts as a failed erasure try: they wait for it.
func (s *RawSweep) Tick(ctx context.Context) error {
	err := s.run(ctx)
	if err != nil && ctx.Err() == nil {
		metrics.ErasureOut.WithLabelValues("failed").Inc()
	}
	return err
}

func (s *RawSweep) run(ctx context.Context) error {
	w, err := s.open(ctx)
	if w == nil || err != nil {
		return err
	}
	who, ids, err := s.who(ctx, w)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx) // ends the listing
	defer cancel()
	saved := time.Now()
	for _, prefix := range slices.Sorted(slices.Values(s.Prefixes)) {
		o := minio.ListObjectsOptions{Prefix: prefix, Recursive: true}
		if strings.HasPrefix(w.after, prefix) {
			o.StartAfter = w.after
		} else if w.after > prefix {
			continue // done
		}
		for obj := range s.S3.ListObjects(ctx, s.Bucket, o) {
			if obj.Err != nil {
				return obj.Err
			}
			start := time.Now()
			if err := s.object(ctx, w, obj.Key, who, ids); err != nil {
				return fmt.Errorf("%s: %w", obj.Key, err)
			}
			w.after = obj.Key
			w.objects++
			if time.Since(saved) > 10*time.Second {
				if err := s.save(ctx, w); err != nil {
					return err
				}
				saved = time.Now()
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Since(start)):
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return s.finish(ctx, w)
}

func (s *RawSweep) open(ctx context.Context) (*sweep, error) {
	var w sweep
	scan := func(row pgx.Row) error { return row.Scan(&w.started, &w.after, &w.requests, &w.objects, &w.rewritten) }
	err := scan(s.DB.QueryRow(ctx, `SELECT started_at, after_key, requests, objects, rewritten FROM raw_sweeps WHERE finished_at IS NULL`))
	if errors.Is(err, pgx.ErrNoRows) {
		err = scan(s.DB.QueryRow(ctx, `INSERT INTO raw_sweeps (requests) SELECT jsonb_object_agg(id, 0) FROM erasure_requests
			WHERE status = 'applied' AND progress @> '{"wait_raw": true}'
			HAVING count(*) > 0 AND NOT EXISTS (SELECT 1 FROM raw_sweeps WHERE started_at > now() - $1::interval)
			RETURNING started_at, after_key, requests, objects, rewritten`, s.Every))
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	return &w, err
}

// who returns whom the sweep looks for, and their requests by replacement.
func (s *RawSweep) who(ctx context.Context, w *sweep) (rawclean.Who, map[string][]string, error) {
	keys, ids := map[string]string{}, map[string][]string{}
	who := rawclean.Who{IDs: map[string]string{}, Names: map[string]string{}}
	var reqs []string
	for id := range w.requests {
		reqs = append(reqs, id)
	}
	rows, err := s.DB.Query(ctx, `SELECT id::text, author_key, progress FROM erasure_requests
		WHERE id = ANY($1::text[]::uuid[]) AND progress IS NOT NULL`, reqs)
	if err != nil {
		return who, nil, err
	}
	var id string
	var key []byte
	var p progress
	_, err = pgx.ForEachRow(rows, []any{&id, &key, &p}, func() error {
		repl := p.Replacement
		ids[repl] = append(ids[repl], id)
		if p.PK > 0 {
			who.IDs[strconv.FormatInt(p.PK, 10)] = repl
		} else {
			keys[hex.EncodeToString(key)] = repl
		}
		for _, n := range p.Names {
			who.Names[n] = repl
		}
		p = progress{}
		return nil
	})
	if len(keys) > 0 {
		who.ID = func(pk int64) (string, bool) {
			r, ok := keys[hex.EncodeToString(emit.AuthorKey(s.HMACKey, pk))]
			return r, ok
		}
	}
	return who, ids, err
}

// object cleans one file. One that can't be read is left, and counted.
func (s *RawSweep) object(ctx context.Context, w *sweep, key string, who rawclean.Who, ids map[string][]string) error {
	o, err := s.S3.GetObject(ctx, s.Bucket, key, minio.GetObjectOptions{})
	if err != nil {
		return err
	}
	packed, err := io.ReadAll(o)
	_ = o.Close()
	if minio.ToErrorResponse(err).Code == "NoSuchKey" { // expired since it was listed
		return nil
	} else if err != nil {
		return err
	}
	dec, err := zstd.NewReader(nil)
	if err != nil {
		return err
	}
	defer dec.Close()
	b, err := dec.DecodeAll(packed, nil)
	if err != nil {
		slog.Error("igs raw sweep: a raw file can't be read; left as it is", "object", key, "err", err)
		metrics.RawSweepObjects.WithLabelValues("unreadable").Inc()
		return nil
	}
	var out bytes.Buffer
	changed := false
	for line := range bytes.Lines(b) {
		l, hits := who.Line(bytes.TrimSuffix(line, []byte("\n")))
		out.Write(l)
		out.WriteByte('\n')
		for _, r := range hits {
			changed = true
			for _, id := range ids[r] {
				w.requests[id]++
			}
		}
	}
	if !changed {
		metrics.RawSweepObjects.WithLabelValues("unchanged").Inc()
		return nil
	}
	w.rewritten++
	// Counted first: once rewritten, the file no longer shows it held them.
	if err := s.save(ctx, w); err != nil {
		return err
	}
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedDefault))
	if err != nil {
		return err
	}
	packed = enc.EncodeAll(out.Bytes(), nil)
	_ = enc.Close()
	if _, err := s.S3.PutObject(ctx, s.Bucket, key, bytes.NewReader(packed), int64(len(packed)),
		minio.PutObjectOptions{ContentType: "application/zstd"}); err != nil {
		return err
	}
	metrics.RawSweepObjects.WithLabelValues("rewritten").Inc()
	return nil
}

func (s *RawSweep) save(ctx context.Context, w *sweep) error {
	_, err := s.DB.Exec(ctx, `UPDATE raw_sweeps SET after_key = $2, requests = $3, objects = $4, rewritten = $5 WHERE started_at = $1`,
		w.started, w.after, w.requests, w.objects, w.rewritten)
	return err
}

// finish closes the sweep and hands its requests back to the eraser.
func (s *RawSweep) finish(ctx context.Context, w *sweep) error {
	err := pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `UPDATE raw_sweeps SET finished_at = now(), after_key = $2, requests = $3, objects = $4, rewritten = $5
			WHERE started_at = $1`, w.started, w.after, w.requests, w.objects, w.rewritten); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `UPDATE erasure_requests r SET retry_at = NULL, stats = coalesce(r.stats, '{}') || jsonb_build_object('raw_answers', h.n),
				progress = r.progress || jsonb_build_object('wait_raw', false, 'raw_clean', true,
					'held', h.n > 0 OR coalesce((r.progress->>'held')::boolean, false))
			FROM (SELECT key::uuid AS id, value::bigint AS n FROM jsonb_each_text($1::jsonb)) h
			WHERE r.id = h.id AND r.status = 'applied' AND r.progress IS NOT NULL`, w.requests)
		return err
	})
	if err == nil {
		slog.Info("igs raw sweep done", "requests", len(w.requests), "files", w.objects, "rewritten", w.rewritten, "took", time.Since(w.started).Round(time.Second))
	}
	return err
}
