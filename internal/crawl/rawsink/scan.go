package rawsink

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/minio/minio-go/v7"
)

// Scan reads the kept lines of query under prefix since a time, the newest
// file first, until f returns false. It only reads. An object that expired
// since it was listed is passed over.
func Scan(ctx context.Context, s3 *minio.Client, bucket, prefix, query string, since time.Time, f func(Line) bool) error {
	dec, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1))
	if err != nil {
		return err
	}
	defer dec.Close()
	since = since.UTC()
	for day := time.Now().UTC(); !day.Before(since.Truncate(24 * time.Hour)); day = day.Add(-24 * time.Hour) {
		var keys []string
		for o := range s3.ListObjects(ctx, bucket, minio.ListObjectsOptions{Prefix: prefix + query + "/" + day.Format("2006/01/02/"), Recursive: true}) {
			if o.Err != nil {
				return o.Err
			}
			keys = append(keys, o.Key)
		}
		slices.Sort(keys)
		for _, key := range slices.Backward(keys) {
			more, err := scanObject(ctx, s3, bucket, key, since, dec, f)
			if err != nil {
				return fmt.Errorf("%s: %w", key, err)
			}
			if !more {
				return nil
			}
		}
	}
	return nil
}

func scanObject(ctx context.Context, s3 *minio.Client, bucket, key string, since time.Time, dec *zstd.Decoder, f func(Line) bool) (bool, error) {
	o, err := s3.GetObject(ctx, bucket, key, minio.GetObjectOptions{})
	if err != nil {
		return false, err
	}
	packed, err := io.ReadAll(o)
	_ = o.Close()
	if minio.ToErrorResponse(err).Code == "NoSuchKey" {
		return true, nil
	} else if err != nil {
		return false, err
	}
	b, err := dec.DecodeAll(packed, nil)
	if err != nil {
		return false, err
	}
	for raw := range bytes.Lines(b) {
		var l Line
		if err := json.Unmarshal(raw, &l); err != nil {
			return false, err
		}
		if !l.At.Before(since) && !f(l) {
			return false, nil
		}
	}
	return true, nil
}
