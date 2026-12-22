// Package suppress holds the set of erased subjects that crawlers consult
// before publishing: authors by their pseudonymous key, and accounts
// (fbs's pages, igs's profiles) by their id. It is neutral; the erasure
// workflows that fill the suppression table are per platform.
package suppress

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Suppression is the in-memory set of erased authors and accounts.
type Suppression struct {
	pool    *pgxpool.Pool
	mu      sync.RWMutex
	authors map[string]Erased
	pages   map[int64]bool
}

// Erased is what replaces an erased person (igs's D-098): their replacement
// id, the same in every service, and its numeric stand-in. Both are empty
// for an entry from before replacement ids (its content is redacted).
type Erased struct {
	Replacement string
	Stand       int64
}

// StandPK is the numeric stand-in for a replacement id in tables that key
// accounts by a numeric pk: negative, so it never meets a real one, and
// fixed, so a replay gives the same rows.
func StandPK(replacement string) int64 {
	sum := sha256.Sum256([]byte(replacement))
	return -int64(binary.BigEndian.Uint64(sum[:8])&(1<<62-1)) - 1
}

// NewSuppression reads the suppression table of pool's schema.
func NewSuppression(pool *pgxpool.Pool) *Suppression {
	return &Suppression{pool: pool, authors: map[string]Erased{}, pages: map[int64]bool{}}
}

// AuthorSuppressed reports whether the author's data must be redacted.
func (s *Suppression) AuthorSuppressed(key []byte) bool {
	if s == nil || len(key) == 0 {
		return false
	}
	_, ok := s.Replacement(key)
	return ok
}

// Replacement returns an erased author's replacement, if they are erased.
func (s *Suppression) Replacement(key []byte) (Erased, bool) {
	if s == nil || len(key) == 0 {
		return Erased{}, false
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	e, ok := s.authors[hex.EncodeToString(key)]
	return e, ok
}

// Any reports whether anyone is erased.
func (s *Suppression) Any() bool {
	if s == nil {
		return false
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.authors) > 0
}

// PageSuppressed reports whether an account (a page or a profile) must not
// be crawled.
func (s *Suppression) PageSuppressed(id int64) bool {
	if s == nil || id == 0 {
		return false
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.pages[id]
}

// Load refreshes the set from Postgres.
func (s *Suppression) Load(ctx context.Context) error {
	if s.pool == nil {
		return nil
	}
	rows, err := s.pool.Query(ctx, "SELECT subject_type, subject_key, coalesce(replacement_id, ''), coalesce(stand_pk, 0) FROM suppression")
	if err != nil {
		return err
	}
	defer rows.Close()
	authors, pages := map[string]Erased{}, map[int64]bool{}
	for rows.Next() {
		var typ, k string
		var e Erased
		if err := rows.Scan(&typ, &k, &e.Replacement, &e.Stand); err != nil {
			return err
		}
		switch typ {
		case "author":
			authors[k] = e
		case "page", "profile":
			// fbs's pages and igs's profiles: accounts, keyed by their id.
			if id, err := strconv.ParseInt(k, 10, 64); err == nil {
				pages[id] = true
			}
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	s.authors, s.pages = authors, pages
	s.mu.Unlock()
	return nil
}

// Add marks a subject suppressed locally (used right after an erasure).
func (s *Suppression) Add(authorKey []byte, pageID int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(authorKey) > 0 {
		if _, ok := s.authors[hex.EncodeToString(authorKey)]; !ok {
			s.authors[hex.EncodeToString(authorKey)] = Erased{}
		}
	}
	if pageID != 0 {
		s.pages[pageID] = true
	}
}

// AddErased marks a person erased locally with their replacement (used
// right after an erasure).
func (s *Suppression) AddErased(authorKey []byte, e Erased) {
	if len(authorKey) == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.authors[hex.EncodeToString(authorKey)] = e
}

// Run refreshes every interval until ctx is done.
func (s *Suppression) Run(ctx context.Context, every time.Duration) error {
	if err := s.Load(ctx); err != nil {
		slog.Warn("suppression load failed", "err", err)
	}
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
			if err := s.Load(ctx); err != nil && ctx.Err() == nil {
				slog.Warn("suppression load failed", "err", err)
			}
		}
	}
}
