package keywords

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"io"
	"log/slog"
	"os"
	"strings"
	"time"

	contracts "github.com/abdullah95k/securebrand-contracts"
)

// Sources of a keyword (discovery_keywords.source).
const (
	SourceList     = "list"     // the owner's keyword file
	SourceAnalysis = "analysis" // a variant analysis produced
)

// ImportList adds the owner's keyword list (D-027): one
// "term<TAB>language[<TAB>group]" per line, read with
// contracts.ParseKeywordLine so every service derives the same groups and
// KeywordIDs; language en, ar, ckb or kmr. A term already listed in its
// language is left as it is. It returns how many were added and how many
// lines were skipped (blank lines and comments aside).
func ImportList(ctx context.Context, db DB, r io.Reader) (added, skipped int, err error) {
	sc := bufio.NewScanner(r)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		term, lang, group, ok := contracts.ParseKeywordLine(line)
		if !ok {
			skipped++
			continue
		}
		n, err := checkTerm(term, lang)
		if err != nil {
			skipped++
			continue
		}
		tag, err := db.Exec(ctx, `INSERT INTO discovery_keywords (term, normalized, language, grp, enabled, source)
			VALUES ($1, $2, $3, $4, true, $5) ON CONFLICT (normalized, language) DO NOTHING`, term, n, lang, group, SourceList)
		if err != nil {
			return added, skipped, err
		}
		added += int(tag.RowsAffected())
	}
	return added, skipped, sc.Err()
}

// Variant is one of analysis's variants of a keyword.
type Variant struct {
	Spelling, Language, Kind string
	// Ambiguous matches only together with other evidence (and is never
	// searched as a hashtag page).
	Ambiguous bool
}

// SetVariants stores analysis's variants of the keyword keywordID (its
// contracts.KeywordID), in the keyword's group: each is matched and searched
// as the keyword itself is (D-027). A variant in a language igs doesn't list
// takes the keyword's language; a hashtag variant is stored without its #.
// Variants analysis no longer sends are disabled; none replaces a keyword
// listed another way. An empty set (a removed keyword) disables them all.
func SetVariants(ctx context.Context, db DB, keywordID, group, language string, vs []Variant) error {
	keep := []string{} // never nil: NULL would match nothing
	for _, v := range vs {
		lang := strings.ToLower(v.Language)
		if !Languages[lang] {
			lang = strings.ToLower(language)
		}
		term := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(v.Spelling), "#"))
		n, err := checkTerm(term, lang)
		if err != nil {
			continue
		}
		if _, err := db.Exec(ctx, `INSERT INTO discovery_keywords (term, normalized, language, grp, enabled, source, variant_of, kind, ambiguous)
			VALUES ($1, $2, $3, $4, true, $5, $6, $7, $8)
			ON CONFLICT (normalized, language) DO UPDATE SET enabled = true, grp = EXCLUDED.grp, variant_of = EXCLUDED.variant_of,
				kind = EXCLUDED.kind, ambiguous = EXCLUDED.ambiguous, updated_at = now()
			WHERE discovery_keywords.source = $5`, term, n, lang, group, SourceAnalysis, keywordID, strings.ToLower(v.Kind), v.Ambiguous); err != nil {
			return err
		}
		keep = append(keep, n+"|"+lang)
	}
	_, err := db.Exec(ctx, `UPDATE discovery_keywords SET enabled = false, updated_at = now()
		WHERE source = $1 AND variant_of = $2 AND enabled AND NOT (normalized || '|' || language = ANY($3::text[]))`,
		SourceAnalysis, keywordID, keep)
	return err
}

// WatchFile loads the owner's keyword list from path into the keyword list
// at start and each time its content changes, checking every `every`.
// A missing or unreadable file is logged and retried; terms are never
// logged.
func WatchFile(ctx context.Context, db DB, path string, every time.Duration) error {
	var last [32]byte
	load := func() {
		b, err := os.ReadFile(path) //nolint:gosec // the operator's configured keyword file
		if err != nil {
			slog.Warn("keywords: keyword file unreadable", "err", err)
			return
		}
		sum := sha256.Sum256(b)
		if sum == last {
			return
		}
		added, skipped, err := ImportList(ctx, db, bytes.NewReader(b))
		if err != nil {
			if ctx.Err() == nil {
				slog.Warn("keywords: keyword file not loaded", "err", err)
			}
			return
		}
		last = sum
		slog.Info("keywords: keyword file loaded", "added", added, "skipped", skipped)
	}
	load()
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
			load()
		}
	}
}
