package keywords

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/abdullah95k/securebrand-microservices-igs/internal/testenv"
)

func enabledTerms(t *testing.T, db DB) map[string]string {
	t.Helper()
	rows, err := db.Query(context.Background(), `SELECT term || '/' || language, source FROM discovery_keywords WHERE enabled`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	m := map[string]string{}
	for rows.Next() {
		var k, s string
		if err := rows.Scan(&k, &s); err != nil {
			t.Fatal(err)
		}
		m[k] = s
	}
	return m
}

// D-027: the owner's list is loaded line by line; analysis's variants are
// stored in the keyword's group and matched like it; dropped variants and a
// removed keyword's variants are disabled; a variant never replaces a term
// listed another way.
func TestKeywordListAndVariants(t *testing.T) {
	db := testenv.PostgresIG(t)
	ctx := context.Background()
	added, skipped, err := ImportList(ctx, db, strings.NewReader("# the owner's list\nbaghdad\ten\nبغداد\tar\nbasra\txx\n\nmosul\ten\n"))
	if err != nil || added != 3 || skipped != 1 {
		t.Fatalf("list: added %d, skipped %d, %v", added, skipped, err)
	}
	if again, _, _ := ImportList(ctx, db, strings.NewReader("baghdad\ten\n")); again != 0 {
		t.Fatal("a listed term was added again")
	}
	id := "baghdad:en:baghdad"
	err = SetVariants(ctx, db, id, "baghdad", "en", []Variant{
		{Spelling: "baghdadi", Language: "en", Kind: "dialect"},
		{Spelling: "#bghdad", Language: "ar-latn", Kind: "hashtag"}, // unknown language: the keyword's
		{Spelling: "mosul", Language: "en", Kind: "nickname"},       // listed already: left as it is
	})
	if err != nil {
		t.Fatal(err)
	}
	got := enabledTerms(t, db)
	if got["baghdadi/en"] != SourceAnalysis || got["bghdad/en"] != SourceAnalysis || got["mosul/en"] != SourceList {
		t.Fatalf("after variants: %v", got)
	}
	m, ok, err := Load(ctx, db)
	if err != nil || !ok || !m.Groups("greetings from baghdadi friends")["baghdad"] {
		t.Fatalf("a variant isn't matched in its keyword's group (%v, %v)", ok, err)
	}
	var grp string
	if err := db.QueryRow(ctx, `SELECT grp FROM discovery_keywords WHERE term = 'بغداد'`).Scan(&grp); err != nil || !strings.HasPrefix(grp, "k-") {
		t.Fatalf("an Arabic term without a group: %q (%v), want contracts.KeywordGroup's k-... group", grp, err)
	}
	// An ambiguous variant names its group only with other evidence.
	if err := SetVariants(ctx, db, "mosul:en:mosul", "mosul", "en", []Variant{{Spelling: "maw", Language: "en", Kind: "nickname", Ambiguous: true}}); err != nil {
		t.Fatal(err)
	}
	m, _, _ = Load(ctx, db)
	if g := m.Groups("just maw here"); g["mosul"] {
		t.Fatalf("an ambiguous variant alone matched: %v", g)
	}
	if g := m.Groups("maw from baghdad"); !g["mosul"] || !g["baghdad"] {
		t.Fatalf("an ambiguous variant with other evidence: %v", g)
	}
	// analysis drops one variant, then removes the keyword.
	if err := SetVariants(ctx, db, id, "baghdad", "en", []Variant{{Spelling: "baghdadi", Language: "en", Kind: "dialect"}}); err != nil {
		t.Fatal(err)
	}
	if got := enabledTerms(t, db); got["bghdad/en"] != "" || got["baghdadi/en"] == "" {
		t.Fatalf("after a dropped variant: %v", got)
	}
	if err := SetVariants(ctx, db, id, "", "", nil); err != nil {
		t.Fatal(err)
	}
	if got := enabledTerms(t, db); got["baghdadi/en"] != "" || got["baghdad/en"] == "" || got["mosul/en"] == "" {
		t.Fatalf("after the keyword's removal: %v", got)
	}
}

// D-094: a discovered term is matched like a variant, at lower trust (it
// never replaces a listed term), reports its KeywordID, and stops when it
// expires or is tombstoned; a listed term's KeywordID is derived.
func TestDiscoveredKeywords(t *testing.T) {
	db := testenv.PostgresIG(t)
	ctx := context.Background()
	if _, _, err := ImportList(ctx, db, strings.NewReader("mosul\ten\tmosul\n")); err != nil {
		t.Fatal(err)
	}
	future, past := time.Now().Add(time.Hour), time.Now().Add(-time.Hour)
	for _, d := range []Discovered{
		{KeywordID: "brand1:en:brandword", Spelling: "brandword", Language: "en", Group: "brand1", Score: 0.9, ExpiresAt: &future},
		{KeywordID: "brand1:en:oldword", Spelling: "oldword", Language: "en", Group: "brand1", Score: 0.5, ExpiresAt: &past},
		{KeywordID: "brand2:en:mosul", Spelling: "mosul", Language: "en", Group: "brand2", Score: 0.7}, // listed: kept as listed
	} {
		if err := SetDiscovered(ctx, db, d); err != nil {
			t.Fatal(err)
		}
	}
	m, _, err := Load(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	ids := m.KeywordIDs("brandword and oldword in mosul")
	if !slices.Contains(ids, "brand1:en:brandword") || slices.Contains(ids, "brand1:en:oldword") || !slices.Contains(ids, "mosul:en:mosul") {
		t.Fatalf("keyword ids %v", ids)
	}
	if err := DropDiscovered(ctx, db, "brand1:en:brandword"); err != nil {
		t.Fatal(err)
	}
	m, _, _ = Load(ctx, db)
	if ids := m.KeywordIDs("brandword"); len(ids) != 0 {
		t.Fatalf("after the tombstone: %v", ids)
	}
}
