package keywords

import (
	"context"
	"strings"
	"testing"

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
