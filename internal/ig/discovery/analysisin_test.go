package discovery

import (
	"context"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	analysisv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/analysis/v1"
	contentv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/content/v1"

	"github.com/abdullah95k/securebrand-microservices-igs/internal/config"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/testenv"
)

// D-027: analysis's variants become matchable keywords, and a tombstone
// disables them; analysis's score is kept on the candidate it names.
func TestAnalysisIntake(t *testing.T) {
	db := testenv.PostgresIG(t)
	ctx := context.Background()
	b, _ := proto.Marshal(&analysisv1.KeywordVariants{KeywordId: "erbil:en:erbil", Spelling: "erbil", Group: "erbil", Language: "en",
		Variants: []*analysisv1.KeywordVariant{{Spelling: "hawler", Language: "en", Kind: analysisv1.VariantKind_VARIANT_KIND_NICKNAME}}})
	vin := &VariantsIntake{DB: db}
	if err := vin.Handle(ctx, &kgo.Record{Key: []byte("erbil:en:erbil"), Value: b}); err != nil {
		t.Fatal(err)
	}
	var grp, kind string
	if err := db.QueryRow(ctx, `SELECT grp, kind FROM discovery_keywords WHERE term = 'hawler' AND enabled`).Scan(&grp, &kind); err != nil || grp != "erbil" || kind != "nickname" {
		t.Fatalf("variant: %q %q %v", grp, kind, err)
	}
	if err := vin.Handle(ctx, &kgo.Record{Key: []byte("erbil:en:erbil")}); err != nil {
		t.Fatal(err)
	}
	var on bool
	if err := db.QueryRow(ctx, `SELECT enabled FROM discovery_keywords WHERE term = 'hawler'`).Scan(&on); err != nil || on {
		t.Fatalf("after the tombstone: enabled %v (%v)", on, err)
	}
	if _, err := db.Exec(ctx, `INSERT INTO discovery_candidates (username) VALUES ('shop_x')`); err != nil {
		t.Fatal(err)
	}
	sin := &ScoresIntake{DB: db}
	score := 0.8
	for _, m := range []*analysisv1.CandidateScore{
		{TargetPlatform: "ig", Account: &contentv1.AccountRef{Url: "https://www.instagram.com/shop_x/"}, Relevance: &contentv1.Relevance{Score: &score}},
		{TargetPlatform: "tt", Account: &contentv1.AccountRef{Handle: "shop_x"}, Relevance: &contentv1.Relevance{Score: proto.Float64(0.1)}},
		{TargetPlatform: "ig", Account: &contentv1.AccountRef{Handle: "unknown_y"}, Relevance: &contentv1.Relevance{Score: proto.Float64(0.5)}},
	} {
		b, _ := proto.Marshal(m)
		if err := sin.Handle(ctx, &kgo.Record{Value: b}); err != nil {
			t.Fatal(err)
		}
	}
	var got float64
	if err := db.QueryRow(ctx, `SELECT analysis_score FROM discovery_candidates WHERE username = 'shop_x'`).Scan(&got); err != nil || got != 0.8 {
		t.Fatalf("analysis score %v (%v)", got, err)
	}
}

// D-094: a discovered keyword is stored (with its expiry unless pinned) and
// becomes a hashtag page after the owner's terms; its tombstone stops it.
func TestDiscoveredIntakeAndPages(t *testing.T) {
	db := testenv.PostgresIG(t)
	ctx := context.Background()
	if _, err := db.Exec(ctx, `INSERT INTO discovery_keywords (term, normalized, language, grp, source) VALUES ('mosul', 'mosul', 'en', 'mosul', 'list')`); err != nil {
		t.Fatal(err)
	}
	in := &DiscoveredIntake{DB: db}
	b, _ := proto.Marshal(&analysisv1.DiscoveredKeyword{KeywordId: "brand1:en:brandword", Spelling: "brandword", Group: "brand1", Language: "en",
		Score: 0.9, Pinned: true, ExpiresAt: timestamppb.New(time.Now().Add(-time.Hour))})
	if err := in.Handle(ctx, &kgo.Record{Key: []byte("brand1:en:brandword"), Value: b}); err != nil {
		t.Fatal(err)
	}
	var exp *time.Time
	if err := db.QueryRow(ctx, `SELECT expires_at FROM discovery_keywords WHERE keyword_id = 'brand1:en:brandword' AND enabled AND source = 'discovered'`).Scan(&exp); err != nil || exp != nil {
		t.Fatalf("pinned term: expires %v (%v), want stored without expiry", exp, err)
	}
	cfg, err := config.Load("")
	if err != nil {
		t.Fatal(err)
	}
	cfg.IG.Discovery.Pages.Kinds = []string{"hashtag"}
	if err := (&Vetter{DB: db, Cfg: cfg}).listPages(ctx); err != nil {
		t.Fatal(err)
	}
	var owner, found time.Time
	if err := db.QueryRow(ctx, `SELECT (SELECT due_at FROM discovery_pages WHERE key = 'mosul'), (SELECT due_at FROM discovery_pages WHERE key = 'brandword')`).Scan(&owner, &found); err != nil {
		t.Fatal(err)
	}
	if !found.After(owner) {
		t.Fatalf("the discovered term is due %v, not after the owner's %v", found, owner)
	}
	if err := in.Handle(ctx, &kgo.Record{Key: []byte("brand1:en:brandword")}); err != nil {
		t.Fatal(err)
	}
	var on bool
	if err := db.QueryRow(ctx, `SELECT enabled FROM discovery_keywords WHERE keyword_id = 'brand1:en:brandword'`).Scan(&on); err != nil || on {
		t.Fatalf("after the tombstone: %v (%v)", on, err)
	}
}
