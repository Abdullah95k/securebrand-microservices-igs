package discovery

import (
	"context"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	contentv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/content/v1"
	discoveryv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/discovery/v1"

	"github.com/abdullah95k/securebrand-microservices-igs/internal/config"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/testenv"
)

// D-027: the Instagram accounts other collectors find become candidates,
// origin their platform; igs's own candidates, other targets and
// undecodable records are skipped.
func TestCandidateIntake(t *testing.T) {
	db := testenv.PostgresIG(t)
	ctx := context.Background()
	in := &CandidateIntake{DB: db, Cfg: config.IGDiscovery{MinPriority: 2}}
	rec := func(m *discoveryv1.Candidate) *kgo.Record {
		b, err := proto.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		return &kgo.Record{Value: b}
	}
	for _, r := range []*kgo.Record{
		rec(&discoveryv1.Candidate{TargetPlatform: "ig", SourcePlatform: "fb", FoundBy: "fbs", Account: &contentv1.AccountRef{Handle: "shop_x"}}),
		rec(&discoveryv1.Candidate{TargetPlatform: "ig", SourcePlatform: "yt", FoundBy: "yts",
			Account: &contentv1.AccountRef{Url: "https://www.instagram.com/shop_y/"}}),
		rec(&discoveryv1.Candidate{TargetPlatform: "ig", SourcePlatform: "ig", FoundBy: "igs", Account: &contentv1.AccountRef{Handle: "own_z"}}),
		rec(&discoveryv1.Candidate{TargetPlatform: "tt", SourcePlatform: "fb", FoundBy: "fbs", Account: &contentv1.AccountRef{Handle: "tt_w"}}),
		rec(&discoveryv1.Candidate{TargetPlatform: "ig", SourcePlatform: "tt", FoundBy: "tks", Account: &contentv1.AccountRef{Handle: "not a name!"}}),
		{Value: []byte{0xff, 0x01}},
	} {
		if err := in.Handle(ctx, r); err != nil {
			t.Fatal(err)
		}
	}
	got := map[string]string{}
	rows, err := db.Query(ctx, `SELECT username, array_to_string(origins, ',') FROM discovery_candidates`)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var u, o string
		if err := rows.Scan(&u, &o); err != nil {
			t.Fatal(err)
		}
		got[u] = o
	}
	rows.Close()
	if len(got) != 2 || got["shop_x"] != "facebook" || got["shop_y"] != "youtube" {
		t.Fatalf("candidates %v", got)
	}
}
