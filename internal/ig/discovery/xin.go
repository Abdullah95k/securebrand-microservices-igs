package discovery

import (
	"context"
	"log/slog"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	discoveryv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/discovery/v1"

	"github.com/abdullah95k/securebrand-microservices-igs/internal/config"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/metrics"
)

// CandidateGroup is the consumer group of discovery.candidate.v1 for the
// candidates other collectors find for Instagram (D-027).
const CandidateGroup = "igs-ig-discovery-candidates"

// platformOrigins names a source platform as an intake origin.
var platformOrigins = map[string]string{"fb": "facebook", "tt": "tiktok", "yt": "youtube", "x": "x", "tg": "telegram"}

// CandidateIntake takes the Instagram accounts other collectors found
// (discovery.candidate.v1 with target_platform ig) as candidates, vetted
// and scored like the ones the crawl meets. igs's own candidates are
// skipped.
type CandidateIntake struct {
	DB  *pgxpool.Pool
	Cfg config.IGDiscovery
}

// Handle is the consumer's handler. A record it can't use is skipped, never
// retried.
func (c *CandidateIntake) Handle(ctx context.Context, rec *kgo.Record) error {
	var m discoveryv1.Candidate
	if err := proto.Unmarshal(rec.Value, &m); err != nil {
		metrics.DiscoveryCandidatesIn.WithLabelValues("undecodable").Inc()
		return nil
	}
	if m.GetTargetPlatform() != "ig" || m.GetFoundBy() == "igs" || m.GetSourcePlatform() == "ig" {
		return nil
	}
	entry := m.GetAccount().GetHandle()
	if entry == "" {
		entry = m.GetAccount().GetUrl()
	}
	origin := platformOrigins[m.GetSourcePlatform()]
	if origin == "" {
		origin = "elsewhere"
	}
	res, err := Intake(ctx, c.DB, c.Cfg, []string{entry}, origin)
	if err != nil {
		return err
	}
	switch {
	case res.Added > 0:
		metrics.DiscoveryCandidatesIn.WithLabelValues("added").Inc()
	case res.Known > 0:
		metrics.DiscoveryCandidatesIn.WithLabelValues("known").Inc()
	default:
		metrics.DiscoveryCandidatesIn.WithLabelValues("invalid").Inc()
		slog.Debug("discovery: candidate from elsewhere not an Instagram account", "source", m.GetSourcePlatform())
	}
	return nil
}
