package discovery

import (
	"context"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	analysisv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/analysis/v1"
	contentv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/content/v1"

	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/task"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/keywords"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/metrics"
)

// Consumer groups of analysis's compacted topics (D-027).
const (
	VariantsGroup = "igs-ig-keyword-variants"
	ScoresGroup   = "igs-ig-candidate-scores"
)

// VariantsIntake stores analysis's keyword variants
// (analysis.keyword_variants.v1) in the keyword list, so they are matched
// and searched as the keyword itself is. A tombstone (a removed keyword)
// disables its variants.
type VariantsIntake struct{ DB *pgxpool.Pool }

// Handle is the consumer's handler; an undecodable record is skipped.
func (in *VariantsIntake) Handle(ctx context.Context, rec *kgo.Record) error {
	if rec.Value == nil {
		metrics.AnalysisIn.WithLabelValues("keyword_variants", "removed").Inc()
		return keywords.SetVariants(ctx, in.DB, string(rec.Key), "", "", nil)
	}
	var m analysisv1.KeywordVariants
	if err := proto.Unmarshal(rec.Value, &m); err != nil || m.GetKeywordId() == "" {
		metrics.AnalysisIn.WithLabelValues("keyword_variants", "undecodable").Inc()
		return nil
	}
	vs := make([]keywords.Variant, 0, len(m.GetVariants()))
	for _, v := range m.GetVariants() {
		vs = append(vs, keywords.Variant{Spelling: v.GetSpelling(), Language: v.GetLanguage(), Ambiguous: v.GetAmbiguous(),
			Kind: strings.ToLower(strings.TrimPrefix(v.GetKind().String(), "VARIANT_KIND_"))})
	}
	if err := keywords.SetVariants(ctx, in.DB, m.GetKeywordId(), m.GetGroup(), m.GetLanguage(), vs); err != nil {
		return err
	}
	metrics.AnalysisIn.WithLabelValues("keyword_variants", "stored").Inc()
	return nil
}

// ScoresIntake keeps analysis's relevance score for Instagram candidates
// (analysis.candidate_score.v1): vets are ordered by it, nothing dropped.
type ScoresIntake struct{ DB *pgxpool.Pool }

// Handle is the consumer's handler; a record it can't use is skipped.
func (in *ScoresIntake) Handle(ctx context.Context, rec *kgo.Record) error {
	if rec.Value == nil {
		return nil // a removed score: the next one replaces it
	}
	var m analysisv1.CandidateScore
	if err := proto.Unmarshal(rec.Value, &m); err != nil {
		metrics.AnalysisIn.WithLabelValues("candidate_score", "undecodable").Inc()
		return nil
	}
	u := refUsername(m.GetAccount())
	if m.GetTargetPlatform() != "ig" || u == "" || m.GetRelevance().Score == nil {
		return nil
	}
	tag, err := in.DB.Exec(ctx, `UPDATE discovery_candidates SET analysis_score = $2 WHERE username = $1`, u, m.GetRelevance().GetScore())
	if err != nil {
		return err
	}
	result := "unknown_candidate"
	if tag.RowsAffected() > 0 {
		result = "stored"
	}
	metrics.AnalysisIn.WithLabelValues("candidate_score", result).Inc()
	return nil
}

// refUsername is an Instagram account reference's username, from its
// handle or profile URL, or "".
func refUsername(a *contentv1.AccountRef) string {
	for _, s := range []string{a.GetHandle(), a.GetUrl()} {
		ref, err := task.NormalizeRef(strings.TrimPrefix(strings.TrimSpace(s), "@"))
		if u, ok := strings.CutPrefix(ref, "u:"); err == nil && ok && usernameRe.MatchString(strings.ToLower(u)) {
			return strings.ToLower(u)
		}
	}
	return ""
}
