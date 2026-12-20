package gdpr

import (
	"context"
	"encoding/json"
	"regexp"
	"strconv"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	lifecyclev1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/lifecycle/v1"

	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/emit"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/metrics"
)

// LifecycleGroup is the consumer group of lifecycle.erasure.v1 (D-098).
const LifecycleGroup = "igs-erasure"

var replacementRe = regexp.MustCompile(`^ig:account:erased:[A-Za-z0-9_-]{1,100}$`)

// Intake turns lifecycle.erasure.v1 records for Instagram accounts into
// erasure requests, carried out by the Eraser under ig.erasure.mode with the
// record's replacement_id. A record is taken once (its request id names the
// row), so the compacted topic's replays, after a restore too, are no-ops
// unless the row is gone. Subject ids are never logged.
type Intake struct {
	DB *pgxpool.Pool
	// HMACKey keys the subject's pk into its author key (ig.privacy).
	HMACKey []byte
}

// Handle is the consumer's handler. A record it can't use is counted and
// skipped, never retried.
func (in *Intake) Handle(ctx context.Context, rec *kgo.Record) error {
	if rec.Value == nil { // a tombstone
		return nil
	}
	var m lifecyclev1.Erasure
	if err := proto.Unmarshal(rec.Value, &m); err != nil {
		metrics.ErasureIn.WithLabelValues("undecodable").Inc()
		return nil
	}
	if m.GetPlatform() != "ig" || m.GetSubjectType() != lifecyclev1.SubjectType_SUBJECT_TYPE_ACCOUNT {
		metrics.ErasureIn.WithLabelValues("other").Inc()
		return nil
	}
	pk, ok := accountPK(m.GetSubjectId())
	if !ok || m.GetRequestId() == "" || m.GetScope() != lifecyclev1.ErasureScope_ERASURE_SCOPE_PERSONAL_DATA ||
		!replacementRe.MatchString(m.GetReplacementId()) {
		metrics.ErasureIn.WithLabelValues("invalid").Inc()
		return nil
	}
	id := RequestID(m.GetRequestId())
	input, _ := json.Marshal(map[string]string{"source": "lifecycle.erasure.v1", "request_id": m.GetRequestId(),
		"owner_order_ref": m.GetOwnerOrderRef()})
	tag, err := in.DB.Exec(ctx, `INSERT INTO erasure_requests (id, subject_type, author_key, user_pk, input, status, replacement_id)
		VALUES ($1, 'profile', $2, $3, $4, 'pending', $5) ON CONFLICT (id) DO NOTHING`,
		id, emit.AuthorKey(in.HMACKey, pk), pk, input, m.GetReplacementId())
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		metrics.ErasureIn.WithLabelValues("known").Inc()
		return nil
	}
	metrics.ErasureIn.WithLabelValues("added").Inc()
	return nil
}

// RequestID is the erasure_requests id of a lifecycle.erasure.v1 request.
func RequestID(requestID string) uuid.UUID {
	return uuid.NewSHA1(uuid.NameSpaceURL, []byte("lifecycle.erasure.v1/"+requestID))
}

// accountPK reads "ig:account:<pk>".
func accountPK(id string) (int64, bool) {
	s, ok := strings.CutPrefix(id, "ig:account:")
	if !ok {
		return 0, false
	}
	pk, err := strconv.ParseInt(s, 10, 64)
	return pk, err == nil && pk > 0
}
