package gdpr

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/abdullah95k/securebrand-contracts/conformance"
	lifecyclev1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/lifecycle/v1"

	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/emit"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/normalize"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/topics"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/metrics"
)

// LifecycleGroup is the consumer group of lifecycle.erasure.v1 (D-098).
const LifecycleGroup = "igs-erasure"

// subjectInvalid is the subject type of a record that fails the contract's
// checks: kept, without its subject, to be answered with a refusal.
const subjectInvalid = "invalid"

// Intake turns lifecycle.erasure.v1 records for Instagram accounts into
// erasure requests, carried out by the Eraser under ig.erasure.mode with the
// record's replacement_id. A record is taken once (its request id names the
// row), so the compacted topic's replays, after a restore too, are no-ops
// unless the row is gone; a refused one sent again is taken again. Subject
// ids are never logged.
type Intake struct {
	DB *pgxpool.Pool
	// HMACKey keys the subject's pk into its author key (ig.privacy).
	HMACKey []byte
}

// Handle is the consumer's handler. A record it can't use is counted, never
// retried; the eraser refuses it (in apply mode) when it has a usable
// request id.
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
	q := request{subject: "profile", requestID: m.GetRequestId(), replacement: m.GetReplacementId()}
	result := "added"
	if pk, ok := accountPK(m.GetSubjectId()); ok && conformance.Erasure(&m, conformance.Options{Production: true}) == nil {
		q.userPK, q.authorKey = &pk, emit.AuthorKey(in.HMACKey, pk)
	} else {
		result = "invalid"
		if _, ok := outcome(q.requestID, lifecyclev1.ErasureResult_ERASURE_RESULT_REFUSED, lifecyclev1.ErasureRefusal_ERASURE_REFUSAL_INVALID); !ok {
			slog.Warn("igs erasure: an invalid record without a usable request id can't be answered")
			metrics.ErasureIn.WithLabelValues(result).Inc()
			return nil
		}
		q.subject, q.replacement = subjectInvalid, ""
	}
	source := map[string]string{"source": topics.LifecycleErasure, "request_id": q.requestID}
	if q.subject != subjectInvalid {
		source["owner_order_ref"] = m.GetOwnerOrderRef()
	}
	input, _ := json.Marshal(source)
	tag, err := in.DB.Exec(ctx, `INSERT INTO erasure_requests AS r (id, subject_type, author_key, user_pk, input, status, replacement_id)
		VALUES ($1, $2, $3, $4, $5, 'pending', NULLIF($6, ''))
		ON CONFLICT (id) DO UPDATE SET subject_type = EXCLUDED.subject_type, author_key = EXCLUDED.author_key, user_pk = EXCLUDED.user_pk,
			input = EXCLUDED.input, status = 'pending', replacement_id = EXCLUDED.replacement_id, stats = NULL, error = NULL, completed_at = NULL,
			retry_at = NULL
		WHERE r.status = 'refused' OR r.subject_type = $7`,
		RequestID(q.requestID), q.subject, q.authorKey, q.userPK, input, q.replacement, subjectInvalid)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		result = "known"
	}
	metrics.ErasureIn.WithLabelValues(result).Inc()
	return nil
}

// outcome is igs's answer to a lifecycle.erasure.v1 record. It never names
// the subject or the replacement; false when the request id does, or is
// empty: such a record gets no answer.
func outcome(requestID string, res lifecyclev1.ErasureResult, why lifecyclev1.ErasureRefusal) (*lifecyclev1.ErasureOutcome, bool) {
	now := time.Now()
	m := &lifecyclev1.ErasureOutcome{EventId: requestID + ":" + emit.Collector + ":" + strconv.FormatInt(now.UnixMicro(), 10), RequestId: requestID,
		Service: emit.Collector, Platform: normalize.Platform, SubjectType: lifecyclev1.SubjectType_SUBJECT_TYPE_ACCOUNT, Result: res, Reason: why,
		FinishedAt: timestamppb.New(now)}
	return m, conformance.ErasureOutcome(m, conformance.Options{Production: true}) == nil
}

// answerTimeout bounds an answer's send; it is tried again later.
const answerTimeout = 10 * time.Second

// answer tells the portal how a lifecycle.erasure.v1 request ended
// (lifecycle.erasure_outcomes.v1), and counts it. The request is closed only
// once it is sent. The admin API's requests get none.
func (e *Eraser) answer(ctx context.Context, r *request, res lifecyclev1.ErasureResult, why lifecyclev1.ErasureRefusal) error {
	if m, ok := outcome(r.requestID, res, why); ok && e.Producer != nil {
		ctx, cancel := context.WithTimeout(ctx, answerTimeout)
		defer cancel()
		b := e.Producer.NewBatch()
		if err := b.AddProto(ctx, topics.LifecycleErasureOutcomes, r.requestID+":"+emit.Collector, m); err != nil {
			return err
		}
		if err := b.Wait(ctx); err != nil {
			return fmt.Errorf("the answer: %w", err)
		}
	} else if r.requestID != "" {
		slog.Warn("igs erasure: no answer sent: the request id names a subject", "request", r.id)
	}
	metrics.ErasureOut.WithLabelValues(strings.ToLower(strings.TrimPrefix(res.String(), "ERASURE_RESULT_"))).Inc()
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
