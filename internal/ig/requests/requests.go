// Package requests applies the platform's account requests
// (registry.account_request.v1, securebrand.registry.v1; REQ-019 item 4.3)
// to igs's schedule: add, update the tier, pause, resume, or collect once
// now. Only Instagram's requests are igs's; the others are skipped. The
// consumer runs only with ig.account_requests.enabled.
package requests

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strconv"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	contentv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/content/v1"
	registryv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/registry/v1"

	igstaskv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/igs/task/v1"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/config"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/dispatch"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/task"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/metrics"
)

// Group is the consumer group of registry.account_request.v1.
const Group = "igs-ig-account-requests"

// Handler applies one request. DB is a pool on schema ig.
type Handler struct {
	DB       *pgxpool.Pool
	Dispatch *dispatch.Dispatcher
	Cfg      *config.Config
}

// errInvalid marks a request igs can't read.
var errInvalid = errors.New("invalid request")

// What became of a request (metrics.AccountRequests).
const (
	Applied      = "applied"
	Unchanged    = "unchanged"
	NotScheduled = "not_scheduled"
	HotFull      = "hot_full"
	UnknownID    = "unknown_id"
	Invalid      = "invalid"
)

// Handle implements kafka.Handler: a request igs can't apply is counted and
// dropped, a store failure is retried.
//
// Which accounts are requested is confidential (D-088: the accounts clients
// watch), so no log line here may tell: not the handle, nor the ID, nor a
// hash of either, which anyone with a list of usernames could match.
func (h *Handler) Handle(ctx context.Context, rec *kgo.Record) error {
	var r registryv1.AccountRequest
	if err := proto.Unmarshal(rec.Value, &r); err != nil {
		slog.Error("igs account requests: undecodable request", "err", err)
		return nil
	}
	if r.Platform != "ig" {
		return nil
	}
	action := strings.ToLower(strings.TrimPrefix(r.Action.String(), "ACTION_"))
	outcome, err := h.Apply(ctx, &r)
	if errors.Is(err, errInvalid) {
		slog.Warn("igs account requests: invalid request", "request", requestID(&r), "action", action, "err", err)
		err = nil
	}
	if err != nil {
		return err
	}
	switch outcome {
	case HotFull:
		slog.Warn("igs account requests: no room on the hot tier (ig.schedule.tiers.hot_max)", "request", requestID(&r), "action", action)
	case UnknownID:
		slog.Warn("igs account requests: an account ID igs never read, without a username", "request", requestID(&r), "action", action)
	}
	metrics.AccountRequests.WithLabelValues(action, outcome).Inc()
	return nil
}

// requestID is the request's ID for a log line, when it is a UUID: any other
// kind might be made from the account.
func requestID(r *registryv1.AccountRequest) string {
	if id, err := uuid.Parse(r.RequestId); err == nil {
		return id.String()
	}
	return "not a UUID"
}

// Apply carries out one Instagram request and returns what became of it.
func (h *Handler) Apply(ctx context.Context, r *registryv1.AccountRequest) (string, error) {
	ref, err := Ref(r.Account)
	if err != nil {
		return Invalid, errInvalid // err quotes the account
	}
	refs, err := h.scheduled(ctx, r.Account, ref)
	if err != nil {
		return "", err
	}
	tier := Tier(r.Tier)
	switch r.Action {
	case registryv1.Action_ACTION_ADD:
		client, err := dispatch.SystemClient(ctx, h.DB, h.client())
		if err != nil {
			return "", err
		}
		ref, ok := h.collectable(ctx, r.Account, ref, refs)
		if !ok {
			return UnknownID, nil
		}
		var opts dispatch.CrawlOptions
		if d := int(r.BackfillDays); d > 0 {
			opts.MaxAgeDays = &d
		}
		reg := dispatch.Registration{ClientID: client, Ref: ref, Tier: tier, Enabled: true,
			Options: opts, Params: map[string]any{"request_id": r.RequestId, "requested_by": r.RequestedBy, "reason": r.Reason}}
		outcome := Applied
		res, err := h.Dispatch.Register(ctx, h.Cfg, reg)
		if errors.Is(err, dispatch.ErrHotFull) {
			// Collected all the same: where it was, or by its posting rate.
			outcome, reg.Tier, reg.KeepSchedule = HotFull, dispatch.TierAuto, true
			if res, err = h.Dispatch.Register(ctx, h.Cfg, reg); err == nil && !res.Created {
				_, err = dispatch.SetEnabled(ctx, h.DB, []string{ref}, true)
			}
		}
		if err != nil {
			return "", err
		}
		slog.Info("igs account requests: added", "request", requestID(r), "created", res.Created)
		return outcome, nil
	case registryv1.Action_ACTION_UPDATE:
		if len(refs) == 0 {
			return NotScheduled, nil
		}
		pl, err := dispatch.Place(h.Cfg, tier, 0)
		if err != nil {
			return Invalid, errInvalid
		}
		if pl.Tier == dispatch.TierHot {
			refs = refs[:1] // once is enough for an account scheduled twice
		}
		n, err := dispatch.SetPlacement(ctx, h.DB, h.Cfg, refs, pl)
		switch {
		case errors.Is(err, dispatch.ErrHotFull):
			return HotFull, nil
		case err != nil:
			return "", err
		case n == 0:
			return Unchanged, nil
		}
		return Applied, nil
	case registryv1.Action_ACTION_PAUSE, registryv1.Action_ACTION_RESUME:
		if len(refs) == 0 {
			return NotScheduled, nil
		}
		_, err := dispatch.SetEnabled(ctx, h.DB, refs, r.Action == registryv1.Action_ACTION_RESUME)
		return Applied, err
	case registryv1.Action_ACTION_COLLECT_NOW:
		client, err := dispatch.SystemClient(ctx, h.DB, h.client())
		if err != nil {
			return "", err
		}
		lim, err := dispatch.Limits(h.Cfg, dispatch.CrawlOptions{})
		if err != nil {
			return "", err
		}
		ref, ok := h.collectable(ctx, r.Account, ref, refs)
		if !ok {
			return UnknownID, nil
		}
		// The request ID makes a redelivered request the same job.
		_, _, err = h.Dispatch.Create(ctx, dispatch.Request{ClientID: &client, Kind: dispatch.KindOnDemand,
			Lane: igstaskv1.Lane_LANE_P0, Mode: "auto", ProfileRef: ref, Limits: lim, IdempotencyKey: "account-request:" + r.RequestId,
			Params: map[string]any{"request_id": r.RequestId, "requested_by": r.RequestedBy}, MaxRunningInLane: h.Cfg.API.MaxRunningP0Jobs})
		// Too many jobs running is retried: a slot opens as jobs finish.
		return Applied, err
	}
	return Invalid, errInvalid
}

// collectable is the reference to collect a requested account by: its entry
// on the schedule, else the requested one, else its username. An ID igs
// never read can't be collected by (dispatch.ErrUnknownProfile): retried, it
// would hold every request behind it.
func (h *Handler) collectable(ctx context.Context, a *contentv1.AccountRef, ref string, refs []string) (string, bool) {
	name, _ := byName(a)
	for _, r := range append(slices.Clone(refs), ref, name) {
		if strings.HasPrefix(r, "id:") {
			if _, ok := h.Dispatch.Resolve(ctx, r); !ok {
				continue
			}
		}
		if r != "" {
			return r, true
		}
	}
	return "", false
}

// scheduled returns the schedule's entries for a requested account, the one
// in use (enabled, then hot) first. The schedule names an account by its
// username when discovery or a client put it there, whatever the request
// names it by: they match on the user pk too, or on the username while the
// entry has no pk yet.
func (h *Handler) scheduled(ctx context.Context, a *contentv1.AccountRef, ref string) ([]string, error) {
	var pk *int64
	if id, ok := strings.CutPrefix(ref, "id:"); ok {
		if n, err := strconv.ParseInt(id, 10, 64); err == nil {
			pk = &n
		}
	} else if k, ok := h.Dispatch.Resolve(ctx, ref); ok {
		n := k.UserPK()
		pk = &n
	}
	name, _ := byName(a)
	rows, err := h.DB.Query(ctx, `SELECT profile_ref FROM profile_schedule
		WHERE profile_ref = $1 OR user_pk = $2 OR (profile_ref = $3 AND user_pk IS NULL)
		ORDER BY enabled DESC, tier = 'hot' DESC, profile_ref = $1 DESC, profile_ref`, ref, pk, name)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

func (h *Handler) client() string {
	if c := h.Cfg.IG.AccountRequests.Client; c != "" {
		return c
	}
	return "registry"
}

// Ref is igs's profile reference for a requested account: its ID
// (ig:account:<pk>, or the native ID), else its handle, else its URL.
func Ref(a *contentv1.AccountRef) (string, error) {
	if a == nil {
		return "", errors.New("no account")
	}
	if pk, ok := strings.CutPrefix(a.Id, "ig:account:"); ok {
		return task.NormalizeRef("id:" + pk)
	}
	if a.NativeId != "" {
		return task.NormalizeRef("id:" + a.NativeId)
	}
	return byName(a)
}

// byName is the profile reference of an account's handle, else its URL.
func byName(a *contentv1.AccountRef) (string, error) {
	for _, s := range []string{a.Handle, a.Url} {
		if s = strings.TrimPrefix(strings.TrimSpace(s), "@"); s != "" {
			return task.NormalizeRef(s)
		}
	}
	return "", errors.New("the account has no ID, handle or URL")
}

// Tier is igs's schedule tier for a requested one. Dormant accounts go to
// the long tail, igs's slowest tier; unspecified lets the posting rate
// decide (auto).
func Tier(t registryv1.Tier) string {
	switch t {
	case registryv1.Tier_TIER_HOT:
		return "hot"
	case registryv1.Tier_TIER_WARM:
		return "warm"
	case registryv1.Tier_TIER_LONG_TAIL, registryv1.Tier_TIER_DORMANT:
		return "long_tail"
	}
	return "auto"
}
