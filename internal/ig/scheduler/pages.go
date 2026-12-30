package scheduler

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/common/v1"
	igv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/ig/v1"
	igstaskv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/igs/task/v1"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/config"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/discovery"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/dispatch"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/owed"
	plog "github.com/abdullah95k/securebrand-microservices-igs/internal/platform/log"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/metrics"
)

// PagesEvery is how often Pages hands out owed pages.
const PagesEvery = time.Minute

// pageLost is after how long a page is handed out again though the job it
// went out with still counts as running.
const pageLost = 24 * time.Hour

// Pages hands out the pages that list first owes (package owed): the open
// rows of post_pages whose time has come, the hot accounts' first, then the
// newest posts', as post tasks of the slowest lane, at most
// ig.list_first.pages_per_hour. Handing a page out settles nothing: it is
// handed out again an hour later, then after 2, 4 and so on up to 24 hours,
// until it was read. So a queue that is lost, a job that ends early or a
// restart only cost time.
type Pages struct {
	DB       *pgxpool.Pool
	Dispatch *dispatch.Dispatcher
	Cfg      *config.Config
	// Rests are the exits' rests, nil when they aren't shared.
	Rests discovery.RestLoader

	held string
}

// Tick hands out what a minute allows and sets the gauges.
func (p *Pages) Tick(ctx context.Context) error {
	reason := p.hold(ctx)
	p.setHeld(reason)
	if reason == "" {
		if err := p.handOut(ctx); err != nil {
			return err
		}
	}
	waiting, walled, lastHour, oldest, err := owed.Gauges(ctx, p.DB)
	if err != nil {
		return fmt.Errorf("pages: count: %w", err)
	}
	metrics.PostPages.WithLabelValues("waiting").Set(float64(waiting))
	metrics.PostPages.WithLabelValues("walled").Set(float64(walled))
	metrics.PostPagesOldest.Set(oldest.Seconds())
	metrics.PostPagesDone.Set(float64(lastHour))
	return nil
}

func (p *Pages) hold(ctx context.Context) string {
	share := p.Cfg.IG.ListFirst.HoldRestingShare
	if share <= 0 || p.Rests == nil {
		return ""
	}
	rests, err := p.Rests.Load(ctx)
	switch {
	case err != nil:
		slog.Warn("pages: exit rests unreadable; owed pages wait", "err", err)
		return discovery.HoldRestsUnknown
	case discovery.RestingTier(p.Cfg, share, rests, time.Now()) != "":
		return discovery.HoldExitsResting
	}
	return ""
}

func (p *Pages) setHeld(reason string) {
	for _, r := range []string{discovery.HoldExitsResting, discovery.HoldRestsUnknown} {
		val := 0.0
		if r == reason {
			val = 1
		}
		metrics.PostPagesHeld.WithLabelValues(r).Set(val)
	}
	if reason != p.held {
		slog.Info("pages: owed pages", "held", reason, "was", p.held)
		p.held = reason
	}
}

type pageDue struct {
	root    dispatch.PostRoot
	user    int64
	ref     string
	options []byte
}

func (p *Pages) handOut(ctx context.Context) error {
	lf := p.Cfg.IG.ListFirst
	var out int
	if err := p.DB.QueryRow(ctx, `SELECT count(*) FROM post_pages o JOIN jobs j ON j.job_id = o.job_id
		WHERE o.settled_at IS NULL AND j.status IN ('queued', 'running', 'finalizing') AND o.handed_at > now() - $1::int * interval '1 second'`,
		int(pageLost.Seconds())).Scan(&out); err != nil {
		return fmt.Errorf("pages: handed out: %w", err)
	}
	n := min(int(math.Ceil(float64(lf.PagesPerHour)*PagesEvery.Hours())), lf.MaxInFlight-out)
	if n <= 0 {
		return nil
	}
	list, err := p.due(ctx, n)
	if err != nil {
		return fmt.Errorf("pages: due: %w", err)
	}
	// One job per account, in the order of its first page.
	var order []int64
	jobs := map[int64][]pageDue{}
	for _, d := range list {
		if len(jobs[d.user]) == 0 {
			order = append(order, d.user)
		}
		jobs[d.user] = append(jobs[d.user], d)
	}
	for _, user := range order {
		if err := p.start(ctx, jobs[user]); err != nil {
			slog.Warn("pages: not handed out; the next tick tries again", plog.Account(user, ""), "pages", len(jobs[user]), "err", err)
		}
	}
	return nil
}

// due are up to n owed pages whose time has come and which no running job
// holds. A hot account's are due at once: it was moved up since.
func (p *Pages) due(ctx context.Context, n int) ([]pageDue, error) {
	rows, err := p.DB.Query(ctx, `WITH s AS (
			SELECT DISTINCT ON (user_pk) user_pk, profile_ref, options, tier = 'hot' AS hot FROM profile_schedule
			WHERE user_pk IS NOT NULL ORDER BY user_pk, tier = 'hot' DESC
		), d AS (
			SELECT o.*, s.profile_ref, s.options, coalesce(s.hot, false) AS hot
			FROM post_pages o LEFT JOIN s ON s.user_pk = o.user_pk LEFT JOIN jobs j ON j.job_id = o.job_id
			WHERE o.settled_at IS NULL AND (o.next_try_at <= now() OR (o.tries = 0 AND s.hot))
			  AND (j.job_id IS NULL OR j.status NOT IN ('queued', 'running', 'finalizing', 'cancelling')
			   OR o.handed_at < now() - $2::int * interval '1 second')
			ORDER BY coalesce(s.hot, false) DESC, o.taken_at DESC LIMIT $1
		)
		SELECT d.media_pk, d.user_pk, d.owner_pk, d.shortcode, d.media_type, coalesce(d.product_type, ''), d.from_reels,
			coalesce(i.taken_at, d.taken_at), coalesce(p.permalink, ''), coalesce(p.comment_count, 0), coalesce(p.is_pinned, false),
			coalesce(d.profile_ref, 'id:' || d.user_pk), coalesce(d.options, '{}')
		FROM d LEFT JOIN post_index i ON i.media_pk = d.media_pk LEFT JOIN posts p ON p.taken_at = i.taken_at AND p.media_pk = i.media_pk
		ORDER BY d.hot DESC, d.taken_at DESC`, n, int(pageLost.Seconds()))
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (pageDue, error) {
		sc := &igstaskv1.PostScope{}
		var d pageDue
		var typ int16
		var reels bool
		var taken time.Time
		if err := r.Scan(&sc.MediaPk, &d.user, &sc.OwnerPk, &sc.Shortcode, &typ, &sc.ProductType, &reels, &taken, &sc.Permalink,
			&sc.ReportedCommentCount, &sc.Pinned, &d.ref, &d.options); err != nil {
			return d, err
		}
		sc.MediaType, sc.TakenAt = igv1.MediaType(typ), timestamppb.New(taken)
		if reels {
			sc.DiscoveredVia = igv1.DiscoveredVia_DISCOVERED_VIA_REELS
		}
		// The page and every comment.
		d.root = dispatch.PostRoot{Scope: sc, Mode: commonv1.CrawlMode_CRAWL_MODE_FULL}
		return d, nil
	})
}

// start hands out one account's pages as a job. They go out first and are
// noted after: a stop in between has them read twice, never not at all.
func (p *Pages) start(ctx context.Context, pages []pageDue) error {
	var o dispatch.CrawlOptions
	_ = json.Unmarshal(pages[0].options, &o)
	yes := true
	o.IncludeComments, o.ListFirst = &yes, nil // what is owed is the page and its comments
	lim, err := dispatch.Limits(p.Cfg, o)
	if err != nil {
		if lim, err = dispatch.Limits(p.Cfg, dispatch.CrawlOptions{IncludeComments: &yes}); err != nil {
			return err
		}
	}
	posts := make([]dispatch.PostRoot, len(pages))
	pks := make([]int64, len(pages))
	for i, d := range pages {
		posts[i], pks[i] = d.root, d.root.Scope.MediaPk
	}
	j, _, err := p.Dispatch.Create(ctx, dispatch.Request{Kind: dispatch.KindRefresh, Lane: igstaskv1.Lane_LANE_P2, Mode: "full",
		ProfileRef: pages[0].ref, Limits: lim, Posts: posts, PostsOnly: true})
	if err != nil {
		return err
	}
	metrics.PostPagesHanded.Add(float64(len(pages)))
	return p.noted(ctx, j.ID, pks)
}

func (p *Pages) noted(ctx context.Context, job uuid.UUID, pks []int64) error {
	_, err := p.DB.Exec(ctx, `UPDATE post_pages SET job_id = $1, handed_at = now(), tries = tries + 1,
			next_try_at = now() + least(power(2, least(tries, 10)), 24) * interval '1 hour'
		WHERE media_pk = ANY($2) AND settled_at IS NULL`, job, pks)
	return err
}
