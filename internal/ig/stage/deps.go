// Package stage implements igs's crawl stages (profile, post) and the
// worker that runs them from Kafka. The worker's task lifecycle is fbs's
// (duplicate suppression, cancellation, stream leases, retries with
// escalating delay, the dead letter queue and job accounting), on igs's
// own task envelope.
package stage

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	"golang.org/x/time/rate"

	commonv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/common/v1"
	igv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/ig/v1"
	igstaskv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/igs/task/v1"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/config"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/crawl/checkpoint"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/crawl/jobs"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/discovery"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/emit"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/parse"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/task"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/topics"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/kafka"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/metrics"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/scrape/detect"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/scrape/graphql"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/scrape/proxy"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/scrape/session"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/suppress"
)

// Deps are the collaborators every stage uses.
type Deps struct {
	Cfg         *config.Config
	Pool        *session.Pool
	Proxies     *proxy.Pool
	Loader      *session.Loader
	GQL         *graphql.Client
	Emit        *emit.Emitter
	Producer    *kafka.Producer
	Jobs        *jobs.Tracker
	Ckpt        *checkpoint.Store
	DB          *pgxpool.Pool // schema ig: crawl_cursors; nil disables watermarks
	Suppression *suppress.Suppression
	// Discovery counts the accounts met in posts (M11); nil when off.
	Discovery *discovery.Collector

	// avatarsSent are the commenters' pictures this crawler sent (D-097).
	avatarsSent avatarSet
	// PageLoads counts page loads per exit and day fleet-wide, for
	// ig.exit_page_loads_per_day; nil when the limit is off.
	PageLoads PageLoadCounter
	// SharedPace holds the shared addresses' page loads to their own number
	// an hour (ig.shared.pages_per_hour); nil without them.
	SharedPace Pacer
	Now        func() time.Time
}

// Pacer waits for a fleet-wide rate (ratelimit.Redis).
type Pacer interface {
	WaitRate(ctx context.Context, key string, perSecond float64) error
}

// PageLoadCounter counts a page load on an exit on now's UTC day and
// returns the day's count (ratelimit.PageLoads).
type PageLoadCounter interface {
	Add(ctx context.Context, exit string, now time.Time) (int64, error)
}

func (d *Deps) now() time.Time {
	if d.Now != nil {
		return d.Now()
	}
	return time.Now().UTC()
}

func (d *Deps) base() string { return d.Cfg.IG.BaseURL }

// Result of one stage run.
type Result int

const (
	// Done: the task finished.
	Done Result = iota
	// Continue: the task yielded; Next continues the same stream.
	Continue
	// Retry: transient failure; Next is the same task to retry later.
	Retry
	// Fail: permanent failure; the task goes to the DLQ.
	Fail
)

// Outcome is what a stage returns to the worker.
type Outcome struct {
	Result   Result
	Next     *igstaskv1.Task
	Delay    string // retry topic: "30s" | "5m"
	Reason   string
	Counters map[string]int64
	// Class is the response class a Retry is for (detect.OK when none).
	Class detect.Class
	// Park: a Retry that is no fault of the task (every exit rests). It
	// waits without counting a stall toward ig's max_attempts.
	Park bool
	// Elsewhere: a Retry that asks another exit for the same page, at once
	// when one is free.
	Elsewhere bool
	// Unsent: a blocked Retry whose request never went out, as its exit
	// rested meanwhile.
	Unsent bool
	// FollowUps are new streams to start once this task released its lease.
	FollowUps []*igstaskv1.Task
}

func done(c map[string]int64) Outcome { return Outcome{Result: Done, Counters: c} }

func retry(t *igstaskv1.Task, cursor, delay, reason string, c map[string]int64) Outcome {
	return Outcome{Result: Retry, Next: task.Retry(t, cursor), Delay: delay, Reason: reason, Counters: c}
}

// Stage runs one task kind.
type Stage interface {
	Run(ctx context.Context, t *igstaskv1.Task) Outcome
}

// identity acquires an identity for t's queries of a class, escalating tiers
// on retries that made no progress (cheapest first) and skipping tiers whose
// exits all cool down. A task of the shared addresses gets one of those.
func (d *Deps) identity(ctx context.Context, t *igstaskv1.Task, class string) (*session.Identity, error) {
	if onShared(t) {
		return d.sharedIdentity(ctx, t)
	}
	tiers := d.Proxies.TiersFor(class)
	from := min(int(t.Stalls), len(tiers)-1)
	tier := tiers[from]
	for _, t := range tiers[from:] {
		if d.Proxies.Available(t) {
			tier = t
			break
		}
	}
	return d.Pool.Acquire(ctx, tier)
}

// noIdentity is the outcome of a task that got no identity. With every
// exit of its tiers resting (proxy.ErrTierOpen) it parks: it waits 5
// minutes, then tries again, without counting a stall, since nothing about
// the task failed. Only max_total_attempts bounds it (50 parks: about 4
// hours with no usable exit).
func noIdentity(t *igstaskv1.Task, cursor string, err error, c map[string]int64) Outcome {
	if errors.Is(err, proxy.ErrTierOpen) {
		o := retry(t, cursor, "5m", "every exit rests: "+err.Error(), c)
		o.Park = true
		return o
	}
	o := retry(t, cursor, "30s", "no identity: "+err.Error(), c)
	// A shared address that one visitor tries after its rest, before others
	// follow: no failure of the task either.
	o.Park = onShared(t) && errors.Is(err, proxy.ErrNoFreeExit)
	return o
}

// failover replaces *id, just blocked as o says, with an identity on
// another exit of its tier, so the task carries on at once instead of
// waiting for a retry: at most ig.block_hops times a run. The blocked exit
// rests already when the block was a rate limit or a checkpoint (Instagram
// limits per IP); a login wall retired the identity alone. It returns
// false, leaving *id as it was, when o is no block, the hops are used up,
// or no other exit is free; the caller then returns o. The new identity
// may need bootstrapping. A task of the shared addresses never moves:
// failover notes the refusal, and the worker has it wait (sharedOutcome).
func (d *Deps) failover(ctx context.Context, stage string, id **session.Identity, o Outcome, hops *int) bool {
	if o.Result != Retry || !o.Class.Blocking() {
		return false
	}
	if (*id).Endpoint.Tier == config.SharedTier {
		d.refused(*id, o)
		return false
	}
	return d.elsewhere(ctx, stage, id, o.Class.String(), o.Counters, hops)
}

// elsewhere replaces *id with an identity on another exit of its tier, at
// most ig.block_hops times a run; why names the class of answer that asks
// for it. It returns false, leaving *id as it was, when the hops are used
// up or no other exit is free.
func (d *Deps) elsewhere(ctx context.Context, stage string, id **session.Identity, why string, c map[string]int64, hops *int) bool {
	if *hops >= d.Cfg.IG.BlockHops {
		return false
	}
	old := *id
	actx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	nid, err := d.Pool.AcquireElsewhere(actx, old.Endpoint.Tier, old.Endpoint.Exit())
	if err != nil {
		slog.Debug("failover: no other exit", "stage", stage, "class", why, "err", err)
		return false
	}
	*hops++
	d.Pool.Release(old)
	*id = nid
	metrics.IdentityHops.WithLabelValues(stage, why).Inc()
	if c != nil {
		c["identity_hops"]++
	}
	slog.Debug("failover", "stage", stage, "class", why, "from", old.Endpoint.Exit(), "to", nid.Endpoint.Exit())
	return true
}

// observeLoad reports a page load to the traffic budget and AIMD.
func (d *Deps) observeLoad(id *session.Identity, pl *session.PageLoad, err error, lane igstaskv1.Lane) {
	if d.GQL == nil {
		return
	}
	to := d.GQL.OutcomesOf(id.Endpoint.Tier)
	if to == nil {
		return
	}
	switch {
	case pl != nil:
		to.Observe(pl.Class, topics.LaneName(lane), pl.Bytes)
	case err != nil:
		to.Observe(detect.Transport, topics.LaneName(lane), 0)
	}
}

// refusedPages bounds how many refused pages a pod keeps: three, then one
// every five minutes.
var refusedPages = rate.Sometimes{First: 3, Interval: 5 * time.Minute}

// load fetches a page with id, bootstrapping it if it has no tokens yet.
// An exit that walls a fresh identity's first page load rests
// (ig.page_wall_rest): some ISP exits send every page load to the login
// page (the owner's details run), and further identities on them only
// waste requests.
func (d *Deps) load(ctx context.Context, id *session.Identity, url string, lane igstaskv1.Lane) (*session.PageLoad, error) {
	fresh := !id.Bootstrapped()
	if id.Endpoint.Tier == config.SharedTier && d.SharedPace != nil {
		if err := d.SharedPace.WaitRate(ctx, "shared:pages", float64(d.Cfg.IG.Shared.PagesPerHour)/3600); err != nil {
			return nil, err
		}
	}
	pl, err := d.Loader.Load(ctx, id, url)
	d.observeLoad(id, pl, err, lane)
	if pl != nil && pl.Status > 0 {
		d.countPageLoad(ctx, id)
	}
	if pl != nil && pl.Class == detect.LoginWall && fresh && id.Endpoint.URL != "" && d.Cfg.IG.PageWallRest > 0 {
		d.Pool.RestExit(id, d.Cfg.IG.PageWallRest, "page_wall")
	}
	if pl != nil && pl.Class.Blocking() && len(pl.HTML) > 0 {
		refusedPages.Do(func() {
			d.keepPage(ctx, "page_refused", "", pl.Class, pl.HTML, map[string]any{"status": pl.Status, "reason": pl.Reason})
		})
	}
	if err != nil {
		return pl, err
	}
	if pl.Class == detect.OK && !id.Bootstrapped() {
		return pl, fmt.Errorf("%w: no tokens on %s", session.ErrBootstrap, url)
	}
	return pl, nil
}

// countPageLoad counts a page load that reached the platform on id's exit
// (igs_exit_page_loads_total) and, with ig.exit_page_loads_per_day, in
// the fleet's count for the day: a static exit that reaches the limit
// rests until the UTC day ends, so its tasks move to other exits. Pods
// share rests within ig.exit_rest_sync, so the fleet may run a few loads
// over.
func (d *Deps) countPageLoad(ctx context.Context, id *session.Identity) {
	ep := id.Endpoint
	metrics.ExitPageLoads.WithLabelValues(ep.Tier, exitLabel(ep)).Inc()
	limit := d.Cfg.IG.ExitPageLoadsPerDay
	x := ep.Exit()
	if limit <= 0 || d.PageLoads == nil || x == "" || ep.SessionID != "" {
		return
	}
	now := d.now()
	n, err := d.PageLoads.Add(ctx, x, now)
	if err != nil {
		slog.Warn("page loads: count failed", "exit", x, "err", err)
		return
	}
	if n >= int64(limit) {
		end := now.UTC().Truncate(24 * time.Hour).Add(24 * time.Hour)
		d.Pool.RestExit(id, end.Sub(now), "page_load_limit")
	}
}

// exitLabel names ep in igs_exit_page_loads_total: a static exit by name,
// a gateway's sessions by their bucket (one series per country, not per
// session), direct egress as "direct".
func exitLabel(ep proxy.Endpoint) string {
	switch {
	case ep.SessionID != "" && ep.Bucket != "":
		return ep.Bucket
	case ep.SessionID != "":
		return ep.Tier
	case ep.Exit() != "":
		return ep.Exit()
	}
	return "direct"
}

// classOutcome maps a non-OK response class to an outcome for task t.
func classOutcome(t *igstaskv1.Task, cls detect.Class, reason, cursor string, c map[string]int64) Outcome {
	if c == nil {
		c = map[string]int64{}
	}
	switch cls {
	case detect.RateLimited, detect.Checkpoint, detect.LoginWall:
		c["blocked"]++
	case detect.Transport:
		c["transport_errors"]++
	case detect.SoftError:
		c["soft_errors"]++
	case detect.RegistryStale, detect.SchemaDrift:
		c["drift"]++
	}
	delay := "30s"
	if cls == detect.RegistryStale || cls == detect.SchemaDrift {
		// Needs a registry or parser update; wait longer.
		delay = "5m"
	}
	o := retry(t, cursor, delay, cls.String()+": "+reason, c)
	o.Class, o.Unsent = cls, cls.Blocking() && reason == session.ErrExitResting.Error()
	return o
}

// spawn registers child tasks with the job and produces them.
func (d *Deps) spawn(ctx context.Context, children ...*igstaskv1.Task) error {
	if len(children) == 0 {
		return nil
	}
	ids := make([]string, len(children))
	recs := make([]*kgo.Record, 0, len(children))
	for i, c := range children {
		ids[i] = c.TaskId
		topic, ok := topics.TaskTopic(c.Kind, c.Lane)
		if !ok {
			return fmt.Errorf("stage: spawn: kind %v has no topic", c.Kind)
		}
		rec, err := d.Producer.Record(topic, task.ScopeKey(c), c)
		if err != nil {
			return err
		}
		recs = append(recs, rec)
	}
	if err := d.Jobs.Spawn(ctx, children[0].JobId, ids...); err != nil {
		return fmt.Errorf("stage: spawn: %w", err)
	}
	err := d.Producer.ProduceSync(ctx, recs...)
	slog.Debug("tasks spawned", "job", children[0].JobId, "tasks", ids, "err", err)
	return err
}

// media publishes media metadata, and download tasks when the job asks for
// files (D5: off by default).
func (d *Deps) media(ctx context.Context, b *kafka.Batch, t *igstaskv1.Task, src emit.Source, ms []*igv1.Media) (int64, error) {
	lim := t.Limits
	var queued int64
	has := variantsOf(ms)
	for _, m := range ms {
		if !d.Emit.KeepMedia(m) {
			continue
		}
		if err := d.Emit.Media(ctx, b, src, m); err != nil {
			return queued, err
		}
		taken := parse.TakenAtFromPK(m.SourceMediaId) // a highlight's item
		if m.PostTakenAt != nil {
			taken = m.PostTakenAt.AsTime()
		}
		if !lim.GetIncludeMedia() || !wanted(m, d.videoPolicy(t, taken), has) {
			continue
		}
		mt := task.NewMedia(t.JobId, m)
		rec, err := d.Producer.Record(topics.TaskMedia, m.MediaId, mt)
		if err != nil {
			return queued, err
		}
		b.Add(ctx, rec)
		queued++
	}
	return queued, nil
}

// variants are the renditions there are, by item and name.
type variants map[string]map[string]bool

func variantsOf(ms []*igv1.Media) variants {
	v := variants{}
	for _, m := range ms {
		if v[m.SourceMediaId] == nil {
			v[m.SourceMediaId] = map[string]bool{}
		}
		v[m.SourceMediaId][m.Variant] = true
	}
	return v
}

// videoPolicy is which file of a video taken then t fetches: what its job
// asks for, but of an old post's what limits.backfill_video_policy says. Old
// is past the days in which a post is read again (ig.schedule.
// post_refresh_window): what a first read reaches back to, the read at 30
// days, a check for a deleted post. A job someone asked for gets what it asks.
func (d *Deps) videoPolicy(t *igstaskv1.Task, taken time.Time) igstaskv1.VideoPolicy {
	vp := t.Limits.GetVideoPolicy()
	window := d.Cfg.IG.Schedule.PostRefreshWindow
	if t.Lane == igstaskv1.Lane_LANE_P0 || stillOnly(vp) || window <= 0 || taken.IsZero() || time.Since(taken) <= window {
		return vp
	}
	if old, ok := task.VideoPolicy(d.Cfg.Limits.BackfillVideoPolicy); ok {
		return old
	}
	return vp
}

// stillOnly reports whether vp leaves every video out.
func stillOnly(vp igstaskv1.VideoPolicy) bool {
	return vp == igstaskv1.VideoPolicy_VIDEO_POLICY_NONE || vp == igstaskv1.VideoPolicy_VIDEO_POLICY_THUMBNAIL
}

// wanted reports whether the job's video policy asks for the file of m. A
// video of one version is wanted whatever that is called: a post page gives
// its video's one address three times, which is the variant "hd" alone.
func wanted(m *igv1.Media, vp igstaskv1.VideoPolicy, has variants) bool {
	hd := vp == igstaskv1.VideoPolicy_VIDEO_POLICY_HD
	sd := vp == igstaskv1.VideoPolicy_VIDEO_POLICY_SD || vp == igstaskv1.VideoPolicy_VIDEO_POLICY_UNSPECIFIED
	switch m.Variant {
	case "hd":
		return hd || (sd && !has[m.SourceMediaId]["sd"])
	case "sd":
		return sd || (hd && !has[m.SourceMediaId]["hd"])
	case "thumbnail":
		return vp != igstaskv1.VideoPolicy_VIDEO_POLICY_NONE
	case parse.ListVariant:
		return m.Kind != commonv1.MediaKind_MEDIA_KIND_THUMBNAIL || vp != igstaskv1.VideoPolicy_VIDEO_POLICY_NONE
	}
	return true
}

// postFiles counts a post whose page was read by whether each of its
// pictures and videos has a file to fetch (igs_post_files_total). A video's
// still picture doesn't stand in for it. A job that wants no files isn't
// counted, nor is a post whose videos are left out by the policy.
func (d *Deps) postFiles(t *igstaskv1.Task, p *igv1.Post, ms []*igv1.Media) {
	var taken time.Time
	if p.TakenAt != nil {
		taken = p.TakenAt.AsTime()
	}
	vp := d.videoPolicy(t, taken)
	if !t.Limits.GetIncludeMedia() || stillOnly(vp) {
		return
	}
	has := variantsOf(ms)
	own := map[string]bool{}
	for _, m := range ms {
		own[m.SourceMediaId] = own[m.SourceMediaId] || (m.Variant != "thumbnail" && wanted(m, vp, has))
	}
	items := make([]string, 0, len(p.Children))
	for _, c := range p.Children {
		items = append(items, itoa(c.MediaPk))
	}
	if len(items) == 0 {
		items = []string{itoa(p.MediaPk)}
	}
	files := "queued"
	for _, it := range items {
		if !own[it] {
			files = "missing"
		}
	}
	kind := "photo"
	switch {
	case p.ProductType == "clips":
		kind = "reel"
	case p.MediaType == igv1.MediaType_MEDIA_TYPE_VIDEO:
		kind = "video"
	case p.MediaType == igv1.MediaType_MEDIA_TYPE_CAROUSEL:
		kind = "carousel"
	}
	metrics.PostFiles.WithLabelValues(kind, files).Inc()
}

// watermark returns the newest post time stored for a profile's grid.
func (d *Deps) watermark(ctx context.Context, userPK int64) (time.Time, bool, error) {
	if d.DB == nil || userPK == 0 {
		return time.Time{}, false, nil
	}
	var ts *time.Time
	err := d.DB.QueryRow(ctx, `SELECT newest_seen_at FROM crawl_cursors
		WHERE scope_type = 'profile_grid' AND scope_id = $1 AND ordering = 'default'`, userPK).Scan(&ts)
	if errors.Is(err, pgx.ErrNoRows) || ts == nil {
		return time.Time{}, false, nil
	}
	if err != nil {
		return time.Time{}, false, err
	}
	return *ts, true, nil
}

// saveWatermark records the end of a grid pass.
func (d *Deps) saveWatermark(ctx context.Context, userPK int64, newest, oldest time.Time, state, reason string, full bool) error {
	if d.DB == nil || userPK == 0 {
		return nil
	}
	var nw, ol *time.Time
	if !newest.IsZero() {
		nw = &newest
	}
	if !oldest.IsZero() {
		ol = &oldest
	}
	_, err := d.DB.Exec(ctx, `
		INSERT INTO crawl_cursors (scope_type, scope_id, ordering, newest_seen_at, oldest_seen_at, state,
			truncated_reason, last_full_at, last_incremental_at, updated_at)
		VALUES ('profile_grid', $1, 'default', $2, $3, $4, NULLIF($5, ''),
			CASE WHEN $6 THEN now() END, CASE WHEN NOT $6 THEN now() END, now())
		ON CONFLICT (scope_type, scope_id, ordering) DO UPDATE SET
			newest_seen_at = GREATEST(crawl_cursors.newest_seen_at, EXCLUDED.newest_seen_at),
			oldest_seen_at = LEAST(crawl_cursors.oldest_seen_at, EXCLUDED.oldest_seen_at),
			state = EXCLUDED.state, truncated_reason = EXCLUDED.truncated_reason,
			last_full_at = COALESCE(EXCLUDED.last_full_at, crawl_cursors.last_full_at),
			last_incremental_at = COALESCE(EXCLUDED.last_incremental_at, crawl_cursors.last_incremental_at),
			updated_at = now()`, userPK, nw, ol, state, reason, full)
	return err
}

// lastReelsFull is when the profile's reels tab was last read back to the
// age window (crawl_cursors, scope profile_reels); zero if never, or without
// a store.
func (d *Deps) lastReelsFull(ctx context.Context, userPK int64) (time.Time, error) {
	if d.DB == nil || userPK == 0 {
		return time.Time{}, nil
	}
	var at *time.Time
	err := d.DB.QueryRow(ctx, `SELECT last_full_at FROM crawl_cursors
		WHERE scope_type = 'profile_reels' AND scope_id = $1 AND ordering = 'default'`, userPK).Scan(&at)
	if errors.Is(err, pgx.ErrNoRows) || at == nil {
		return time.Time{}, nil
	}
	if err != nil {
		return time.Time{}, err
	}
	return *at, nil
}

// saveReelsPass records the end of a reels pass: a full one (back to the age
// window) sets last_full_at, a windowed one last_incremental_at.
func (d *Deps) saveReelsPass(ctx context.Context, userPK int64, full bool) error {
	if d.DB == nil || userPK == 0 {
		return nil
	}
	_, err := d.DB.Exec(ctx, `
		INSERT INTO crawl_cursors (scope_type, scope_id, ordering, state, last_full_at, last_incremental_at, updated_at)
		VALUES ('profile_reels', $1, 'default', 'complete', CASE WHEN $2 THEN now() END, CASE WHEN NOT $2 THEN now() END, now())
		ON CONFLICT (scope_type, scope_id, ordering) DO UPDATE SET
			state = 'complete',
			last_full_at = COALESCE(EXCLUDED.last_full_at, crawl_cursors.last_full_at),
			last_incremental_at = COALESCE(EXCLUDED.last_incremental_at, crawl_cursors.last_incremental_at),
			updated_at = now()`, userPK, full)
	return err
}

// profileGone reports whether the profile is already stored as unavailable,
// so that a visit which finds the same publishes nothing new.
func (d *Deps) profileGone(ctx context.Context, userPK int64) bool {
	if d.DB == nil || userPK == 0 {
		return false
	}
	var gone bool
	err := d.DB.QueryRow(ctx, `SELECT status = 'unavailable' FROM profiles WHERE user_pk = $1`, userPK).Scan(&gone)
	return err == nil && gone
}

// stored are those of the posts that are among the stored ones.
func (d *Deps) stored(ctx context.Context, posts []int64) (map[int64]bool, error) {
	out := map[int64]bool{}
	if len(posts) == 0 {
		return out, nil
	}
	rows, err := d.DB.Query(ctx, `SELECT media_pk FROM post_index WHERE media_pk = ANY($1)`, posts)
	if err != nil {
		return nil, err
	}
	pks, err := pgx.CollectRows(rows, pgx.RowTo[int64])
	for _, pk := range pks {
		out[pk] = true
	}
	return out, err
}

// notStored are the reels that aren't among the stored posts.
func (d *Deps) notStored(ctx context.Context, reels []parse.Reel) ([]parse.Reel, error) {
	pks := make([]int64, len(reels))
	for i, r := range reels {
		pks[i] = r.MediaPK
	}
	stored, err := d.stored(ctx, pks)
	if err != nil {
		return nil, err
	}
	return slices.DeleteFunc(slices.Clone(reels), func(r parse.Reel) bool { return stored[r.MediaPK] }), nil
}

// claimPosts notes the posts a grid page starts, so that neither the reels
// tab, which shows its reels too, nor the next visit (latePosts) starts
// them again before they are stored.
func (d *Deps) claimPosts(ctx context.Context, job string, posts []*igstaskv1.Task) {
	pks := make([]int64, len(posts))
	for i, p := range posts {
		pks[i] = p.GetPost().MediaPk
	}
	if _, err := d.Jobs.Claim(ctx, "grid:"+job, postRetry, pks...); err != nil {
		slog.Warn("profile: posts of the grid not noted; they may be started again", "err", err)
	}
}

// lateFor is how far behind the newest known post one is still looked for.
// Its pk is at most a day early (29,000 posts, 29 December 2026); the week
// also finds what earlier visits passed over.
const lateFor = 7 * 24 * time.Hour

// latePosts are the posts of a scheduled run's grid page that look known,
// being no newer than the watermark, but aren't: those neither stored nor
// started before. The list has no time of publication, only the pk's, which
// is when the upload began: a post begun before the newest known one and
// published after it stands above it in the list and looks older. known
// reports whether the page holds one that is known, below which the list
// has nothing new. It looks at posts from from on.
func (d *Deps) latePosts(ctx context.Context, job string, items []parse.GridItem, watermark, from time.Time) (late map[int64]bool, known bool) {
	if watermark.IsZero() {
		return nil, false
	}
	var pks []int64
	for _, it := range items {
		taken := gridTime(it)
		switch {
		case taken.After(watermark):
		case taken.Before(from):
			known = known || !it.Pinned
		default:
			pks = append(pks, it.MediaPK)
		}
	}
	if len(pks) == 0 {
		return nil, known
	}
	if d.DB == nil {
		return nil, true
	}
	stored, err := d.stored(ctx, pks)
	if err != nil {
		// The next visit looks again.
		slog.Warn("profile: posts published late not looked up", "job", job, "err", err)
		return nil, true
	}
	for _, it := range items {
		known = known || stored[it.MediaPK] && !it.Pinned
	}
	pks = slices.DeleteFunc(pks, func(pk int64) bool { return stored[pk] })
	ours, err := d.Jobs.Claim(ctx, "grid:"+job, postRetry, pks...)
	if err != nil {
		slog.Warn("profile: posts published late not claimed", "job", job, "err", err)
		return nil, true
	}
	late = map[int64]bool{}
	for i, pk := range pks {
		late[pk] = ours[i]
	}
	return late, known
}

// gridTime is a grid item's time in whole seconds, as the watermark: with
// the milliseconds of its pk the newest post is newer than its own
// watermark, and was read again on every scheduled visit.
func gridTime(it parse.GridItem) time.Time {
	if it.TakenAt == nil {
		return time.Time{}
	}
	return it.TakenAt.AsTime().Truncate(time.Second)
}

// keepRaw offers a page load's HTML to the raw responses, read by parser,
// and returns its reference, or "" when it is not kept (it is with
// ig.capture_raw: all, or in the sample).
func (d *Deps) keepRaw(ctx context.Context, query, parser string, body []byte, vars map[string]any) string {
	return d.keepPage(ctx, query, parser, detect.OK, body, vars)
}

// keepPage is keepRaw for a page of class cls: one that did not parse
// (detect.SchemaDrift) belongs with the failures, kept whatever
// ig.capture_raw is short of none.
func (d *Deps) keepPage(ctx context.Context, query, parser string, cls detect.Class, body []byte, vars map[string]any) string {
	if d.GQL == nil || d.GQL.Raw == nil || len(body) == 0 {
		return ""
	}
	return d.GQL.Raw.Capture(ctx, graphql.Raw{Query: query, Parser: parser, Class: cls, Body: body, Vars: vars})
}

// storedPost returns a stored post's comment count when its comments were
// last read and its newest stored comment. The count comes from
// post_refresh while the post is refreshed: the post's own row follows the
// reels tab, which shows a new count before anyone read the new comments.
func (d *Deps) storedPost(ctx context.Context, mediaPK int64) (count int64, newest time.Time, ok bool) {
	if d.DB == nil {
		return 0, time.Time{}, false
	}
	var c *int64
	var n *time.Time
	err := d.DB.QueryRow(ctx, `SELECT CASE WHEN r.media_pk IS NULL THEN p.comment_count ELSE r.last_comment_count END,
			(SELECT max(created_at) FROM comments c WHERE c.media_pk = p.media_pk)
		FROM posts p JOIN post_index i ON i.media_pk = p.media_pk AND i.taken_at = p.taken_at
		LEFT JOIN post_refresh r ON r.media_pk = p.media_pk WHERE p.media_pk = $1`, mediaPK).Scan(&c, &n)
	if err != nil {
		if !errors.Is(err, pgx.ErrNoRows) && ctx.Err() == nil {
			slog.Warn("post: stored counts not read; reading every comment", "err", err)
		}
		return 0, time.Time{}, false
	}
	if c != nil {
		count = *c
	}
	if n != nil {
		newest = *n
	}
	return count, newest, true
}

// storedKind is what a post gone from Instagram is published with: how it
// was stored, and why it is stored as unavailable already (Reason*; empty:
// it isn't).
type storedKind struct {
	Reason      string
	MediaType   igv1.MediaType
	ProductType string
	Permalink   string
	TakenAt     time.Time
}

// storedKind returns a stored post's kind; ok is false when it is not
// stored, or could not be read.
func (d *Deps) storedKind(ctx context.Context, mediaPK int64) (k storedKind, ok bool) {
	if d.DB == nil {
		return k, false
	}
	var typ int32
	err := d.DB.QueryRow(ctx, `SELECT CASE WHEN p.status = 'unavailable' THEN coalesce(p.status_reason, '') ELSE '' END, p.media_type,
			coalesce(p.product_type, ''), coalesce(p.permalink, ''), p.taken_at
		FROM posts p JOIN post_index i ON i.media_pk = p.media_pk AND i.taken_at = p.taken_at WHERE p.media_pk = $1`,
		mediaPK).Scan(&k.Reason, &typ, &k.ProductType, &k.Permalink, &k.TakenAt)
	if err != nil {
		if !errors.Is(err, pgx.ErrNoRows) && ctx.Err() == nil {
			slog.Warn("post: stored kind not read", "err", err)
		}
		return storedKind{}, false
	}
	k.MediaType = igv1.MediaType(typ)
	return k, true
}

func itoa(n int64) string { return strconv.FormatInt(n, 10) }
