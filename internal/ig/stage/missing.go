package stage

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/common/v1"
	igv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/ig/v1"
	igstaskv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/igs/task/v1"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/crawl/checkpoint"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/crawl/jobs"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/parse"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/task"
	plog "github.com/abdullah95k/securebrand-microservices-igs/internal/platform/log"
)

// Deleted posts (the owner, 29 December 2026). Every visit compares the
// lists it reads with the stored posts, and once in ig.schedule.grid_full_every
// it reads the list of posts as far back as posts are stored. A stored post
// that belongs in what was read and isn't there is missing: deleted,
// archived, or kept out of the list by its account. Its own page says which.
// Nothing stored is removed: a post that is gone is marked unavailable, as
// one whose page a refresh found gone.
const (
	// MaxMissingPerVisit is how many missing posts one visit looks for.
	MaxMissingPerVisit = 20
	// MaxMissingEmpty is how many it looks for when the list of posts came
	// back empty: the account deleted them all, or Instagram doesn't show
	// them, as it has done with accounts that have posts.
	MaxMissingEmpty = 3
	// MissingLoadsPerDay is how many page loads all visits together spend on
	// them in a UTC day. What is over waits for the next day.
	MissingLoadsPerDay = 200
	// missingRetry is when a post is looked for again whose page couldn't be
	// read, and missingShown one whose page is still there: its account only
	// keeps it out of the list.
	missingRetry = 24 * time.Hour
	missingShown = 30 * 24 * time.Hour
	// listRetry is when the whole list is read again after it broke off.
	listRetry = 24 * time.Hour
)

const (
	listGrid  = "grid"
	listReels = "reels"
)

func (d *Deps) compares() bool {
	return d.DB != nil && d.Cfg.Scheduler.PostRefresh.DetectDeletions
}

// listedGrid and listedReels record a page of a list for missing. A page
// that isn't recorded leaves the list uncompared, never compared wrongly.
func (d *Deps) listedGrid(ctx context.Context, job string, first bool, items []parse.GridItem) {
	pks := make([]int64, len(items))
	for i, it := range items {
		pks[i] = it.MediaPK
	}
	d.listed(ctx, job, listGrid, first, func(i int) bool { return items[i].Pinned }, pks)
}

func (d *Deps) listedReels(ctx context.Context, job string, first bool, reels []parse.Reel) {
	pks := make([]int64, len(reels))
	for i, r := range reels {
		pks[i] = r.MediaPK
	}
	d.listed(ctx, job, listReels, first, func(i int) bool { return reels[i].Pinned }, pks)
}

func (d *Deps) listed(ctx context.Context, job, list string, first bool, pinned func(int) bool, pks []int64) {
	if !d.compares() {
		return
	}
	if err := d.Jobs.AddListed(ctx, job, list, first, pinned, pks...); err != nil {
		slog.Warn("profile: list not recorded; it isn't compared", "job", job, "list", list, "err", err)
		_ = d.Jobs.DropListed(ctx, job, list)
	}
}

func (d *Deps) emptyListed(ctx context.Context, job, list string) {
	if !d.compares() {
		return
	}
	if err := d.Jobs.EmptyListed(ctx, job, list); err != nil {
		slog.Warn("profile: list not recorded; it isn't compared", "job", job, "list", list, "err", err)
	}
}

func (d *Deps) endListed(ctx context.Context, job, list string, ended bool) {
	if !d.compares() {
		return
	}
	if err := d.Jobs.EndListed(ctx, job, list, ended); err != nil {
		slog.Warn("profile: list not recorded; it isn't compared", "job", job, "list", list, "err", err)
	}
}

// missing starts looking for the stored posts that the lists this visit read
// don't show. It returns nil to go on, or the task's outcome.
func (s *ProfileStage) missing(ctx context.Context, t *igstaskv1.Task, sc *igstaskv1.ProfileScope, st *checkpoint.State, c map[string]int64) *Outcome {
	d := s.D
	if !d.compares() || sc.UserPk == 0 {
		return nil
	}
	// The next visit compares again.
	later := func(what string, err error) *Outcome {
		slog.Warn("profile: missing posts: "+what, plog.Account(sc.UserPk, sc.ProfileRef), "err", err)
		return nil
	}
	posts, empty, err := d.missingPosts(ctx, t.JobId, sc.UserPk)
	if err != nil {
		return later("not looked up", err)
	}
	if len(posts) == 0 {
		return nil
	}
	who := "list:" + t.JobId
	pks := make([]int64, len(posts))
	byPK := make(map[int64]*igstaskv1.PostScope, len(posts))
	for i, p := range posts {
		pks[i], byPK[p.MediaPk] = p.MediaPk, p
	}
	if pks, err = d.Jobs.Unnoted(ctx, who, pks); err != nil {
		return later("notes not read", err)
	}
	used, err := d.Jobs.LookLoads(ctx, d.now())
	if err != nil {
		return later("the day's page loads not read", err)
	}
	// A post that is gone takes two page loads: a second exit confirms it.
	room := max(0, min(MaxMissingPerVisit, (MissingLoadsPerDay-used)/2))
	if empty {
		room = min(room, MaxMissingEmpty)
	}
	if len(pks) > room {
		c["posts_missing_later"] += int64(len(pks) - room)
		pks = pks[:room]
	}
	ours, err := d.Jobs.Look(ctx, who, missingRetry, pks...)
	if err != nil {
		return later("not noted", err)
	}
	var children []*igstaskv1.Task
	for i, pk := range pks {
		if ours[i] {
			p := byPK[pk]
			p.Permalink = cmp.Or(p.Permalink, permalink(d.base(), p.Shortcode, p.ProductType))
			children = append(children, task.NewMissing(t, p))
		}
	}
	if err := d.spawn(ctx, children...); err != nil {
		o := retry(t, st.Cursor, "30s", err.Error(), c)
		return &o
	}
	c["posts_missing"] += int64(len(children))
	return nil
}

// missingPosts are the account's stored posts that belong in the part of the
// lists the job read and are in neither, newest first; empty reports a list
// of posts without an entry. Posts are looked for in the list they were found
// in: the grid never shows a reel its account keeps out of it.
func (d *Deps) missingPosts(ctx context.Context, job string, userPK int64) (posts []*igstaskv1.PostScope, empty bool, err error) {
	grid, gridRead, err := d.Jobs.ReadListed(ctx, job, listGrid)
	if err != nil {
		return nil, false, err
	}
	reels, reelsRead, err := d.Jobs.ReadListed(ctx, job, listReels)
	if err != nil {
		return nil, false, err
	}
	gridFrom, err := d.listFloor(ctx, grid, gridRead)
	if err != nil {
		return nil, false, err
	}
	reelsFrom, err := d.listFloor(ctx, reels, reelsRead)
	if err != nil {
		return nil, false, err
	}
	if gridFrom == nil && reelsFrom == nil {
		return nil, false, nil
	}
	shown := make([]int64, 0, len(grid.Posts)+len(grid.Pinned)+len(reels.Posts)+len(reels.Pinned))
	for _, l := range [][]int64{grid.Posts, grid.Pinned, reels.Posts, reels.Pinned} {
		shown = append(shown, l...)
	}
	rows, err := d.DB.Query(ctx, `SELECT p.media_pk, i.shortcode, p.taken_at, coalesce(p.permalink, ''), p.media_type,
			coalesce(p.product_type, ''), coalesce(p.comment_count, 0), p.discovered_via = 'reels'
		FROM posts p JOIN post_index i ON i.media_pk = p.media_pk AND i.taken_at = p.taken_at
		WHERE p.owner_pk = $1 AND p.status = 'visible' AND p.kind <> 'highlight'
		  AND p.taken_at > CASE WHEN p.discovered_via = 'reels' THEN $3::timestamptz ELSE $2::timestamptz END
		  AND NOT (p.media_pk = ANY($4))
		  AND NOT EXISTS (SELECT 1 FROM profiles a WHERE a.user_pk = $1 AND a.status IN ('private', 'unavailable'))
		ORDER BY p.taken_at DESC`, userPK, gridFrom, reelsFrom, shown)
	if err != nil {
		return nil, false, err
	}
	posts, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (*igstaskv1.PostScope, error) {
		p := &igstaskv1.PostScope{OwnerPk: userPK}
		var taken time.Time
		var typ int32
		var fromReels bool
		if err := row.Scan(&p.MediaPk, &p.Shortcode, &taken, &p.Permalink, &typ, &p.ProductType, &p.ReportedCommentCount, &fromReels); err != nil {
			return nil, err
		}
		p.TakenAt, p.MediaType = timestamppb.New(taken), igv1.MediaType(typ)
		if fromReels {
			p.DiscoveredVia = igv1.DiscoveredVia_DISCOVERED_VIA_REELS
		}
		return p, nil
	})
	return posts, grid.Empty, err
}

// earliest is how long before its publication a post's upload can begin, the
// time in its pk: a day at most in 29,000 posts (29 December 2026).
const earliest = 25 * time.Hour

// listFloor is the time after which every post of the account stands in the
// part of the list that was read: the start of time for a list read to its
// end, else when the last post of it was published, by the stored time of
// the last stored one or the pk of the very last. nil: the list proves
// nothing.
func (d *Deps) listFloor(ctx context.Context, l jobs.Listed, read bool) (*time.Time, error) {
	switch {
	case !read:
		return nil, nil
	case l.Ended:
		start := time.Unix(0, 0).UTC()
		return &start, nil
	case len(l.Posts) == 0:
		return nil, nil
	}
	floor := timestampFromPK(l.Posts[len(l.Posts)-1]).AsTime().Add(earliest)
	var at time.Time
	err := d.DB.QueryRow(ctx, `SELECT i.taken_at FROM unnest($1::bigint[]) WITH ORDINALITY AS l(media_pk, n)
		JOIN post_index i ON i.media_pk = l.media_pk ORDER BY l.n DESC LIMIT 1`, l.Posts).Scan(&at)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
	case err != nil:
		return nil, err
	case at.Before(floor):
		floor = at
	}
	return &floor, nil
}

// gridBack is how far back this run reads the list of posts to compare it,
// though it knows the posts there; ok is false for a run that stops at the
// newest known one. An account whose list was never read so has its day by
// its pk, so that they aren't all read on the first one.
func (s *ProfileStage) gridBack(ctx context.Context, t *igstaskv1.Task, sc *igstaskv1.ProfileScope, st *checkpoint.State) (back time.Time, ok bool) {
	d := s.D
	every := d.Cfg.IG.Schedule.GridFullEvery
	if every <= 0 || !d.compares() || sc.UserPk == 0 || t.Mode != commonv1.CrawlMode_CRAWL_MODE_INCREMENTAL {
		return back, false
	}
	const none = "no"
	if v := st.Extra["grid_back"]; v != "" {
		return time.Unix(atoi64(v), 0).UTC(), v != none
	}
	st.Extra["grid_back"] = none
	warn := func(err error) (time.Time, bool) {
		slog.Warn("profile: whole list", plog.Account(sc.UserPk, sc.ProfileRef), "err", err)
		return time.Time{}, false
	}
	now := d.now()
	full, tried, err := d.lastListFull(ctx, sc.UserPk)
	if err != nil {
		return warn(err)
	}
	if full.IsZero() && tried.IsZero() {
		if days := int64(every / (24 * time.Hour)); days > 1 && now.Unix()/86400%days != sc.UserPk%days {
			return back, false
		}
	}
	if now.Sub(full) < every || now.Sub(tried) < listRetry {
		return back, false
	}
	var oldest *time.Time
	if err := d.DB.QueryRow(ctx, `SELECT min(taken_at) FROM posts
		WHERE owner_pk = $1 AND status = 'visible' AND kind <> 'highlight' AND discovered_via <> 'reels'`, sc.UserPk).Scan(&oldest); err != nil {
		return warn(err)
	}
	if oldest == nil {
		return back, false
	}
	// Far enough that the list is past the oldest one if that is gone.
	back = oldest.Add(-earliest - time.Hour)
	if a := t.Limits.GetMaxAgeSeconds(); a > 0 {
		if m := now.Add(-time.Duration(a) * time.Second); m.After(back) {
			back = m
		}
	}
	st.Extra["grid_back"] = strconv.FormatInt(back.Unix(), 10)
	return back, true
}

// A gap is what a scheduled visit's list didn't get to: it broke off (a wall,
// an error) before a known post, yet the watermark is now at its newest one,
// so the posts behind the break look known. crawl_cursors, scope profile_gap,
// has the watermark of before in oldest_seen_at, and when it broke off in
// last_incremental_at. For listRetry each visit reads on to there; after that
// the weekly read finds what is left.

// gapBack is how far back this run reads the list to close a gap; ok is false
// without one.
func (s *ProfileStage) gapBack(ctx context.Context, t *igstaskv1.Task, sc *igstaskv1.ProfileScope, st *checkpoint.State) (back time.Time, ok bool) {
	d := s.D
	if d.DB == nil || sc.UserPk == 0 || t.Mode != commonv1.CrawlMode_CRAWL_MODE_INCREMENTAL {
		return back, false
	}
	const none = "no"
	if v := st.Extra["grid_gap"]; v != "" {
		return time.Unix(atoi64(v), 0).UTC(), v != none
	}
	st.Extra["grid_gap"] = none
	err := d.DB.QueryRow(ctx, `SELECT oldest_seen_at FROM crawl_cursors WHERE scope_type = 'profile_gap' AND scope_id = $1 AND ordering = 'default'
		AND state = 'truncated' AND last_incremental_at > $2`, sc.UserPk, d.now().Add(-listRetry)).Scan(&back)
	if err != nil {
		if !errors.Is(err, pgx.ErrNoRows) {
			slog.Warn("profile: gap in the list not looked up", plog.Account(sc.UserPk, sc.ProfileRef), "err", err)
		}
		return time.Time{}, false
	}
	st.Extra["grid_gap"] = strconv.FormatInt(back.Unix(), 10)
	return back, true
}

// gapEnd opens a gap when the list ended so (why) before a known post and
// moved the watermark, and closes one that this run read past. One that is
// open stays as it is: it reaches further back.
func (s *ProfileStage) gapEnd(ctx context.Context, t *igstaskv1.Task, sc *igstaskv1.ProfileScope, st *checkpoint.State,
	c map[string]int64, why string, moved, whole bool) {
	d := s.D
	if d.DB == nil || sc.UserPk == 0 || t.Mode != commonv1.CrawlMode_CRAWL_MODE_INCREMENTAL {
		return
	}
	_, open := s.gapBack(ctx, t, sc, st)
	var err error
	switch broke := why == "wall" || why == "error"; {
	case broke && moved && !open && st.Extra["grid_known"] == "" && sc.Watermark != nil:
		c["grid_gaps"]++
		_, err = d.DB.Exec(ctx, `
			INSERT INTO crawl_cursors (scope_type, scope_id, ordering, oldest_seen_at, state, truncated_reason, last_incremental_at, updated_at)
			VALUES ('profile_gap', $1, 'default', $2, 'truncated', $3, $4, now())
			ON CONFLICT (scope_type, scope_id, ordering) DO UPDATE SET oldest_seen_at = EXCLUDED.oldest_seen_at, state = EXCLUDED.state,
				truncated_reason = EXCLUDED.truncated_reason, last_incremental_at = EXCLUDED.last_incremental_at, updated_at = now()`,
			sc.UserPk, sc.Watermark.AsTime(), why, d.now())
	case !broke && why != "cap" && (open || whole):
		var tag pgconn.CommandTag
		tag, err = d.DB.Exec(ctx, `UPDATE crawl_cursors SET state = 'complete', last_full_at = $2, updated_at = now()
			WHERE scope_type = 'profile_gap' AND scope_id = $1 AND ordering = 'default' AND state = 'truncated'`, sc.UserPk, d.now())
		c["grid_gaps_closed"] += tag.RowsAffected()
	}
	if err != nil {
		slog.Warn("profile: gap in the list not recorded", plog.Account(sc.UserPk, sc.ProfileRef), "err", err)
	}
}

// behind reports whether the page reaches further back than back.
func behind(items []parse.GridItem, back time.Time) bool {
	for _, it := range items {
		if at := gridTime(it); !it.Pinned && !at.IsZero() && at.Before(back) {
			return true
		}
	}
	return false
}

// lastListFull is when the account's list of posts was last read as far back
// as posts are stored (crawl_cursors, scope profile_list), and when such a
// read last broke off; zero if never.
func (d *Deps) lastListFull(ctx context.Context, userPK int64) (full, tried time.Time, err error) {
	var f, t *time.Time
	err = d.DB.QueryRow(ctx, `SELECT last_full_at, last_incremental_at FROM crawl_cursors
		WHERE scope_type = 'profile_list' AND scope_id = $1 AND ordering = 'default'`, userPK).Scan(&f, &t)
	if errors.Is(err, pgx.ErrNoRows) {
		return full, tried, nil
	}
	if f != nil {
		full = *f
	}
	if t != nil {
		tried = *t
	}
	return full, tried, err
}

// saveListPass records such a read; whole is false for one that broke off.
func (d *Deps) saveListPass(ctx context.Context, userPK int64, whole bool, why string) error {
	if d.DB == nil || userPK == 0 {
		return nil
	}
	state := "complete"
	if !whole {
		state = "truncated"
	}
	_, err := d.DB.Exec(ctx, `
		INSERT INTO crawl_cursors (scope_type, scope_id, ordering, state, truncated_reason, last_full_at, last_incremental_at, updated_at)
		VALUES ('profile_list', $1, 'default', $2, $3, CASE WHEN $4 THEN now() END, CASE WHEN NOT $4 THEN now() END, now())
		ON CONFLICT (scope_type, scope_id, ordering) DO UPDATE SET
			state = EXCLUDED.state, truncated_reason = EXCLUDED.truncated_reason,
			last_full_at = COALESCE(EXCLUDED.last_full_at, crawl_cursors.last_full_at),
			last_incremental_at = COALESCE(EXCLUDED.last_incremental_at, crawl_cursors.last_incremental_at),
			updated_at = now()`, userPK, state, why, whole)
	return err
}

// The post's side: a missing post's page is opened, and nothing else read.

// lookLoad takes a page load for a missing post from the day's; without one
// the post waits for a visit of the next day.
func (d *Deps) lookLoad(ctx context.Context, sc *igstaskv1.PostScope, c map[string]int64) bool {
	ok, err := d.Jobs.LookLoad(ctx, d.now(), MissingLoadsPerDay)
	if err != nil {
		slog.Warn("post: the day's page loads for missing posts not counted", "err", err)
	}
	if !ok {
		c["posts_missing_later"]++
		d.looked(ctx, sc, 0)
	}
	return ok
}

func (d *Deps) looked(ctx context.Context, sc *igstaskv1.PostScope, ttl time.Duration) {
	if err := d.Jobs.Looked(ctx, sc.MediaPk, ttl); err != nil {
		slog.Warn("post: missing post not noted", "err", err)
	}
}
