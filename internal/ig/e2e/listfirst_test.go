package e2e

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kadm"
	"google.golang.org/protobuf/proto"

	"github.com/abdullah95k/securebrand-contracts/conformance"
	contentv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/content/v1"

	igv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/ig/v1"
	igstaskv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/igs/task/v1"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/config"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/fakeig"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/dispatch"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/owed"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/scheduler"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/topics"
)

// listFirstStack is a stack with ig.list_first on, fast enough for a test.
func listFirstStack(t *testing.T, spec fakeig.Spec, more ...func(*config.Config)) (*Stack, *scheduler.Pages) {
	t.Helper()
	s := Start(t, Options{Spec: spec, Config: func(c *config.Config) {
		c.IG.ListFirst.Enabled = true
		c.IG.ListFirst.PagesPerHour, c.IG.ListFirst.MaxInFlight = 100_000, 100_000
		for _, fn := range more {
			fn(c)
		}
	}})
	s.StartScheduler()
	db := s.dbs["scheduler"]
	return s, &scheduler.Pages{DB: db, Cfg: s.Cfg, Dispatch: &dispatch.Dispatcher{DB: db, Jobs: s.Jobs, Producer: s.Producer}}
}

// registerListFirst puts an account on list first and waits for its first read.
func registerListFirst(t *testing.T, s *Stack, username, tier string) *dispatch.Job {
	t.Helper()
	ctx := context.Background()
	id, err := dispatch.SystemClient(ctx, s.DB, "igsctl")
	if err != nil {
		t.Fatal(err)
	}
	yes := true
	r, err := s.Dispatch.Register(ctx, s.Cfg, dispatch.Registration{ClientID: id, Ref: "u:" + username, Tier: tier, Enabled: true,
		Options: dispatch.CrawlOptions{ListFirst: &yes}})
	if err != nil {
		t.Fatal(err)
	}
	if st := s.WaitStatus(t, r.Backfill.ID.String(), 3*time.Minute); st != "completed" {
		t.Fatalf("%s's first read: %s", username, st)
	}
	j, err := s.Dispatch.Get(ctx, r.Backfill.ID, nil)
	if err != nil {
		t.Fatal(err)
	}
	return j
}

// listVisit has the planner read the account's list now, and returns the job once
// it ended.
func listVisit(t *testing.T, s *Stack, userPK int64) *dispatch.Job {
	t.Helper()
	ctx := context.Background()
	const visits = `SELECT count(*) FROM jobs WHERE kind = 'scheduled' AND user_pk = $1`
	before := count(t, s, visits, userPK)
	if _, err := s.DB.Exec(ctx, `UPDATE profile_schedule SET next_run_at = now() WHERE user_pk = $1`, userPK); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(30 * time.Second); count(t, s, visits, userPK) == before; time.Sleep(100 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("no scheduled visit")
		}
	}
	id := one[uuid.UUID](t, s, `SELECT job_id FROM jobs WHERE kind = 'scheduled' AND user_pk = $1 ORDER BY created_at DESC LIMIT 1`, userPK)
	if st := s.WaitStatus(t, id.String(), time.Minute); st != "completed" {
		t.Fatalf("visit: %s", st)
	}
	j, err := s.Dispatch.Get(ctx, id, nil)
	if err != nil {
		t.Fatal(err)
	}
	return j
}

const owedOpen = `SELECT count(*) FROM post_pages WHERE settled_at IS NULL`

// readOwed has every page read that is owed now, until want are left and
// what was read is stored (the jobs end when it is).
func readOwed(t *testing.T, s *Stack, p *scheduler.Pages, want int) {
	t.Helper()
	ctx := context.Background()
	if _, err := s.DB.Exec(ctx, `UPDATE post_pages SET next_try_at = now() WHERE settled_at IS NULL AND walls = 0`); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(2 * time.Minute); ; time.Sleep(200 * time.Millisecond) {
		if err := p.Tick(ctx); err != nil {
			t.Fatal(err)
		}
		n := count(t, s, owedOpen)
		if n == want && count(t, s, `SELECT count(*) FROM jobs WHERE kind = 'refresh' AND status IN ('running', 'finalizing')`) == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d pages still owed, want %d", n, want)
		}
	}
}

// The owner, 30 December 2026: an account on list first gets its posts from
// its list, each marked and without a count, and each one's page is read
// once later: its likes, its comments and its exact time follow, in the same
// row and the same content.post.v1 entity. A hot account is read at once.
func TestListFirst(t *testing.T) {
	sp := spec()
	sp.GatedEvery = 0
	s, pages := listFirstStack(t, sp)
	s.StartNormalizer(t)
	ctx := context.Background()
	acc, hot := s.World.Profiles()[0], s.World.Profiles()[1]
	since := time.Now().AddDate(-1, 0, 0)
	truth, _ := s.World.Truth(acc.Username, since)
	posts := len(truth.Posts)
	job := registerListFirst(t, s, acc.Username, "warm")
	if c := job.Counters; c["posts_listed"] != int64(posts) || c["posts_detailed"] != 0 || c["comments"] != 0 {
		t.Fatalf("first read: %v, want %d posts from the list and no page", c, posts)
	}
	const mine = ` FROM posts WHERE owner_pk = $1 AND kind <> 'highlight'`
	if n := count(t, s, `SELECT count(*)`+mine+` AND status = 'visible' AND status_reason = 'list_only' AND caption IS NOT NULL`, acc.PK); n != posts {
		t.Fatalf("%d posts stored from the list, want %d", n, posts)
	}
	// Nothing unknown is 0: only the reels tab gives counts, and a video's.
	if n := count(t, s, `SELECT count(*)`+mine+` AND media_type <> 2 AND (like_count IS NOT NULL OR comment_count IS NOT NULL OR comments_collected IS NOT NULL)`, acc.PK); n != 0 {
		t.Fatalf("%d photos have a count nobody read", n)
	}
	if n := count(t, s, owedOpen); n != posts {
		t.Fatalf("%d pages owed, want %d", n, posts)
	}
	// The list's pictures are taken only with ig.list_first.pictures.
	if n := count(t, s, `SELECT count(*) FROM media WHERE owner_type = 'post' AND user_pk = $1`, acc.PK); n != 0 {
		t.Fatalf("%d pictures before a page was read", n)
	}
	if n := count(t, s, `SELECT count(*) FROM post_pages WHERE next_try_at < taken_at + interval '24 hours'`); n != 0 {
		t.Fatalf("%d pages are due sooner than a day after their post", n)
	}

	// The list again while the pages are owed says nothing new.
	if c := listVisit(t, s, acc.PK).Counters; c["posts_listed"] != 0 || c["posts_detailed"] != 0 {
		t.Fatalf("a second visit while the pages are owed: %v, want nothing listed", c)
	}

	// The hot account's option is ignored.
	if c := registerListFirst(t, s, hot.Username, "hot").Counters; c["posts_detailed"] == 0 || c["posts_listed"] != 0 {
		t.Fatalf("a hot account's first read: %v, want its pages read at once", c)
	}
	if n := count(t, s, `SELECT count(*) FROM post_pages WHERE user_pk = $1`, hot.PK); n != 0 {
		t.Fatalf("%d pages of a hot account owed", n)
	}

	readOwed(t, s, pages, 0)
	checkTruth(t, s, truth)
	if n := count(t, s, `SELECT count(*) FROM post_pages WHERE outcome = 'read' AND page_at IS NOT NULL AND comments_at IS NOT NULL`); n != posts {
		t.Fatalf("%d pages read, want %d", n, posts)
	}
	for _, pt := range truth.Posts {
		if at := one[time.Time](t, s, `SELECT taken_at FROM posts WHERE media_pk = $1`, pt.PK); !at.Equal(pt.TakenAt.Truncate(time.Second)) {
			t.Errorf("post %d at %s, want its page's %s", pt.PK, at, pt.TakenAt)
		}
	}
	if n := count(t, s, `SELECT count(*) FROM post_edits`); n != 0 {
		t.Errorf("%d edits recorded, though no caption changed", n)
	}
	cnt, err := owed.Count(ctx, s.DB)
	if err != nil || cnt.Accounts != 2 || cnt.AccountsHot != 1 || cnt.Pending != 0 || cnt.Read != int64(posts) || cnt.LastHour != int64(posts) {
		t.Errorf("count: %+v, %v", cnt, err)
	}

	// Once: nothing is handed out again, and the next visits read no page.
	read := count(t, s, `SELECT count(*) FROM jobs WHERE kind = 'refresh'`)
	if err := pages.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if n := count(t, s, `SELECT count(*) FROM jobs WHERE kind = 'refresh'`); n != read {
		t.Fatalf("%d jobs after everything was read, want %d", n, read)
	}
	added, err := s.World.AddPosts(acc.Username, 2, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.DB.Exec(ctx, `UPDATE post_refresh SET next_refresh_at = now()`); err != nil {
		t.Fatal(err)
	}
	if c := listVisit(t, s, acc.PK).Counters; c["posts_listed"] != int64(len(added)) || c["posts_detailed"] != 0 {
		t.Fatalf("visit: %v, want %d new posts from the list and no page", c, len(added))
	}
	readOwed(t, s, pages, 0)
	truth, _ = s.World.Truth(acc.Username, since)
	checkTruth(t, s, truth)

	// And again with every page read: no event from the list may follow the
	// page's, which has what the list doesn't show.
	if c := listVisit(t, s, acc.PK).Counters; c["posts_listed"] != 0 || c["posts_detailed"] != 0 {
		t.Fatalf("a visit after every page was read: %v, want nothing listed", c)
	}

	// content.post.v1: first what the list says, whole, its time to the
	// minute and no count; then the page's with its exact time, and last.
	last := map[string]*contentv1.Post{}
	listed := map[string]int{}
	for _, r := range s.ReadTopic(t, topics.ContentPost, 3*time.Second) {
		p := &contentv1.Post{}
		if err := proto.Unmarshal(r.Value, p); err != nil {
			t.Fatal(err)
		}
		id := p.Envelope.Id
		if p.AccountId != "ig:account:"+strconv.FormatInt(acc.PK, 10) {
			continue
		}
		if p.Envelope.Partial {
			t.Fatalf("a partial event: %v", p)
		}
		if p.Coverage.GetReason() == "list_only" {
			listed[id]++
			if last[id] != nil || p.Counts != nil || p.Text.GetText() == "" || p.PublishedAt.GetPrecision() != contentv1.TimePrecision_TIME_PRECISION_MINUTE ||
				p.Coverage.GetCommentsState() != contentv1.CommentsState_COMMENTS_STATE_NOT_READ {
				t.Fatalf("a post from the list, after %v: %v", last[id], p)
			}
		} else if l := last[id]; l != nil && (l.Text.GetText() != p.Text.GetText() || p.Envelope.Version <= l.Envelope.Version) {
			t.Errorf("%s: %q (version %d) after %q (version %d)", id, p.Text.GetText(), p.Envelope.Version, l.Text.GetText(), l.Envelope.Version)
		}
		last[id] = p
	}
	for _, pt := range truth.Posts {
		id := "ig:post:" + strconv.FormatInt(pt.PK, 10)
		if p := last[id]; p == nil || p.Coverage.GetReason() == "list_only" || listed[id] != 1 || p.Counts.GetComments().GetValue() != pt.CommentCount ||
			p.PublishedAt.GetPrecision() != contentv1.TimePrecision_TIME_PRECISION_EXACT || !p.PublishedAt.At.AsTime().Equal(pt.TakenAt.Truncate(time.Second)) {
			t.Errorf("%s: %d events from the list, then %v", id, listed[id], p)
		}
	}
}

// The platform's condition: the queue is lost with every page in it, and
// Valkey with it, and every post still gets its page in the end.
func TestListFirstLostQueue(t *testing.T) {
	sp := spec()
	sp.GatedEvery = 0
	s, pages := listFirstStack(t, sp)
	ctx := context.Background()
	acc := s.World.Profiles()[0]
	registerListFirst(t, s, acc.Username, "warm")
	posts := count(t, s, owedOpen)
	if posts == 0 {
		t.Fatal("no page owed")
	}
	s.stop("crawler")
	if _, err := s.DB.Exec(ctx, `UPDATE post_pages SET next_try_at = now()`); err != nil {
		t.Fatal(err)
	}
	if err := pages.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if n := count(t, s, `SELECT count(*) FROM post_pages WHERE tries = 1 AND job_id IS NOT NULL AND settled_at IS NULL`); n != posts {
		t.Fatalf("%d of %d pages handed out", n, posts)
	}
	adm := kadm.NewClient(s.Producer.Client())
	name, _ := topics.TaskTopic(igstaskv1.Kind_KIND_POST, igstaskv1.Lane_LANE_P2)
	name = s.Cfg.Kafka.TopicPrefix + name
	ends, err := adm.ListEndOffsets(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	queued := int64(0)
	ends.Each(func(o kadm.ListedOffset) { queued += o.Offset })
	if queued < int64(posts) {
		t.Fatalf("%d tasks queued, want the %d pages", queued, posts)
	}
	if res, err := adm.DeleteRecords(ctx, ends.Offsets()); err != nil || res.Error() != nil {
		t.Fatalf("delete the queue: %v, %v", err, res.Error())
	}
	if err := s.Redis.FlushDB(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	s.RestartCrawler(t)
	// The job they went out with is running for all anyone knows: they wait
	// for it, until the reaper closes it.
	if _, err := s.DB.Exec(ctx, `UPDATE post_pages SET next_try_at = now()`); err != nil {
		t.Fatal(err)
	}
	if err := pages.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if n := count(t, s, `SELECT count(*) FROM post_pages WHERE tries = 1 AND settled_at IS NULL`); n != posts {
		t.Fatalf("%d of %d pages wait for the lost job", n, posts)
	}
	reaper := &scheduler.Reaper{DB: s.dbs["scheduler"], Jobs: s.Jobs, Producer: s.Producer, After: time.Second}
	time.Sleep(1100 * time.Millisecond)
	if err := reaper.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	readOwed(t, s, pages, 0)
	truth, _ := s.World.Truth(acc.Username, time.Now().AddDate(-1, 0, 0))
	checkTruth(t, s, truth)
	if n := count(t, s, `SELECT count(*) FROM post_pages WHERE outcome = 'read' AND tries = 2`); n != posts {
		t.Fatalf("%d of %d pages read at the second try", n, posts)
	}
}

// A post that is gone or private when its page is opened ends as that. One
// behind the login wall stays owed, for longer after each look, and is read
// once its page opens.
func TestListFirstEnds(t *testing.T) {
	s, pages := listFirstStack(t, spec())
	ctx := context.Background()
	acc := s.World.Profiles()[0]
	hidden, err := s.World.HideFromGrid(acc.Username, 1)
	if err != nil {
		t.Fatal(err)
	}
	registerListFirst(t, s, acc.Username, "warm")
	// Only the reels tab shows this one, without its text: that is unknown.
	unknown := map[int64]bool{}
	for _, r := range s.ReadTopic(t, topics.Post, 2*time.Second) {
		m := &igv1.Post{}
		if err := proto.Unmarshal(r.Value, m); err != nil {
			t.Fatal(err)
		}
		if m.ListOnly {
			unknown[m.MediaPk] = m.TextUnknown
		}
	}
	for pk, got := range unknown {
		if got != (pk == hidden[0].PK) {
			t.Errorf("post %d: text unknown %v", pk, got)
		}
	}
	if !unknown[hidden[0].PK] {
		t.Error("the reel out of the grid isn't stored with its text unknown")
	}
	truth, _ := s.World.Truth(acc.Username, time.Now().AddDate(-1, 0, 0))
	var open, gated []int64
	for _, pt := range truth.Posts {
		if pt.Gated {
			gated = append(gated, pt.PK)
		} else if !pt.Pinned {
			open = append(open, pt.PK)
		}
	}
	if len(gated) == 0 || len(open) < 2 {
		t.Fatalf("%d gated and %d open posts", len(gated), len(open))
	}
	gone, private := open[0], open[1]
	if err := s.World.DeletePost(gone); err != nil {
		t.Fatal(err)
	}
	if err := s.World.SetPostPage(private, fakeig.PagePrivate); err != nil {
		t.Fatal(err)
	}
	readOwed(t, s, pages, len(gated))
	for pk, want := range map[int64]string{gone: "not_found", private: "private"} {
		if got := one[string](t, s, `SELECT outcome FROM post_pages WHERE media_pk = $1`, pk); got != want {
			t.Errorf("post %d ended as %s, want %s", pk, got, want)
		}
		if n := count(t, s, `SELECT count(*) FROM posts WHERE media_pk = $1 AND status = 'unavailable' AND status_reason = $2`, pk, want); n != 1 {
			t.Errorf("post %d isn't stored as %s", pk, want)
		}
	}
	if n := count(t, s, `SELECT count(*) FROM post_pages WHERE walls = 1 AND settled_at IS NULL AND next_try_at > now() + interval '23 hours'`); n != len(gated) {
		t.Fatalf("%d of %d walled pages put off by a day", n, len(gated))
	}
	if n := count(t, s, `SELECT count(*) FROM posts WHERE media_pk = ANY($1) AND status = 'visible' AND status_reason = 'list_only'`, gated); n != len(gated) {
		t.Errorf("%d of %d walled posts still marked as known from the list", n, len(gated))
	}
	if waiting, walled, _, oldest, err := owed.Gauges(ctx, s.DB); err != nil || waiting != 0 || walled != int64(len(gated)) || oldest != 0 {
		t.Errorf("gauges: %d waiting for %s, %d walled, %v", waiting, oldest, walled, err)
	}
	if c, err := owed.Count(ctx, s.DB); err != nil || c.Walled != int64(len(gated)) || c.Waiting != 0 || c.Gone != 1 || c.Private != 1 {
		t.Errorf("count: %+v, %v", c, err)
	}
	for _, pk := range gated {
		s.World.Post(pk).Gated = false
	}
	if _, err := s.DB.Exec(ctx, `UPDATE post_pages SET walls = 0 WHERE settled_at IS NULL`); err != nil {
		t.Fatal(err)
	}
	readOwed(t, s, pages, 0)
	if n := count(t, s, `SELECT count(*) FROM posts WHERE media_pk = ANY($1) AND status = 'visible' AND status_reason IS NULL AND comment_count IS NOT NULL`, gated); n != len(gated) {
		t.Errorf("%d of %d posts read once their pages opened", n, len(gated))
	}
}

// The owner, 2 January 2027: with ig.list_first.pictures the small picture
// that the list shows of a photo or carousel comes with the post, without its
// page. The page's own follow a day later as ever, under their own ids. A
// reel, a video and a hot account have none.
func TestListFirstPictures(t *testing.T) {
	sp := spec()
	sp.GatedEvery = 0
	s, pages := listFirstStack(t, sp, func(c *config.Config) { c.IG.ListFirst.Pictures, c.IG.Limits.IncludeMedia = true, true })
	s.StartNormalizer(t)
	s.StartMedia(t)
	acc, hot := s.World.Profiles()[0], s.World.Profiles()[1]
	truth, _ := s.World.Truth(acc.Username, time.Now().AddDate(-1, 0, 0))
	c := registerListFirst(t, s, acc.Username, "warm").Counters
	posts := count(t, s, `SELECT count(*) FROM posts WHERE owner_pk = $1 AND media_type <> 2 AND status_reason = 'list_only'`, acc.PK)
	if posts == 0 || posts >= len(truth.Posts) {
		t.Fatalf("%d of %d posts are photos or carousels: the test needs both kinds", posts, len(truth.Posts))
	}
	if c["posts_detailed"] != 0 || c["media_queued"] != int64(posts) {
		t.Fatalf("first read: %v, want %d pictures and no page", c, posts)
	}
	settled := func(what, q string, want int) {
		t.Helper()
		for deadline := time.Now().Add(time.Minute); ; time.Sleep(200 * time.Millisecond) {
			n := count(t, s, q, acc.PK)
			if n == want {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s: %d, want %d", what, n, want)
			}
		}
	}
	const listed = `SELECT count(*) FROM media m JOIN posts p USING (media_pk) WHERE m.user_pk = $1 AND m.variant = 'list' AND m.status = 'ready'
		AND m.kind = 'photo' AND p.media_type <> 2`
	settled("pictures from the list", listed, posts)
	if n := count(t, s, `SELECT count(*) FROM media WHERE user_pk = $1 AND owner_type = 'post' AND variant <> 'list'`, acc.PK); n != 0 {
		t.Fatalf("%d other files before a page was read", n)
	}
	if c := listVisit(t, s, acc.PK).Counters; c["media_queued"] != 0 {
		t.Fatalf("the next visit took the pictures again: %v", c)
	}
	if registerListFirst(t, s, hot.Username, "hot"); count(t, s, `SELECT count(*) FROM media WHERE user_pk = $1 AND variant = 'list'`, hot.PK) != 0 {
		t.Fatal("a hot account has pictures from its list")
	}

	readOwed(t, s, pages, 0)
	checkTruth(t, s, truth)
	// A post's two pictures share Instagram's number.
	settled("posts with the page's picture too", `SELECT count(DISTINCT p.media_pk) FROM media p JOIN media l USING (source_media_id)
		WHERE p.user_pk = $1 AND l.variant = 'list' AND l.status = 'ready' AND p.status = 'ready' AND p.media_id <> l.media_id
			AND p.variant = 'original' AND p.parent_media_pk IS NULL`, posts)
	settled("pictures from the list after the pages", listed, posts)

	opt, seen := conformance.Options{Production: true}, 0
	for _, r := range s.ReadTopic(t, topics.ContentMedia, 3*time.Second) {
		var m contentv1.Media
		if err := proto.Unmarshal(r.Value, &m); err != nil {
			t.Fatal(err)
		}
		if m.Variant != "list" {
			continue
		}
		seen++
		if err := conformance.Media(&m, opt); err != nil {
			t.Errorf("%s: %v", m.Envelope.GetId(), err)
		}
	}
	if seen == 0 {
		t.Error("no picture of a list on content.media.v1")
	}
}
