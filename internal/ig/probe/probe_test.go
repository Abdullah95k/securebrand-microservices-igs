package probe_test

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/abdullah95k/securebrand-microservices-igs/internal/fakeig"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/igtest"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/probe"
)

func run(t *testing.T, f fakeig.Faults, extra ...string) (probe.Report, *igtest.Env) {
	return runImages(t, f, "", extra...)
}

func runImages(t *testing.T, f fakeig.Faults, imageDir string, extra ...string) (probe.Report, *igtest.Env) {
	t.Helper()
	env := igtest.New(t, igtest.Options{Faults: f})
	var names []string
	for _, p := range env.World.Profiles() {
		names = append(names, p.Username)
	}
	names = append(names, extra...)
	rep := probe.Run(context.Background(), probe.Options{BaseURL: env.HTTP.URL, Profiles: names, Tier: "direct",
		MaxGridPages: 10, Pool: env.Pool, Loader: env.Loader, GQL: env.GQL, Fingerprint: "chrome_146", Version: "test", ImageDir: imageDir})
	return rep, env
}

// No faults: every question gets its "works" answer, and the report holds
// what fakeig served: profile details, every post, the newest post's first
// comments and the profile picture.
func TestProbeAgainstFakeig(t *testing.T) {
	dir := t.TempDir()
	rep, env := runImages(t, fakeig.Faults{}, filepath.Join(dir, "images"), "no_such_profile")
	s := rep.Summary
	n := len(env.World.Profiles())
	posts := len(env.World.Profiles()[0].Posts)
	if s.Profiles != n+1 || s.Bootstrapped != n || s.GridEnds != n || s.PagedPast24 != n || s.MaxPosts != posts {
		t.Fatalf("summary %+v", s)
	}
	if s.CursorPortable != n || s.CursorNotPortable != 0 || s.GridByPKWorks != n || s.GridByPKFails != 0 {
		t.Fatalf("U5/U9: %+v", s)
	}
	if s.CSRFCookie != n || s.Cookies["csrftoken"] != n || s.Cookies["mid"] != n || s.Cookies["ig_did"] != n {
		t.Fatalf("U8: %+v", s)
	}
	if s.QueriesWithoutClientState["ok"] == 0 || len(s.QueriesWithoutClientState) != 1 {
		t.Fatalf("U3: %v", s.QueriesWithoutClientState)
	}
	for _, k := range []string{"lsd", "csrf_token", "app_id", "jazoest"} {
		if s.TokensFound[k] != n {
			t.Errorf("token %s found %d times", k, s.TokensFound[k])
		}
	}
	for i, p := range rep.Profiles[:n] {
		want := env.World.Profiles()[i]
		if p.CommentsRead == nil || p.CommentsRead.Class != "ok" || p.Highlights == nil || p.Highlights.Items == 0 || p.Grid.Posts != posts {
			t.Fatalf("profile %d: %+v", p.Index, p)
		}
		d := p.Data
		if p.Username != want.Username || p.URL != env.HTTP.URL+"/"+want.Username+"/" || d == nil ||
			d.FullName != want.FullName || d.Followers != want.Followers || d.PK != strconv.FormatInt(want.PK, 10) ||
			d.Verified != want.Verified || len(d.BioLinks) != 1 || len(d.Highlights) != len(want.Highlights) || d.Highlights[0].Items == 0 {
			t.Fatalf("profile %d data: %+v", p.Index, d)
		}
		if len(p.Posts) != len(want.Posts) || p.Posts[0].Shortcode != want.Posts[0].Code || p.Posts[0].Caption != want.Posts[0].Caption ||
			!strings.HasSuffix(p.Posts[0].URL, "/"+want.Posts[0].Code+"/") || p.Posts[0].MediaType == "" || p.Posts[0].ThumbnailURL == "" {
			t.Fatalf("profile %d posts: %d, first %+v", p.Index, len(p.Posts), p.Posts[0])
		}
		// Each step keeps its own outcome (they once shared one variable).
		if p.GridFirst.Items != fakeig.GridPageSize || !p.GridFirst.HasNext || p.GridByPK.Items != fakeig.GridPageSize ||
			p.CommentsRead.Items != len(p.Comments) || p.Highlights.Items != d.Highlights[0].Items || p.Profile.Items != 0 {
			t.Fatalf("profile %d steps: first %+v, by pk %+v, comments %+v, highlights %+v, profile %+v",
				p.Index, p.GridFirst, p.GridByPK, p.CommentsRead, p.Highlights, p.Profile)
		}
		newest := want.Posts[0]
		np := p.NewestPost
		if np == nil || np.Class != "ok" || np.CommentsEmbedded != min(len(newest.Comments), fakeig.CommentPageSize) ||
			np.LikeCount == nil || *np.LikeCount != newest.Likes || !np.TakenAt.Equal(newest.TakenAt) ||
			np.CommentCount == nil || *np.CommentCount != int64(len(newest.Comments)) {
			t.Fatalf("profile %d newest post page: %+v", p.Index, np)
		}
		if len(p.CommentsRead.Errors) != 0 {
			t.Fatalf("profile %d comments errors: %v", p.Index, p.CommentsRead.Errors)
		}
		if len(p.Comments) != min(len(newest.Comments), fakeig.CommentPageSize) {
			t.Fatalf("profile %d comments: %d of %d", p.Index, len(p.Comments), len(newest.Comments))
		}
		if len(p.Comments) > 0 && (p.Comments[0].Text != newest.Comments[0].Text || p.Comments[0].Username != newest.Comments[0].Username ||
			p.Comments[0].PostShortcode != newest.Code || !p.Comments[0].CreatedAt.Equal(newest.Comments[0].CreatedAt)) {
			t.Fatalf("profile %d first comment: %+v", p.Index, p.Comments[0])
		}
		if b, err := os.ReadFile(filepath.Join(dir, d.ProfilePicFile)); err != nil || len(b) == 0 || d.ProfilePicFile != filepath.Join("images", want.Username+".jpg") {
			t.Fatalf("profile %d picture %q: %v", p.Index, d.ProfilePicFile, err)
		}
	}
	// The unknown profile's page is a 404 and its profile query finds no
	// user; it is reported by its line number only.
	if last := rep.Profiles[n]; last.Index != n+1 || last.Bootstrap.Class == "ok" || last.Profile == nil ||
		last.Profile.Reason != "no user in the response" || last.Grid != nil {
		t.Fatalf("unknown profile: %+v", last)
	}
	if s.Requests["page"].N != n+1 || s.Requests["grid"].N == 0 || s.Requests["grid"].MeanBytes == 0 {
		t.Fatalf("costs %+v", s.Requests)
	}
	// The files: the report, three spreadsheets and the bundle, all 0600.
	if err := probe.Write(dir, rep); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(filepath.Join(dir, "report.json"))
	var back probe.Report
	if err != nil || json.Unmarshal(b, &back) != nil || len(back.Profiles) != n+1 {
		t.Fatalf("report.json: %v", err)
	}
	for name, rows := range map[string]int{"profiles.csv": n + 2, "posts.csv": n*posts + 1} {
		f, err := os.Open(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		recs, err := csv.NewReader(f).ReadAll()
		_ = f.Close()
		if err != nil || len(recs) != rows {
			t.Fatalf("%s: %d rows, want %d (%v)", name, len(recs), rows, err)
		}
		if fi, _ := os.Stat(filepath.Join(dir, name)); fi.Mode().Perm() != 0o600 {
			t.Fatalf("%s mode %v", name, fi.Mode().Perm())
		}
	}
	bundle, err := probe.Bundle(dir)
	if fi, serr := os.Stat(bundle); err != nil || serr != nil || fi.Size() == 0 || fi.Mode().Perm() != 0o600 {
		t.Fatalf("bundle %s: %v %v", bundle, err, serr)
	}
}

// Each fault shows in its question's answer.
func TestProbeFindsTheWalls(t *testing.T) {
	t.Run("grid wall at 24 (U1)", func(t *testing.T) {
		rep, env := run(t, fakeig.Faults{GridWallAfter: 24})
		n := len(env.World.Profiles())
		s := rep.Summary
		if s.GridWalls["login_wall"] != n || s.PagedPast24 != 0 || s.MaxPosts != 24 || len(s.WalledAtPosts) != n || s.WalledAtPosts[0] != 24 {
			t.Fatalf("summary %+v", s)
		}
	})
	t.Run("cursor bound to its identity (U5)", func(t *testing.T) {
		rep, env := run(t, fakeig.Faults{CursorBound: true})
		if s := rep.Summary; s.CursorNotPortable != len(env.World.Profiles()) || s.CursorPortable != 0 || s.GridEnds != len(env.World.Profiles()) {
			t.Fatalf("summary %+v", s)
		}
	})
	t.Run("no grid by pk alone (U9)", func(t *testing.T) {
		rep, env := run(t, fakeig.Faults{NoPKGrid: true})
		if s := rep.Summary; s.GridByPKFails != len(env.World.Profiles()) || s.GridByPKWorks != 0 {
			t.Fatalf("summary %+v", s)
		}
	})
	t.Run("client state required (U3)", func(t *testing.T) {
		rep, _ := run(t, fakeig.Faults{RequireClientState: true})
		if s := rep.Summary; s.QueriesWithoutClientState["ok"] != 0 || s.QueriesWithoutClientState["soft_error"] == 0 {
			t.Fatalf("summary %+v", s.QueriesWithoutClientState)
		}
	})
	t.Run("grid depth cap", func(t *testing.T) {
		env := igtest.New(t, igtest.Options{Spec: fakeig.Spec{Seed: 2, Profiles: 1, PostsPerProfile: 100, MaxComments: 3, Highlights: 0}})
		rep := probe.Run(context.Background(), probe.Options{BaseURL: env.HTTP.URL, Profiles: []string{env.World.Profiles()[0].Username},
			Tier: "direct", MaxGridPages: 3, Pool: env.Pool, Loader: env.Loader, GQL: env.GQL})
		if g := rep.Profiles[0].Grid; g.Stop != "cap" || g.Posts != 48 || !rep.Profiles[0].NoHighlights {
			t.Fatalf("grid %+v", g)
		}
	})
}

// A grid streamed in parts, as Relay sends a connection (edges in their own
// parts, the real page_info deferred), is read whole: every post, the walk
// to the end, the other identity's cursor and the grid by pk. The raw
// answers and the first pages' HTML are saved.
func TestProbeReadsAStreamedGrid(t *testing.T) {
	env := igtest.New(t, igtest.Options{Faults: fakeig.Faults{StreamGrid: true}})
	var names []string
	for _, p := range env.World.Profiles() {
		names = append(names, p.Username)
	}
	raw := filepath.Join(t.TempDir(), "raw")
	rep := probe.Run(context.Background(), probe.Options{BaseURL: env.HTTP.URL, Profiles: names, Tier: "direct",
		MaxGridPages: 10, Pool: env.Pool, Loader: env.Loader, GQL: env.GQL, RawDir: raw, RawPages: 2})
	n := len(names)
	posts := len(env.World.Profiles()[0].Posts)
	s := rep.Summary
	if s.GridEnds != n || s.MaxPosts != posts || s.PagedPast24 != n || s.CursorPortable != n || s.GridByPKWorks != n {
		t.Fatalf("summary %+v", s)
	}
	for _, p := range rep.Profiles {
		if len(p.Posts) != posts || p.GridFirst.Items != fakeig.GridPageSize || !p.GridFirst.HasNext {
			t.Fatalf("profile %d: %d posts, first page %+v", p.Index, len(p.Posts), p.GridFirst)
		}
	}
	first := filepath.Join(raw, "001-"+names[0])
	for _, pattern := range []string{"page.html", "*-profile-ok.json", "*-grid_first-ok.json", "*-grid-ok.json", "*-comments-ok.json"} {
		if m, _ := filepath.Glob(filepath.Join(first, pattern)); len(m) == 0 {
			t.Errorf("no %s in %s", pattern, first)
		}
	}
	if m, _ := filepath.Glob(filepath.Join(raw, "003-*", "page.html")); len(m) != 0 {
		t.Error("page HTML saved past RawPages")
	}
	// One grid page per profile is enough to check the shape; failures and
	// empty pages would be kept too.
	if m, _ := filepath.Glob(filepath.Join(first, "*-grid-ok.json")); len(m) != 1 {
		t.Errorf("grid pages saved: %v", m)
	}
}

// A post's time comes from its pk, and MaxAge stops the walk at the
// backfill window.
func TestProbePostedAtAndAgeLimit(t *testing.T) {
	env := igtest.New(t, igtest.Options{Spec: fakeig.Spec{Seed: 3, Profiles: 1, PostsPerProfile: 60, MaxComments: 2, PostSpacing: 24 * time.Hour}})
	p := env.World.Profiles()[0]
	now := func() time.Time { return fakeig.Epoch.Add(time.Hour) }
	rep := probe.Run(context.Background(), probe.Options{BaseURL: env.HTTP.URL, Profiles: []string{p.Username}, Tier: "direct",
		MaxGridPages: 20, MaxAge: 20 * 24 * time.Hour, Now: now, Pool: env.Pool, Loader: env.Loader, GQL: env.GQL})
	got := rep.Profiles[0]
	// Posts a day apart, 12 a page: the second page (days 12-23) reaches
	// past the 20-day window, so the walk stops after 24 posts.
	if got.Grid.Stop != "age" || len(got.Posts) != 24 || rep.Summary.GridAgeStops != 1 {
		t.Fatalf("grid %+v, %d posts", got.Grid, len(got.Posts))
	}
	for i, x := range got.Posts {
		if d := x.PostedAt.Sub(p.Posts[i].TakenAt); d < -time.Minute || d > time.Minute {
			t.Fatalf("post %d posted %s, taken %s", i, x.PostedAt, p.Posts[i].TakenAt)
		}
	}
	if !got.Grid.Oldest.Equal(got.Posts[23].PostedAt) {
		t.Fatalf("oldest %s", got.Grid.Oldest)
	}
	if probe.PostedAt("not-a-pk").IsZero() != true || probe.PostedAt("12").IsZero() != true {
		t.Fatal("implausible pks must give no time")
	}
}

// A long walk reports progress every 10 pages, and stopping the run
// (Ctrl-C) mid-walk is recorded as a stop, not a wall: the profile is
// marked partial and counts for no question.
func TestProbeProgressAndStop(t *testing.T) {
	env := igtest.New(t, igtest.Options{Spec: fakeig.Spec{Seed: 4, Profiles: 2, PostsPerProfile: 200, MaxComments: 2, PostSpacing: time.Hour}})
	var names []string
	for _, p := range env.World.Profiles() {
		names = append(names, p.Username)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var lines []string
	rep := probe.Run(ctx, probe.Options{BaseURL: env.HTTP.URL, Profiles: names, Tier: "direct", MaxGridPages: 100,
		Pool: env.Pool, Loader: env.Loader, GQL: env.GQL, Progress: func(line string) {
			lines = append(lines, line)
			if strings.Contains(line, "posts so far") {
				cancel() // the operator presses Ctrl-C after the first progress line
			}
		}})
	if len(lines) != 2 || !strings.Contains(lines[0], names[0]+": 132 posts so far, back to ") ||
		!strings.Contains(lines[1], "profile 1/2 "+names[0]+": stopped (Ctrl-C) after 132 posts") {
		t.Fatalf("progress %q", lines)
	}
	s := rep.Summary
	if len(rep.Profiles) != 1 || !s.StoppedEarly || !rep.Profiles[0].Stopped || s.Profiles != 1 {
		t.Fatalf("profiles %d, summary %+v", len(rep.Profiles), s)
	}
	g := rep.Profiles[0].Grid
	if g.Stop != "stopped" || g.Failed != nil || len(s.GridWalls) != 0 || len(s.WalledAtPosts) != 0 || s.GridByPKFails != 0 || s.GridByPKWorks != 0 {
		t.Fatalf("grid %+v, summary %+v", g, s)
	}
	if len(rep.Profiles[0].Posts) != 132 || rep.Profiles[0].GridByPK != nil || s.QueriesWithoutClientState["transport"] != 0 {
		t.Fatalf("profile %+v", rep.Profiles[0])
	}
}

// More comments per profile (the newest posts, several pages each) match
// fakeig's ground truth; a run can start at a later line, keeping line
// numbers; the progress lines carry running totals; and the CSVs are
// current after each profile.
func TestProbeCommentsStartAtAndSaver(t *testing.T) {
	env := igtest.New(t, igtest.Options{Spec: fakeig.Spec{Seed: 5, Profiles: 3, PostsPerProfile: 30, MaxComments: 35, PostSpacing: time.Hour}})
	var names []string
	for _, p := range env.World.Profiles() {
		names = append(names, p.Username)
	}
	dir := t.TempDir()
	saver, err := probe.NewSaver(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = saver.Close() }()
	var lines []string
	var commentRowsSeen []int // comments.csv data rows after each profile
	rep := probe.Run(context.Background(), probe.Options{BaseURL: env.HTTP.URL, Profiles: names, Tier: "direct", MaxGridPages: 10,
		Pool: env.Pool, Loader: env.Loader, GQL: env.GQL, StartAt: 2, CommentPosts: 3, CommentPages: 2,
		Progress: func(line string) { lines = append(lines, line) },
		OnProfile: func(p probe.Profile) {
			if err := saver.Add(p); err != nil {
				t.Fatal(err)
			}
			commentRowsSeen = append(commentRowsSeen, len(readCSV(t, filepath.Join(dir, "comments.csv")))-1)
		}})
	if len(rep.Profiles) != 2 || rep.Profiles[0].Index != 2 || rep.Profiles[1].Index != 3 || rep.StartAt != 2 {
		t.Fatalf("profiles %d, first index %d, start_at %d", len(rep.Profiles), rep.Profiles[0].Index, rep.StartAt)
	}
	posts, comments := 0, 0
	for i, p := range rep.Profiles {
		want := env.World.Profiles()[i+1]
		n := 0
		for _, post := range want.Posts[:3] {
			n += min(len(post.Comments), 2*10)
		}
		if len(p.Comments) != n {
			t.Fatalf("profile %d: %d comments, want %d", p.Index, len(p.Comments), n)
		}
		if n > 0 && p.Comments[0].PostShortcode != want.Posts[0].Code && len(want.Posts[0].Comments) > 0 {
			t.Fatalf("profile %d: first comment on %s", p.Index, p.Comments[0].PostShortcode)
		}
		posts, comments = posts+len(p.Posts), comments+len(p.Comments)
		if commentRowsSeen[i] != comments {
			t.Fatalf("after profile %d, comments.csv has %d rows, want %d", p.Index, commentRowsSeen[i], comments)
		}
	}
	if s := rep.Summary; s.Posts != posts || s.Comments != comments || comments == 0 {
		t.Fatalf("summary posts %d comments %d, counted %d and %d", s.Posts, s.Comments, posts, comments)
	}
	if len(lines) != 2 || !strings.HasPrefix(lines[1], "profile 3/3 "+names[2]+": ") ||
		!strings.HasSuffix(lines[1], "; so far "+strconv.Itoa(posts)+" posts, "+strconv.Itoa(comments)+" comments") {
		t.Fatalf("progress %q", lines)
	}
	if got := len(readCSV(t, filepath.Join(dir, "posts.csv"))) - 1; got != posts {
		t.Fatalf("posts.csv has %d rows, want %d", got, posts)
	}
}

func readCSV(t *testing.T, path string) [][]string {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	rows, err := csv.NewReader(f).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	return rows
}

// Reading profiles in parallel gives the same report as one at a time:
// the same profiles in line order, the same posts and comments, and the
// same answers, from several identities at once.
func TestProbeParallel(t *testing.T) {
	spec := fakeig.Spec{Seed: 6, Profiles: 6, PostsPerProfile: 50, MaxComments: 15, Highlights: 1, PostSpacing: time.Hour}
	runWith := func(parallel int) probe.Report {
		env := igtest.New(t, igtest.Options{Spec: spec})
		var names []string
		for _, p := range env.World.Profiles() {
			names = append(names, p.Username)
		}
		var lines []string
		rep := probe.Run(context.Background(), probe.Options{BaseURL: env.HTTP.URL, Profiles: names, Tier: "direct", MaxGridPages: 10,
			Pool: env.Pool, Loader: env.Loader, GQL: env.GQL, CommentPosts: 2, Parallel: parallel,
			Progress: func(line string) { lines = append(lines, line) }})
		if len(lines) != len(names) {
			t.Fatalf("parallel %d: %d progress lines", parallel, len(lines))
		}
		return rep
	}
	one, many := runWith(1), runWith(3)
	if many.Parallel != 3 || one.Parallel != 0 {
		t.Fatalf("parallel recorded as %d and %d", one.Parallel, many.Parallel)
	}
	ids := map[string]bool{}
	for i, p := range many.Profiles {
		q := one.Profiles[i]
		if p.Index != i+1 || p.Username != q.Username || len(p.Posts) != len(q.Posts) || len(p.Comments) != len(q.Comments) ||
			p.Grid.Stop != q.Grid.Stop || p.Highlights == nil || p.Highlights.Items != q.Highlights.Items {
			t.Fatalf("profile %d differs: %d/%d posts, %d/%d comments", i+1, len(p.Posts), len(q.Posts), len(p.Comments), len(q.Comments))
		}
		ids[p.Identity] = true
	}
	if len(ids) < 2 {
		t.Fatalf("one identity read every profile: %v", ids)
	}
	a, b := one.Summary, many.Summary
	// Request counts must match; latency differs, and sizes by a byte or
	// so (each identity's cookies and tokens have their own lengths).
	for k, c := range a.Requests {
		d := b.Requests[k]
		if d.N != c.N || d.MeanBytes < c.MeanBytes*98/100 || d.MeanBytes > c.MeanBytes*102/100 {
			t.Fatalf("requests %s: %+v vs %+v", k, c, d)
		}
	}
	strip := func(s probe.Summary) probe.Summary {
		s.Requests, s.CommentMs = nil, 0 // timings
		return s
	}
	ja, _ := json.Marshal(strip(a))
	jb, _ := json.Marshal(strip(b))
	if string(ja) != string(jb) {
		t.Fatalf("summaries differ:\none:  %s\nmany: %s", ja, jb)
	}
}

// Stopping a parallel run leaves several profiles partial; ContinueAt is
// the first line not read completely, and no stop counts as a wall.
func TestProbeParallelStop(t *testing.T) {
	env := igtest.New(t, igtest.Options{Spec: fakeig.Spec{Seed: 7, Profiles: 6, PostsPerProfile: 200, MaxComments: 2, PostSpacing: time.Hour}})
	var names []string
	for _, p := range env.World.Profiles() {
		names = append(names, p.Username)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rep := probe.Run(ctx, probe.Options{BaseURL: env.HTTP.URL, Profiles: names, Tier: "direct", MaxGridPages: 100,
		Pool: env.Pool, Loader: env.Loader, GQL: env.GQL, Parallel: 3, Progress: func(line string) {
			if strings.Contains(line, "posts so far") {
				cancel()
			}
		}})
	s := rep.Summary
	if !s.StoppedEarly || len(s.GridWalls) != 0 || len(rep.Profiles) == 0 || len(rep.Profiles) > 3 {
		t.Fatalf("profiles %d, summary %+v", len(rep.Profiles), s)
	}
	want := 0
	for i := 1; i <= len(names) && want == 0; i++ {
		read := false
		for _, p := range rep.Profiles {
			if p.Index == i && !p.Stopped {
				read = true
			}
		}
		if !read {
			want = i
		}
	}
	if rep.ContinueAt != want || want == 0 {
		t.Fatalf("continue at %d, want %d", rep.ContinueAt, want)
	}
}

// A page load that gets the login redirect is retried on another identity
// (exits flagged for page loads), up to PageLoadTries identities.
func TestProbeRetriesWalledPageLoads(t *testing.T) {
	env := igtest.New(t, igtest.Options{Spec: fakeig.Spec{Seed: 8, Profiles: 3, PostsPerProfile: 20, MaxComments: 3, PostSpacing: time.Hour},
		Faults: fakeig.Faults{PageWallFirst: 5}})
	var names []string
	for _, p := range env.World.Profiles() {
		names = append(names, p.Username)
	}
	rep := probe.Run(context.Background(), probe.Options{BaseURL: env.HTTP.URL, Profiles: names, Tier: "direct", MaxGridPages: 10,
		Pool: env.Pool, Loader: env.Loader, GQL: env.GQL, PageLoadTries: 3})
	// Page loads 1-3 are profile 1's three tries (all walled); 4-5 walled
	// and 6 loads for profile 2; profile 3 loads at once.
	p1, p2, p3 := rep.Profiles[0], rep.Profiles[1], rep.Profiles[2]
	if p1.Bootstrap.Class != "login_wall" || p1.PageLoadWalls != 2 || p1.Grid != nil {
		t.Fatalf("profile 1: %+v, walls %d", p1.Bootstrap, p1.PageLoadWalls)
	}
	if p2.Bootstrap.Class != "ok" || p2.PageLoadWalls != 2 || len(p2.Posts) != 20 || p3.PageLoadWalls != 0 || len(p3.Posts) != 20 {
		t.Fatalf("profile 2: %+v walls %d posts %d; profile 3 walls %d posts %d", p2.Bootstrap, p2.PageLoadWalls, len(p2.Posts), p3.PageLoadWalls, len(p3.Posts))
	}
	if s := rep.Summary; s.PageLoadWalls != 4 || s.Bootstrapped != 2 || s.Requests["page"].N != 7 {
		t.Fatalf("summary: walls %d, bootstrapped %d, page loads %d", s.PageLoadWalls, s.Bootstrapped, s.Requests["page"].N)
	}
}

// Flagged exits rest: three exits in a row that send every page load to
// the login page (as three of the owner's ten ISP exits did) each cost one
// wall, then get no identities, so every profile loads; the walls show by
// exit in the summary.
func TestProbeRestsWalledExits(t *testing.T) {
	bad := []string{igtest.ExitName(2), igtest.ExitName(3), igtest.ExitName(4)}
	env := igtest.New(t, igtest.Options{Spec: fakeig.Spec{Seed: 12, Profiles: 9, PostsPerProfile: 15, MaxComments: 2, PostSpacing: time.Hour},
		Faults: fakeig.Faults{WallExits: bad}, Exits: 6, IdentityRequests: 4})
	var names []string
	for _, p := range env.World.Profiles() {
		names = append(names, p.Username)
	}
	var lines []string
	var mu sync.Mutex
	rep := probe.Run(context.Background(), probe.Options{BaseURL: env.HTTP.URL, Profiles: names, Tier: "isp", MaxGridPages: 10, Parallel: 3,
		Pool: env.Pool, Loader: env.Loader, GQL: env.GQL, Progress: func(s string) { mu.Lock(); lines = append(lines, s); mu.Unlock() }})
	s := rep.Summary
	if s.Bootstrapped != 9 {
		for _, p := range rep.Profiles {
			t.Logf("%s: %+v walls %d exit %s", p.Username, p.Bootstrap, p.PageLoadWalls, p.Exit)
		}
		t.Fatalf("bootstrapped %d of 9", s.Bootstrapped)
	}
	if s.ExitsRested != 3 || len(s.PageWallExits) != 3 {
		t.Fatalf("rested %d, walls by exit %v", s.ExitsRested, s.PageWallExits)
	}
	// Each of the six exits is its own bucket (a host named by port), named
	// by tier and number like every exit: never by address.
	badBuckets := []string{"isp/b2", "isp/b3", "isp/b4"}
	for _, b := range badBuckets {
		if n := s.PageWallExits[b]; n != 1 {
			t.Fatalf("exit %s walled %d times, want once (then it rests): %v", b, n, s.PageWallExits)
		}
	}
	for _, p := range rep.Profiles {
		if slices.Contains(badBuckets, p.Exit) {
			t.Fatalf("%s was read through a flagged exit %s", p.Username, p.Exit)
		}
		if strings.Contains(p.Exit, ".test") {
			t.Fatalf("%s: exit %q names an address", p.Username, p.Exit)
		}
	}
	if !slices.ContainsFunc(lines, func(l string) bool { return strings.Contains(l, "resting it for 30m0s") }) {
		t.Fatalf("no rest in the progress lines: %q", lines)
	}
}

// Test 1, bigger pages: the probe asks for the page sizes given, reports the
// largest pages served, and still reads every post and comment; a server
// that caps the size (as Instagram may) shows in the report.
func TestProbePageSizes(t *testing.T) {
	spec := fakeig.Spec{Seed: 9, Profiles: 2, PostsPerProfile: 70, MaxComments: 120, PostSpacing: time.Hour}
	for _, tc := range []struct {
		name               string
		maxPage            int // fakeig's cap; 0 = none
		wantGrid, wantComm int
	}{{"served", 0, 30, 50}, {"capped", 20, 20, 20}} {
		t.Run(tc.name, func(t *testing.T) {
			env := igtest.New(t, igtest.Options{Spec: spec, Faults: fakeig.Faults{MaxPageSize: tc.maxPage}})
			var names []string
			for _, p := range env.World.Profiles() {
				names = append(names, p.Username)
			}
			rep := probe.Run(context.Background(), probe.Options{BaseURL: env.HTTP.URL, Profiles: names, Tier: "direct", MaxGridPages: 10,
				Pool: env.Pool, Loader: env.Loader, GQL: env.GQL, GridPageSize: 30, CommentPageSize: 50, CommentPosts: 3, CommentPages: 100})
			s := rep.Summary
			if s.GridMaxPage != tc.wantGrid || s.CommentMaxPage != tc.wantComm {
				t.Fatalf("largest pages: grid %d, comments %d", s.GridMaxPage, s.CommentMaxPage)
			}
			for i, p := range rep.Profiles {
				want := env.World.Profiles()[i]
				n := 0
				for _, post := range want.Posts[:3] {
					n += len(post.Comments)
				}
				if len(p.Posts) != 70 || len(p.Comments) != n {
					t.Fatalf("profile %d: %d posts, %d comments, want 70 and %d", p.Index, len(p.Posts), len(p.Comments), n)
				}
			}
		})
	}
}

// Test 2, faster comments: comment requests run at CommentRPS while
// everything else keeps RPS.
func TestProbeCommentRPS(t *testing.T) {
	env := igtest.New(t, igtest.Options{Spec: fakeig.Spec{Seed: 10, Profiles: 1, PostsPerProfile: 12, MaxComments: 60, PostSpacing: time.Hour}})
	p := env.World.Profiles()[0]
	want := 0
	for _, post := range p.Posts[:4] {
		want += max(1, (len(post.Comments)+9)/10)
	}
	start := time.Now()
	rep := probe.Run(context.Background(), probe.Options{BaseURL: env.HTTP.URL, Profiles: []string{p.Username}, Tier: "direct",
		Pool: env.Pool, Loader: env.Loader, GQL: env.GQL, CommentPosts: 4, CommentPages: 10, RPS: 4, CommentRPS: 1000})
	took := time.Since(start)
	s := rep.Summary
	if s.CommentRequests < want || s.CommentAnswers["ok"] != s.CommentRequests {
		t.Fatalf("comment requests %d (want at least %d), answers %v", s.CommentRequests, want, s.CommentAnswers)
	}
	// About 5 other requests at 4 a second take a second; the comment
	// requests, at 4 a second, would add as many quarter seconds.
	if took < 750*time.Millisecond || took > time.Second+time.Duration(s.CommentRequests)*250*time.Millisecond/2 {
		t.Fatalf("took %s for %d comment requests", took, s.CommentRequests)
	}
}

// Test 3, hopping: comment requests go through CommentHop identities in
// turn and read the same comments; when a cursor is bound to the identity
// that got it (fakeig's CursorBound), the later pages fail, and the report
// shows it.
func TestProbeCommentHop(t *testing.T) {
	spec := fakeig.Spec{Seed: 11, Profiles: 2, PostsPerProfile: 15, MaxComments: 45, PostSpacing: time.Hour}
	run := func(f fakeig.Faults) (probe.Report, *igtest.Env) {
		env := igtest.New(t, igtest.Options{Spec: spec, Faults: f})
		var names []string
		for _, p := range env.World.Profiles() {
			names = append(names, p.Username)
		}
		return probe.Run(context.Background(), probe.Options{BaseURL: env.HTTP.URL, Profiles: names, Tier: "direct", MaxGridPages: 5,
			Pool: env.Pool, Loader: env.Loader, GQL: env.GQL, CommentPosts: 3, CommentPages: 10, CommentHop: 3}), env
	}
	rep, env := run(fakeig.Faults{})
	if s := rep.Summary; s.CommentHopIdentities != 3 || s.CommentAnswers["ok"] != s.CommentRequests {
		t.Fatalf("hop identities %d, answers %v", s.CommentHopIdentities, s.CommentAnswers)
	}
	for i, p := range rep.Profiles {
		n := 0
		for _, post := range env.World.Profiles()[i].Posts[:3] {
			n += len(post.Comments)
		}
		if len(p.Comments) != n {
			t.Fatalf("profile %d: %d comments, want %d", p.Index, len(p.Comments), n)
		}
	}
	bound, _ := run(fakeig.Faults{CursorBound: true})
	if s := bound.Summary; s.CommentAnswers["ok"] == s.CommentRequests || s.Comments >= rep.Summary.Comments {
		t.Fatalf("bound cursors: answers %v, %d comments (unbound %d)", s.CommentAnswers, s.Comments, rep.Summary.Comments)
	}
}

// Post details: the newest posts by time (pinned posts, first in the grid,
// do not crowd them out) get their page read, and every field matches
// fakeig's ground truth; pinned posts are inferred; posts.csv carries the
// new columns.
func TestProbePostDetailsAndPinned(t *testing.T) {
	env := igtest.New(t, igtest.Options{Spec: fakeig.Spec{Seed: 12, Profiles: 1, PostsPerProfile: 30, MaxComments: 3, PostSpacing: time.Hour, Pinned: 2}})
	p := env.World.Profiles()[0]
	dir := t.TempDir()
	rep := probe.Run(context.Background(), probe.Options{BaseURL: env.HTTP.URL, Profiles: []string{p.Username}, Tier: "direct",
		Pool: env.Pool, Loader: env.Loader, GQL: env.GQL, PostDetails: 3})
	got := rep.Profiles[0]
	if len(got.Posts) != 30 || !got.Posts[0].Pinned || !got.Posts[1].Pinned || got.Posts[2].Pinned || rep.Summary.PinnedPosts != 2 {
		t.Fatalf("pinned: %v %v %v, summary %d", got.Posts[0].Pinned, got.Posts[1].Pinned, got.Posts[2].Pinned, rep.Summary.PinnedPosts)
	}
	byCode := map[string]*fakeig.Post{}
	for _, x := range p.Posts {
		byCode[x.Code] = x
	}
	detailed := 0
	for _, x := range got.Posts {
		if x.Details == nil {
			continue
		}
		detailed++
		w := byCode[x.Shortcode]
		d := x.Details
		// The two pinned posts (4 and 8 hours old) come first in the grid;
		// by time the 3 newest are the next three.
		if x.Pinned || w.TakenAt.Before(p.Posts[2].TakenAt) {
			t.Fatalf("details for %s, not among the 3 newest", x.Shortcode)
		}
		if d.Class != "ok" || d.Likes == nil || *d.Likes != w.Likes || d.Comments == nil || *d.Comments != int64(len(w.Comments)) ||
			!d.TakenAt.Equal(w.TakenAt) || d.CaptionEdited != w.Edited || strings.Join(d.Tagged, ",") != strings.Join(w.Tagged, ",") ||
			strings.Join(d.Coauthors, ",") != strings.Join(w.Coauthors, ",") || d.Location != w.Location ||
			strings.Join(d.Topics, ",") != strings.Join(w.Topics, ",") || d.DurationS != w.DurationS || d.AILabel != w.AILabel ||
			d.CarouselCount != w.CarouselCount || d.Width != 1080 || d.Height != 1350 || d.ImageURL == "" {
			t.Fatalf("details of %s: %+v, want %+v", x.Shortcode, d, w)
		}
		if w.MediaType == 2 && (d.Music != "Original audio - "+p.Username || d.VideoURL == "" || !d.HasAudio) {
			t.Fatalf("video details of %s: %+v", x.Shortcode, d)
		}
	}
	if detailed != 3 || rep.Summary.PostDetails != 3 || got.NewestPost == nil || !strings.HasSuffix(got.NewestPost.URL, "/"+p.Posts[0].Code+"/") {
		t.Fatalf("detailed %d (summary %d), newest page %+v", detailed, rep.Summary.PostDetails, got.NewestPost)
	}
	if err := probe.Write(dir, rep); err != nil {
		t.Fatal(err)
	}
	rows := readCSV(t, filepath.Join(dir, "posts.csv"))
	head := strings.Join(rows[0], ",")
	if !strings.Contains(head, "pinned,details,plays,likes,comment_count,taken_at") || !strings.HasSuffix(head, "video_url,image_url") || len(rows) != 31 {
		t.Fatalf("posts.csv: %d rows, header %s", len(rows), head)
	}
	for _, r := range rows[1:] {
		if len(r) != len(rows[0]) {
			t.Fatalf("row of %d columns, header %d", len(r), len(rows[0]))
		}
	}
}

// The reels tab: every reel's view, like and comment counts, read by the
// user's id (or, when the first page needs a cursor, from the reels page's
// HTML); posts get the views; reels.csv lists every reel.
func TestProbeReels(t *testing.T) {
	spec := fakeig.Spec{Seed: 13, Profiles: 2, PostsPerProfile: 60, MaxComments: 5, PostSpacing: time.Hour}
	for _, tc := range []struct {
		name     string
		faults   fakeig.Faults
		size     int
		byID, fb int
	}{{"by id", fakeig.Faults{}, 10, 2, 0}, {"page fallback", fakeig.Faults{NoCursorReels: true}, 0, 0, 2}} {
		t.Run(tc.name, func(t *testing.T) {
			env := igtest.New(t, igtest.Options{Spec: spec, Faults: tc.faults})
			var names []string
			for _, p := range env.World.Profiles() {
				names = append(names, p.Username)
			}
			dir := t.TempDir()
			rep := probe.Run(context.Background(), probe.Options{BaseURL: env.HTTP.URL, Profiles: names, Tier: "direct", MaxGridPages: 10,
				Pool: env.Pool, Loader: env.Loader, GQL: env.GQL, ReelsPages: 50, ReelsPageSize: tc.size})
			s := rep.Summary
			if s.ReelsByIDWorks != tc.byID || s.ReelsPageFallback != tc.fb {
				t.Fatalf("first pages: by id %d, from the page %d", s.ReelsByIDWorks, s.ReelsPageFallback)
			}
			total := 0
			for i, got := range rep.Profiles {
				want := env.World.Profiles()[i].Reels()
				total += len(want)
				if len(got.Reels) != len(want) || got.ReelsStop != "end" {
					t.Fatalf("profile %d: %d reels (stop %s), want %d", got.Index, len(got.Reels), got.ReelsStop, len(want))
				}
				for k, r := range got.Reels {
					w := want[k]
					if r.Shortcode != w.Code || r.Plays == nil || *r.Plays != w.Plays || *r.Likes != w.Likes || *r.Comments != int64(len(w.Comments)) ||
						r.PostedAt.Sub(w.TakenAt).Abs() > time.Minute {
						t.Fatalf("reel %s: %+v, want plays %d likes %d", r.Shortcode, r, w.Plays, w.Likes)
					}
				}
				for _, p := range got.Posts {
					if p.MediaType == "video" && (p.Plays == nil || p.Likes == nil) {
						t.Fatalf("post %s has no views from the reels tab", p.Shortcode)
					}
				}
			}
			if s.Reels != total {
				t.Fatalf("summary reels %d, want %d", s.Reels, total)
			}
			if tc.size > 0 && s.ReelsMaxPage != tc.size {
				t.Fatalf("largest reels page %d, want %d", s.ReelsMaxPage, tc.size)
			}
			if err := probe.Write(dir, rep); err != nil {
				t.Fatal(err)
			}
			rows := readCSV(t, filepath.Join(dir, "reels.csv"))
			if len(rows) != total+1 || rows[0][4] != "plays" {
				t.Fatalf("reels.csv: %d rows, header %v", len(rows), rows[0])
			}
		})
	}
}

// The backfill window stops the reels tab as it stops the grid.
func TestProbeReelsAgeLimit(t *testing.T) {
	env := igtest.New(t, igtest.Options{Spec: fakeig.Spec{Seed: 14, Profiles: 1, PostsPerProfile: 90, MaxComments: 1, PostSpacing: 24 * time.Hour}})
	p := env.World.Profiles()[0]
	now := func() time.Time { return fakeig.Epoch.Add(time.Hour) }
	rep := probe.Run(context.Background(), probe.Options{BaseURL: env.HTTP.URL, Profiles: []string{p.Username}, Tier: "direct",
		MaxGridPages: 1, MaxAge: 30 * 24 * time.Hour, Now: now, Pool: env.Pool, Loader: env.Loader, GQL: env.GQL, ReelsPages: 100, ReelsPageSize: 5})
	got := rep.Profiles[0]
	all := p.Reels()
	if got.ReelsStop != "age" || len(got.Reels) == 0 || len(got.Reels) >= len(all) {
		t.Fatalf("stop %s, %d of %d reels", got.ReelsStop, len(got.Reels), len(all))
	}
	// Every page but the last is within the window; the last crosses it.
	cut := now().Add(-30 * 24 * time.Hour)
	for _, r := range got.Reels[:len(got.Reels)-5] {
		if r.PostedAt.Before(cut) {
			t.Fatalf("read a page past the window: %s", r.PostedAt)
		}
	}
	if !got.Reels[len(got.Reels)-1].PostedAt.Before(cut) {
		t.Fatalf("stopped before the window: last reel %s", got.Reels[len(got.Reels)-1].PostedAt)
	}
}
