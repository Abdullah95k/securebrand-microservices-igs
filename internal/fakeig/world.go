// Package fakeig is a synthetic logged-out Instagram for tests: profile and
// post pages carrying tokens and cookies, and the five GraphQL operations of
// the owner's recordings (docs/instagram/har-findings-2026-10-30.md), with
// faults that model the open questions (U1 grid depth, U3 client-state
// fields, U5 identity-bound cursors) and the walls. Response shapes follow
// the findings' field lists; everything else about them is a stand-in. All
// data is generated: no real account, name or text.
package fakeig

import (
	"fmt"
	"hash/fnv"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Spec sizes a world.
type Spec struct {
	Seed            uint64
	Profiles        int
	PostsPerProfile int
	MaxComments     int // per post, uniform in [0, MaxComments]
	Highlights      int // per profile
	PostSpacing     time.Duration
	// Pinned older posts per profile, shown first in the grid as on
	// Instagram (up to 3).
	Pinned int
	// GatedEvery gates every Nth post (from the 2nd): its page draws a
	// login wall in place of the post, as for age-restricted posts.
	GatedEvery int
	// HiddenLikesEvery hides the like and view counts of every Nth post
	// (from the 3rd); Instagram then serves a like_count of 3.
	HiddenLikesEvery int
	// RepliesEvery gives every Nth comment replies, which logged-out
	// readers see only as a count (and in the post's comment count).
	RepliesEvery int
}

// DefaultSpec is a small world: 3 profiles of 40 posts.
func DefaultSpec() Spec {
	return Spec{Seed: 1, Profiles: 3, PostsPerProfile: 40, MaxComments: 25, Highlights: 2, PostSpacing: 18 * time.Hour}
}

// Profile is one account.
type Profile struct {
	PK int64
	// ID is the user object's "id", which the grid's _connection query
	// takes; it differs from the pk, as on Instagram.
	ID         string
	Username   string
	FullName   string
	Bio        string
	Followers  int64
	Following  int64
	Verified   bool
	Posts      []*Post // newest first
	Highlights []Highlight
	// Private accounts show their profile but no posts, logged out.
	Private bool
	world   *World
	// Pinned posts come first in the grid, before the rest newest first.
	Pinned []*Post
	// emptyLists and listError: SetEmptyLists; emptyAbove: SetEmptyAbove.
	emptyLists atomic.Int64
	listError  atomic.Bool
	emptyAbove atomic.Int64
	// gridWall: SetGridWall.
	gridWall atomic.Int64
	// gone: SetGone; reshaped: SetListReshaped.
	gone     atomic.Bool
	reshaped atomic.Bool
}

// Reels is the profile's videos, newest first: its reels tab.
func (p *Profile) Reels() []*Post {
	var out []*Post
	for _, x := range p.Posts {
		if x.MediaType == 2 && !x.Deleted && !x.Unlisted {
			out = append(out, x)
		}
	}
	return out
}

// Grid is the profile's posts in grid order: pinned first, then the rest
// newest first.
func (p *Profile) Grid() []*Post {
	var out []*Post
	for _, x := range p.Pinned {
		if !x.Deleted && !x.ReelsOnly && !x.Unlisted {
			out = append(out, x)
		}
	}
	for _, x := range p.Posts {
		if !x.Deleted && !x.ReelsOnly && !x.Unlisted && !slices.Contains(p.Pinned, x) {
			out = append(out, x)
		}
	}
	return out
}

// Post is one grid item.
type Post struct {
	PK          int64
	Code        string
	MediaType   int // 1 photo, 2 video, 8 carousel
	ProductType string
	Caption     string
	TakenAt     time.Time
	Likes       int64
	Comments    []Comment // newest first
	Owner       *Profile
	// What only the post page shows (derived from the post's place, so
	// the generator's random sequence is unchanged).
	Tagged        []string // usernames
	Coauthors     []string // usernames
	Location      string
	Topics        []string
	DurationS     float64 // videos
	Edited        bool
	AILabel       string
	CarouselCount int
	// Plays is a video's view count, shown logged out only in the
	// profile's reels tab.
	Plays int64
	// Gated posts show a login wall in place of their detail.
	Gated bool
	// LikesHidden: the owner hid the like and view counts.
	LikesHidden bool
	// ReelsOnly posts show in the reels tab and not in the grid.
	ReelsOnly bool
	// Unlisted posts show in neither, though their page is there.
	Unlisted bool
	// Deleted posts leave the grid; their page answers 404.
	Deleted bool
	// Page, when set, is what the post's page holds in place of the post
	// (Page*).
	Page string
	// broken: SetBrokenComments.
	broken *brokenComments
}

// What a post's page can hold in place of the post (Post.Page).
const (
	// PageEmpty: null for the post, as for one that is gone.
	PageEmpty = "empty"
	// PageReshaped: the post under a field igs doesn't know.
	PageReshaped = "reshaped"
	// PageNotAvailable: Instagram's error page, served with status 200.
	PageNotAvailable = "not_available"
	// PagePrivate: the page of a private account's post.
	PagePrivate = "private"
)

// CommentCount is the post's comment count as Instagram reports it:
// top-level comments and their replies.
func (p *Post) CommentCount() int64 {
	n := int64(len(p.Comments))
	for _, c := range p.Comments {
		n += int64(c.Replies)
	}
	return n
}

// Comment is a top-level comment.
type Comment struct {
	PK        int64
	Text      string
	CreatedAt time.Time
	Likes     int64
	UserPK    int64
	Username  string
	// Replies is the comment's reply count; logged out, the replies
	// themselves are not served.
	Replies int
}

// Highlight is one highlights reel.
type Highlight struct {
	ID    int64
	Title string
	Items int
}

// World is the generated ground truth. Its methods are safe while the
// server serves it.
type World struct {
	mu       sync.RWMutex
	r        *rand.Rand
	spec     Spec
	nextPK   int64
	profiles []*Profile
	byName   map[string]*Profile
	byPK     map[int64]*Profile
	byID     map[string]*Profile
	posts    map[int64]*Post
}

// Epoch is the newest post's time in every world: noon UTC of the day
// before today, so it is 12 to 36 hours old whenever a world is made. A
// fixed date aged out: igs re-reads posts of the last 7 days
// (ig.schedule.post_refresh_window), and once the fixed newest post was
// older than that, the schedule tests found nothing to refresh.
var Epoch = time.Now().UTC().Truncate(24 * time.Hour).Add(-12 * time.Hour)

// NewWorld generates a world from s.
func NewWorld(s Spec) *World {
	r := rand.New(rand.NewPCG(s.Seed, 0x1a))
	w := &World{r: r, spec: s, nextPK: 3_000_000_000_000_000_000,
		byName: map[string]*Profile{}, byPK: map[int64]*Profile{}, byID: map[string]*Profile{}, posts: map[int64]*Post{}}
	for i := range s.Profiles {
		p := &Profile{PK: 50_000_000_000 + int64(i)*7919, Username: fmt.Sprintf("profile_%02d", i+1),
			FullName: fmt.Sprintf("Profile %02d", i+1), Bio: "synthetic biography",
			Followers: 1000 + r.Int64N(100000), Following: r.Int64N(500), Verified: i%2 == 0}
		p.ID = fmt.Sprintf("178414%011d", p.PK%100_000_000_000)
		p.world = w
		for j := range s.PostsPerProfile {
			post := w.makePost(p, i, j, Epoch.Add(-time.Duration(j)*s.PostSpacing))
			p.Posts = append(p.Posts, post)
			w.posts[post.PK] = post
		}
		for k := range min(s.Pinned, 3) {
			if at := 4 * (k + 1); at < len(p.Posts) {
				p.Pinned = append(p.Pinned, p.Posts[at])
			}
		}
		for h := range s.Highlights {
			p.Highlights = append(p.Highlights, Highlight{ID: 17_900_000_000_000_000 + int64(i*100+h), Title: fmt.Sprintf("Highlight %d", h+1), Items: 1 + r.IntN(5)})
		}
		w.profiles = append(w.profiles, p)
		w.byName[p.Username] = p
		w.byPK[p.PK] = p
		w.byID[p.ID] = p
	}
	return w
}

func (w *World) pk() int64 { w.nextPK += 1 + w.r.Int64N(1000); return w.nextPK }

// makePost generates post j of profile i (j picks the derived fields).
func (w *World) makePost(p *Profile, i, j int, taken time.Time) *Post {
	r, s := w.r, w.spec
	post := &Post{PK: postPK(taken, r.Int64N(1<<23)), MediaType: []int{1, 2, 8}[r.IntN(3)], Caption: fmt.Sprintf("synthetic caption %d", j+1),
		TakenAt: taken, Likes: r.Int64N(5000), Owner: p}
	post.Code = shortcode(post.PK)
	post.ProductType = map[int]string{1: "feed", 2: "clips", 8: "carousel_container"}[post.MediaType]
	if j%3 == 0 {
		post.Tagged = []string{fmt.Sprintf("tagged_%02d_%d", i+1, j)}
	}
	if j%5 == 0 {
		post.Coauthors = []string{fmt.Sprintf("collab_%02d", i+1)}
	}
	if j%4 == 0 {
		post.Location = fmt.Sprintf("City %d", j%7)
	}
	post.Topics = []string{fmt.Sprintf("topic %d", j%6), "synthetic"}
	if post.MediaType == 2 {
		post.DurationS = float64(10+j%50) + 0.25
		post.Plays = post.Likes*12 + int64(j)*37 + 100
	}
	if post.MediaType == 8 {
		post.CarouselCount = 2 + j%4
	}
	post.Edited = j%7 == 0
	post.Gated = s.GatedEvery > 0 && j%s.GatedEvery == 1
	post.LikesHidden = s.HiddenLikesEvery > 0 && j%s.HiddenLikesEvery == 2
	if j%9 == 0 {
		post.AILabel = "AI content"
	}
	n := 0
	if s.MaxComments > 0 {
		n = r.IntN(s.MaxComments + 1)
	}
	for k := range n {
		post.Comments = append(post.Comments, w.makeComment(post.TakenAt.Add(time.Duration(n-k)*time.Minute), n-k, k))
	}
	return post
}

func (w *World) makeComment(at time.Time, nth, k int) Comment {
	r := w.r
	cm := Comment{PK: w.pk(), Text: fmt.Sprintf("synthetic comment %d", nth), CreatedAt: at, Likes: r.Int64N(50),
		UserPK: 60_000_000_000 + r.Int64N(1_000_000), Username: fmt.Sprintf("commenter_%04d", r.IntN(10000))}
	if w.spec.RepliesEvery > 0 && k%w.spec.RepliesEvery == 0 {
		cm.Replies = 1 + k%3
	}
	return cm
}

// explorePosts are up to n posts for a hashtag or location page: each
// account's newest, then the next, in turn; the accounts added with
// AddProfile (by username) when there are any, else Profiles(). The
// caller holds w.mu (the page handler's read lock).
func (w *World) explorePosts(n int) []*Post {
	listed := map[*Profile]bool{}
	for _, p := range w.profiles {
		listed[p] = true
	}
	var accounts []*Profile
	for _, p := range w.byName {
		if !listed[p] && len(p.Posts) > 0 {
			accounts = append(accounts, p)
		}
	}
	slices.SortFunc(accounts, func(a, b *Profile) int { return strings.Compare(a.Username, b.Username) })
	if len(accounts) == 0 {
		accounts = w.profiles
	}
	var out []*Post
	for j := 0; len(out) < n; j++ {
		added := false
		for _, p := range accounts {
			if j < len(p.Posts) && len(out) < n {
				out = append(out, p.Posts[j])
				added = true
			}
		}
		if !added {
			break
		}
	}
	return out
}

// Profiles returns every profile (not those added with AddProfile).
func (w *World) Profiles() []*Profile { return w.profiles }

// ProfileSpec is an account added with AddProfile.
type ProfileSpec struct {
	Username, FullName, Bio string
	Private                 bool
	Followers               int64
	// Captions of its posts, newest first (none for a private account).
	Captions []string
	// Comments on its posts, by post (newest first), each list newest
	// first.
	Comments [][]CommentSpec
}

// CommentSpec is one comment on an added account's post.
type CommentSpec struct {
	Username, Text string
}

// AddProfile adds an account outside Profiles(): one the profiles tag,
// co-author or mention (their usernames: tagged_<profile>_<post>,
// collab_<profile>), for profile discovery to find.
func (w *World) AddProfile(ps ProfileSpec) *Profile {
	w.mu.Lock()
	defer w.mu.Unlock()
	p := &Profile{PK: w.userPK(ps.Username), Username: ps.Username, FullName: ps.FullName, Bio: ps.Bio, Followers: ps.Followers,
		Private: ps.Private, world: w}
	p.ID = fmt.Sprintf("178414%011d", p.PK%100_000_000_000)
	if !ps.Private {
		for j, c := range ps.Captions {
			taken := Epoch.Add(-time.Duration(j) * 24 * time.Hour)
			post := &Post{PK: postPK(taken, w.r.Int64N(1<<23)), MediaType: 1, ProductType: "feed", Caption: c, TakenAt: taken, Owner: p}
			post.Code = shortcode(post.PK)
			if j < len(ps.Comments) {
				for k, cs := range ps.Comments[j] {
					post.Comments = append(post.Comments, Comment{PK: w.pk(), Text: cs.Text, CreatedAt: taken.Add(time.Duration(len(ps.Comments[j])-k) * time.Minute),
						UserPK: w.userPK(cs.Username), Username: cs.Username})
				}
			}
			p.Posts = append(p.Posts, post)
			w.posts[post.PK] = post
		}
	}
	w.byName[p.Username] = p
	w.byPK[p.PK] = p
	w.byID[p.ID] = p
	return p
}

// userPK is username's pk: its profile's, or one derived from the name.
func (w *World) userPK(username string) int64 {
	if p := w.byName[username]; p != nil {
		return p.PK
	}
	h := fnv.New64a()
	_, _ = h.Write([]byte(username))
	return 70_000_000_000 + int64(h.Sum64()%1_000_000_000)
}

// Profile returns the profile with username, or nil.
func (w *World) Profile(username string) *Profile {
	if p := w.byName[username]; p != nil && !p.gone.Load() {
		return p
	}
	return nil
}

// Post returns the post with pk, or nil.
func (w *World) Post(pk int64) *Post {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.posts[pk]
}

// IDEpochMs is the epoch of Instagram's ids: a media pk holds the
// milliseconds since it in its bits above the 23rd (checked against the
// post pages' taken_at in the owner's probe run, 2026-10-31).
const IDEpochMs = 1314220021721

// postPK is the pk of a post whose page says taken. As on Instagram, the
// time in the pk has milliseconds and is up to a minute off the page's,
// which has whole seconds.
func postPK(taken time.Time, low int64) int64 {
	return MediaPK(taken.Add(time.Duration(1+low%45_000)*time.Millisecond), low)
}

// MediaPK builds a pk the way Instagram's encode their creation time.
func MediaPK(t time.Time, low int64) int64 {
	return (t.UnixMilli()-IDEpochMs)<<23 | low&(1<<23-1)
}

// shortcode encodes a media pk in Instagram's base64 alphabet.
func shortcode(pk int64) string {
	const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
	var b []byte
	for v := uint64(pk); v > 0; v /= 64 {
		b = append([]byte{alphabet[v%64]}, b...)
	}
	return string(b)
}
