package fakeig

import (
	"errors"
	"slices"
	"sync/atomic"
	"time"
)

// AddPosts publishes n new posts on the profile, each spacing after the
// newest (spacing 0: the world's post spacing), as an account posting
// between two scheduled runs does. It returns them newest first.
func (w *World) AddPosts(username string, n int, spacing time.Duration) ([]*Post, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	p := w.byName[username]
	if p == nil {
		return nil, errors.New("fakeig: no profile " + username)
	}
	if spacing <= 0 {
		spacing = w.spec.PostSpacing
	}
	newest := Epoch
	if len(p.Posts) > 0 {
		newest = p.Posts[0].TakenAt
	}
	i := slices.Index(w.profiles, p)
	var added []*Post
	for k := range n {
		post := w.makePost(p, i, len(p.Posts)+k, newest.Add(time.Duration(k+1)*spacing))
		added = append([]*Post{post}, added...)
		w.posts[post.PK] = post
	}
	p.Posts = append(slices.Clone(added), p.Posts...)
	return added, nil
}

// AddPhoto publishes a photo on the profile, an hour after its newest post,
// whose upload began early before that: it stands first in the grid, and its
// pk has the time the upload began.
func (w *World) AddPhoto(username string, early time.Duration) (*Post, error) {
	added, err := w.AddPosts(username, 1, time.Hour)
	if err != nil {
		return nil, err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	post := added[0]
	delete(w.posts, post.PK)
	post.PK = postPK(post.TakenAt.Add(-early), w.r.Int64N(1<<23))
	post.Code = shortcode(post.PK)
	post.MediaType, post.ProductType, post.DurationS, post.Plays, post.CarouselCount = 1, "feed", 0, 0, 0
	w.posts[post.PK] = post
	return post, nil
}

// AddComments adds n top-level comments to a post, newer than its newest.
func (w *World) AddComments(pk int64, n int) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	post := w.posts[pk]
	if post == nil {
		return errors.New("fakeig: no post")
	}
	newest := post.TakenAt
	if len(post.Comments) > 0 {
		newest = post.Comments[0].CreatedAt
	}
	var added []Comment
	for k := range n {
		added = append([]Comment{w.makeComment(newest.Add(time.Duration(k+1)*time.Minute), len(post.Comments)+k+1, k)}, added...)
	}
	post.Comments = append(added, post.Comments...)
	return nil
}

// DeleteComments removes the post's comments with these pks, as their
// authors deleting them would: they leave the post's comments and its
// comment count. It returns how many it removed.
func (w *World) DeleteComments(pk int64, comments ...int64) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	post := w.posts[pk]
	if post == nil {
		return 0, errors.New("fakeig: no post")
	}
	drop := map[int64]bool{}
	for _, c := range comments {
		drop[c] = true
	}
	kept := post.Comments[:0]
	n := 0
	for _, c := range post.Comments {
		if drop[c.PK] {
			n++
			continue
		}
		kept = append(kept, c)
	}
	post.Comments = kept
	return n, nil
}

// SetLikes changes a post's like count.
func (w *World) SetLikes(pk, likes int64) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	post := w.posts[pk]
	if post == nil {
		return errors.New("fakeig: no post")
	}
	post.Likes = likes
	return nil
}

// SetFollowers changes an account's follower count.
func (w *World) SetFollowers(username string, n int64) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	p := w.byName[username]
	if p == nil {
		return errors.New("fakeig: no profile")
	}
	p.Followers = n
	return nil
}

// DeletePost removes a post: it leaves the grid and its page answers 404.
func (w *World) DeletePost(pk int64) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	post := w.posts[pk]
	if post == nil {
		return errors.New("fakeig: no post")
	}
	post.Deleted = true
	return nil
}

// Unlist takes a post out of its account's grid and reels tab; its page
// stays.
func (w *World) Unlist(pk int64) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	post := w.posts[pk]
	if post == nil {
		return errors.New("fakeig: no post")
	}
	post.Unlisted = true
	return nil
}

// SetPostPage makes a post's page hold something else in place of the post
// (Page*; empty: the post again).
func (w *World) SetPostPage(pk int64, page string) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	post := w.posts[pk]
	if post == nil {
		return errors.New("fakeig: no post")
	}
	post.Page = page
	return nil
}

// brokenComments are the comment answers of a post that come back empty.
type brokenComments struct {
	left      atomic.Int64 // < 0: every one
	from      int
	withError bool
	inPage    bool
}

func (b *brokenComments) due(offset int) bool {
	for b != nil && offset >= b.from {
		n := b.left.Load()
		if n == 0 {
			return false
		}
		if n < 0 || b.left.CompareAndSwap(n, n-1) {
			return true
		}
	}
	return false
}

// SetBrokenComments answers the next n comment queries of the post that
// start at or past its comment number from with an empty list that ends there
// (n < 0: every one); withError puts the error of a list Instagram could not
// read beside it. inPage leaves the comments out of the post's page too,
// which still counts them.
func (w *World) SetBrokenComments(pk int64, n, from int, withError, inPage bool) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	post := w.posts[pk]
	if post == nil {
		return errors.New("fakeig: no post")
	}
	b := &brokenComments{from: from, withError: withError, inPage: inPage}
	b.left.Store(int64(n))
	post.broken = b
	return nil
}

// PostTruth is what a complete read of a post should store.
type PostTruth struct {
	PK       int64
	Code     string
	TakenAt  time.Time
	Pinned   bool
	Gated    bool
	Video    bool
	Carousel int
	// Likes is nil when the counts are hidden.
	Likes        *int64
	CommentCount int64
	// Plays: a video's views (the reels tab), nil for photos.
	Plays    *int64
	Comments []Comment // newest first
}

// ProfileTruth is what a complete read of a profile should store.
type ProfileTruth struct {
	PK         int64
	Username   string
	FullName   string
	Followers  int64
	Verified   bool
	Highlights []Highlight
	Posts      []PostTruth // grid order
}

// Truth returns what a read of the profile back to since should store:
// every visible grid post taken at or after since, and every pinned post.
func (w *World) Truth(username string, since time.Time) (ProfileTruth, bool) {
	w.mu.RLock()
	defer w.mu.RUnlock()
	p := w.byName[username]
	if p == nil {
		return ProfileTruth{}, false
	}
	t := ProfileTruth{PK: p.PK, Username: p.Username, FullName: p.FullName, Followers: p.Followers, Verified: p.Verified,
		Highlights: slices.Clone(p.Highlights)}
	for _, post := range p.Grid() {
		pinned := slices.Contains(p.Pinned, post)
		if !pinned && post.TakenAt.Before(since) {
			continue
		}
		pt := PostTruth{PK: post.PK, Code: post.Code, TakenAt: post.TakenAt, Pinned: pinned, Gated: post.Gated,
			Video: post.MediaType == 2, Carousel: post.CarouselCount, CommentCount: post.CommentCount(),
			Comments: slices.Clone(post.Comments)}
		if !post.LikesHidden {
			l := post.Likes
			pt.Likes = &l
		}
		if post.MediaType == 2 {
			pl := post.Plays
			pt.Plays = &pl
		}
		t.Posts = append(t.Posts, pt)
	}
	return t, true
}

// SetEmptyLists answers the next n requests for the start of the profile's
// grid or reels tab with an empty list (n < 0: every one), though it has
// posts, as Instagram has done; withError puts the error of a list it could
// not read beside it.
func (w *World) SetEmptyLists(username string, n int, withError bool) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	p := w.byName[username]
	if p == nil {
		return errors.New("fakeig: no profile " + username)
	}
	p.listError.Store(withError)
	p.emptyLists.Store(int64(n))
	return nil
}

// SetGridWall walls the profile's grid pages that start at or past this many
// posts (0: none), as Faults.GridWallAfter does every profile's.
func (w *World) SetGridWall(username string, after int) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	p := w.byName[username]
	if p == nil {
		return errors.New("fakeig: no profile " + username)
	}
	p.gridWall.Store(int64(after))
	return nil
}

// SetGone makes the account answer as one that no longer exists, or be back.
func (w *World) SetGone(username string, gone bool) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	p := w.byName[username]
	if p == nil {
		return errors.New("fakeig: no profile " + username)
	}
	p.gone.Store(gone)
	return nil
}

// SetListReshaped makes the profile's grid answer the account without its
// list, a shape igs can't read.
func (w *World) SetListReshaped(username string, reshaped bool) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	p := w.byName[username]
	if p == nil {
		return errors.New("fakeig: no profile " + username)
	}
	p.reshaped.Store(reshaped)
	return nil
}

// HideFromGrid takes the profile's newest n videos out of its grid; the
// reels tab still shows them. It returns them, newest first.
func (w *World) HideFromGrid(username string, n int) ([]*Post, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	p := w.byName[username]
	if p == nil {
		return nil, errors.New("fakeig: no profile " + username)
	}
	reels := p.Reels()
	reels = reels[:min(n, len(reels))]
	for _, x := range reels {
		x.ReelsOnly = true
	}
	return reels, nil
}

// SetEmptyAbove answers every page of the profile's grid and reels tab that
// is asked for with more than size entries with an empty list (0: none).
func (w *World) SetEmptyAbove(username string, size int) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	p := w.byName[username]
	if p == nil {
		return errors.New("fakeig: no profile " + username)
	}
	p.emptyAbove.Store(int64(size))
	return nil
}

// emptyList takes one of the profile's empty answers, for the page of size
// entries at offset. The server calls it with the world locked for reading.
func (p *Profile) emptyList(offset, size int) (empty, withError bool) {
	if n := p.emptyAbove.Load(); n > 0 && int64(size) > n {
		return true, false
	}
	for offset == 0 {
		n := p.emptyLists.Load()
		if n == 0 {
			return false, false
		}
		if n < 0 || p.emptyLists.CompareAndSwap(n, n-1) {
			return true, p.listError.Load()
		}
	}
	return false, false
}
