package stage

import (
	"context"
	"log/slog"
	"time"

	igv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/ig/v1"
	igstaskv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/igs/task/v1"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/emit"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/owed"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/parse"
)

// listFirst reports whether the task's account is on list first: its posts
// are stored from its lists, and their pages are read once later (the owner,
// 30 December 2026).
func (d *Deps) listFirst(t *igstaskv1.Task) bool { return t.Limits.GetListFirst() && d.DB != nil }

// startPosts has the posts of a list read: their pages now, or for an
// account on list first, only what the list says of them now.
func (s *ProfileStage) startPosts(ctx context.Context, t *igstaskv1.Task, posts []*igstaskv1.Task, shown map[int64]parse.GridItem,
	late map[int64]bool, c map[string]int64) error {
	if s.D.listFirst(t) {
		return s.listOnly(ctx, t, posts, shown, late, c)
	}
	return s.D.spawn(ctx, posts...)
}

// listOnly stores the posts that a list showed, given as the tasks that
// would read them, without opening their pages. Each page is owed before its
// post is published, so no stored post is without one. With ig.list_first.
// pictures the list's picture goes with the post. A post that is stored
// already, or whose page was handed out, is passed over. shown is what the
// list says of them; late are those published just now though their pk is
// older, whose page is read page_after from now.
func (s *ProfileStage) listOnly(ctx context.Context, t *igstaskv1.Task, posts []*igstaskv1.Task, shown map[int64]parse.GridItem,
	late map[int64]bool, c map[string]int64) error {
	d := s.D
	pks := make([]int64, len(posts))
	for i, p := range posts {
		pks[i] = p.GetPost().MediaPk
	}
	known, err := owed.Known(ctx, d.DB, pks)
	if err != nil {
		return err
	}
	after := d.Cfg.IG.ListFirst.PageAfter
	now := d.now()
	var pages []owed.Post
	var out []*igv1.Post
	pics := map[int64]*igv1.Media{}
	for _, p := range posts {
		sc := p.GetPost()
		if known[sc.MediaPk] || d.Suppression.PageSuppressed(sc.OwnerPk) {
			continue
		}
		if sc.TakenAt == nil {
			sc.TakenAt = timestampFromPK(sc.MediaPk)
		}
		reels := sc.DiscoveredVia == igv1.DiscoveredVia_DISCOVERED_VIA_REELS
		due := sc.TakenAt.AsTime().Add(after)
		if late[sc.MediaPk] {
			due = now.Add(after)
		}
		pages = append(pages, owed.Post{MediaPK: sc.MediaPk, UserPK: t.GetProfile().GetUserPk(), OwnerPK: sc.OwnerPk, Shortcode: sc.Shortcode,
			MediaType: sc.MediaType, ProductType: sc.ProductType, FromReels: reels, TakenAt: sc.TakenAt.AsTime(), Due: due})
		it := shown[sc.MediaPk]
		post := &igv1.Post{MediaPk: sc.MediaPk, Shortcode: sc.Shortcode, OwnerPk: sc.OwnerPk, TakenAt: sc.TakenAt, MediaType: sc.MediaType,
			ProductType: sc.ProductType, Permalink: sc.Permalink, DiscoveredVia: igv1.DiscoveredVia_DISCOVERED_VIA_GRID,
			Caption: it.Caption, AccessibilityCaption: it.AltText, ListOnly: true, TextUnknown: !it.CaptionShown}
		post.Hashtags, post.Mentions = parse.CaptionTags(it.Caption)
		if reels {
			post.DiscoveredVia = sc.DiscoveredVia
		} else {
			pinned := sc.Pinned
			post.IsPinned = &pinned
		}
		out = append(out, post)
		// A video's would be one more still picture of it, and nobody reads
		// those.
		if video := sc.MediaType == igv1.MediaType_MEDIA_TYPE_VIDEO || sc.ProductType == "clips"; d.Cfg.IG.ListFirst.Pictures && !video {
			pics[sc.MediaPk] = parse.ListPicture(it.ThumbnailURL, parse.MediaCtx{UserPK: sc.OwnerPk, MediaPK: sc.MediaPk, OwnerType: "post",
				PostTakenAt: sc.TakenAt, AltText: it.AltText})
		}
	}
	if err := owed.Add(ctx, d.DB, pages); err != nil {
		return err
	}
	b := d.Producer.NewBatch()
	for _, p := range out {
		src := emit.Source{JobID: t.JobId, Query: "grid", Mode: t.Mode}
		if p.DiscoveredVia == igv1.DiscoveredVia_DISCOVERED_VIA_REELS {
			src.Query = "reels"
		}
		if err := d.Emit.Post(ctx, b, src, p); err != nil {
			return err
		}
		if pic := pics[p.MediaPk]; pic != nil {
			n, err := d.media(ctx, b, t, src, []*igv1.Media{pic})
			if err != nil {
				return err
			}
			c["media"]++
			c["media_queued"] += n
		}
	}
	if err := b.Wait(ctx); err != nil {
		return err
	}
	c["posts_listed"] += int64(len(out))
	return nil
}

// Each change to what is owed can be missed without harm: the page stays
// owed, and it is read again.

// pageEnded closes a post's owed page: it won't be read (outcome).
func (d *Deps) pageEnded(ctx context.Context, media int64, outcome string) {
	d.owes(ctx, func(ctx context.Context) error { return owed.Ended(ctx, d.DB, media, outcome) })
}

// pageWalled puts an owed page off that fresh visitors found walled.
func (d *Deps) pageWalled(ctx context.Context, media int64) {
	d.owes(ctx, func(ctx context.Context) error { return owed.Walled(ctx, d.DB, media) })
}

// commentsRead notes that a post's comments were read to their end.
func (d *Deps) commentsRead(ctx context.Context, media int64) {
	d.owes(ctx, func(ctx context.Context) error { return owed.CommentsRead(ctx, d.DB, media) })
}

func (d *Deps) owes(ctx context.Context, fn func(context.Context) error) {
	if d.DB == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if err := fn(ctx); err != nil {
		slog.Warn("post: what is owed not noted; its page will be read again", "err", err)
	}
}
