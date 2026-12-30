package parse

import (
	"math"
	"regexp"
	"strconv"
	"strings"

	"github.com/tidwall/gjson"
	"google.golang.org/protobuf/types/known/timestamppb"

	igv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/ig/v1"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/scrape/htmlx"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/scrape/walk"
)

// PostResult is a post's detail, read from its page.
type PostResult struct {
	Post  *igv1.Post
	Media []*igv1.Media
	// Comments are the first comments the page embeds (about a dozen), with
	// their connection's page_info: a post with few comments needs no
	// comment query at all.
	Comments CommentsResult
	// Gated: the page holds the post but not its detail (a login wall
	// drawn in place of it).
	Gated bool
	// Gone: the page answers that there is no such post for this reader:
	// deleted, archived or restricted. Held is then HeldEmpty or
	// HeldNotAvailable.
	Gone bool
	// Private: the page says the post belongs to a private account.
	Private bool
	// Held says what a page without the post held instead (Held*); empty
	// when the post was found.
	Held string
}

// What a post page held in place of the post (PostResult.Held).
const (
	HeldGated      = "gated"      // the post, without its detail
	HeldEmpty      = "empty"      // null: no such post
	HeldError      = "error"      // null, with an error beside it
	HeldNoPost     = "no_post"    // no post field at all
	// Instagram's error page: without a reason, "this page isn't available";
	// with a failure reason or an age limit, something else.
	HeldNotAvailable = "not_available"
	HeldErrorPage    = "error_page"
	// HeldPrivate: the page of a private account's post.
	HeldPrivate = "private"
	HeldOtherPost  = "other_post" // another post's detail
	HeldIncomplete = "incomplete" // a detail without its code, pk or time
)

// postField is the root field that holds a page's post.
const postField = "xig_polaris_media"

// The routes Instagram serves a post's address with when it doesn't show
// the post, by their trace policy (seen 26 December 2026: 17 and 2 of 19
// unread posts; a post's own route is polaris.postPage).
const (
	routeError   = "polaris.httpErrorPage"
	routePrivate = "polaris.privatePostPage"
)

// PostPage parses a post or reel page (/p/<code>/, /reel/<code>/). base is
// the site's base URL, for the permalink.
func PostPage(html []byte, shortcode, base string) (PostResult, walk.Report) {
	return PostParts(htmlx.JSONBlobs(html), shortcode, base)
}

// PostParts parses a post's detail from JSON parts: the page's embedded
// payloads, or a post query's answer (U2, if a cheap one exists).
func PostParts(parts []gjson.Result, shortcode, base string) (PostResult, walk.Report) {
	var res PostResult
	var rep walk.Report
	var m, holder gjson.Result
	for _, p := range parts {
		if m = mediaByCode(p, shortcode); m.Exists() {
			break
		}
	}
	for _, p := range parts {
		if holder = walk.Find(p, postField); holder.Exists() {
			break
		}
	}
	if !m.Exists() {
		res.Held = held(parts, holder, shortcode)
		res.Gated, res.Private = res.Held == HeldGated, res.Held == HeldPrivate
		res.Gone = res.Held == HeldEmpty || res.Held == HeldNotAvailable
		rep.AddMissing("media")
		return res, rep
	}
	res.Post, res.Media = post(m, base, &rep)
	if holder.IsObject() {
		res.Comments, _ = comments([]gjson.Result{holder}, CommentContext{MediaPK: res.Post.MediaPk, OwnerPK: res.Post.OwnerPk, PostTakenAt: res.Post.TakenAt})
	}
	return res, rep
}

// held says what a page without the post's detail held; holder is its post
// field, when that is not null.
func held(parts []gjson.Result, holder gjson.Result, shortcode string) string {
	if holder.IsObject() {
		detail := holder.Get("if_not_gated_logged_out")
		code := detail.Get("code").String()
		switch {
		case detail.Type == gjson.Null:
			return HeldGated
		case code != "" && code != shortcode:
			return HeldOtherPost
		}
		return HeldIncomplete
	}
	out := HeldNoPost
	for _, p := range parts {
		switch null, failed := nullPost(p); {
		case failed:
			return HeldError
		case null:
			out = HeldEmpty
		}
	}
	if out == HeldNoPost {
		var r route
		for _, p := range parts {
			r.read(p)
		}
		switch {
		case r.private && !r.failed:
			return HeldPrivate
		case r.failed && !r.private && r.props && !r.reason:
			return HeldNotAvailable
		case r.failed:
			return HeldErrorPage
		}
	}
	return out
}

// route is what a page says of the route it was served with.
type route struct {
	failed, private bool // the error route, the private post's
	props, reason   bool // the error's properties were found; one names a cause
}

// read collects the route from the page's JSON v.
func (r *route) read(v gjson.Result) {
	if v.IsObject() {
		switch v.Get("tracePolicy").String() {
		case routeError:
			r.failed = true
		case routePrivate:
			r.private = true
		}
		if f := v.Get("rootView.props.failure_reason"); f.Exists() {
			r.props = true
			for _, x := range []gjson.Result{f, v.Get("rootView.props.restricted_age")} {
				r.reason = r.reason || (x.Exists() && x.Type != gjson.Null)
			}
		}
	} else if !v.IsArray() {
		return
	}
	v.ForEach(func(_, x gjson.Result) bool { r.read(x); return true })
}

// nullPost reports whether an answer anywhere in v gives null for the post,
// and whether one of those carries errors: Instagram also answers null when
// the read itself failed, which says nothing about the post.
func nullPost(v gjson.Result) (null, failed bool) {
	if !v.IsObject() && !v.IsArray() {
		return false, false
	}
	if v.IsObject() {
		if f := v.Get("data." + postField); f.Exists() && f.Type == gjson.Null {
			null, failed = true, len(v.Get("errors").Array()) > 0
		}
	}
	v.ForEach(func(_, x gjson.Result) bool {
		n, f := nullPost(x)
		null, failed = null || n, failed || f
		return !failed
	})
	return null, failed
}

// mediaByCode finds the post's own media object: the one with its shortcode
// and a taken_at (a page also carries the owner's other posts, without
// detail). An empty code takes the first media object with a taken_at.
func mediaByCode(v gjson.Result, code string) gjson.Result {
	switch {
	case v.IsObject():
		if c := v.Get("code"); c.Exists() && (code == "" || c.String() == code) && v.Get("taken_at").Exists() && v.Get("pk").Exists() {
			return v
		}
		var hit gjson.Result
		v.ForEach(func(_, x gjson.Result) bool {
			if x.IsObject() || x.IsArray() {
				hit = mediaByCode(x, code)
			}
			return !hit.Exists()
		})
		return hit
	case v.IsArray():
		var hit gjson.Result
		v.ForEach(func(_, x gjson.Result) bool {
			hit = mediaByCode(x, code)
			return !hit.Exists()
		})
		return hit
	}
	return gjson.Result{}
}

var (
	hashtagRe = regexp.MustCompile(`#([\p{L}\p{N}_]+)`)
	mentionRe = regexp.MustCompile(`@([A-Za-z0-9._]+)`)
	dashRe    = regexp.MustCompile(`mediaPresentationDuration="PT(?:(\d+)H)?(?:(\d+)M)?(?:([\d.]+)S)?"`)
)

func post(m gjson.Result, base string, rep *walk.Report) (*igv1.Post, []*igv1.Media) {
	pkStr := strings.SplitN(m.Get("pk").String(), "_", 2)[0]
	pk, _ := strconv.ParseInt(pkStr, 10, 64)
	if pk == 0 {
		rep.AddMissing("pk")
	}
	code := m.Get("code").String()
	takenAt := walk.Unix(m.Get("taken_at"))
	if takenAt == nil {
		rep.AddMissing("taken_at")
	}
	p := &igv1.Post{
		MediaPk: pk, Shortcode: code, OwnerPk: walk.Int64(walk.First(m, "user.pk", "owner.pk")), TakenAt: takenAt,
		MediaType: igv1.MediaType(walk.Int64(m.Get("media_type"))), ProductType: m.Get("product_type").String(),
		Caption:       walk.First(m, "caption.text", "edge_media_to_caption.edges.0.node.text").String(),
		CaptionEdited: m.Get("caption_is_edited").Bool(), AccessibilityCaption: m.Get("accessibility_caption").String(),
		CountsHidden:       m.Get("like_and_view_counts_disabled").Bool(),
		CommentingDisabled: walk.First(m, "commenting_disabled_for_viewer", "comments_disabled").Bool(),
		DiscoveredVia:      igv1.DiscoveredVia_DISCOVERED_VIA_GRID, Status: igv1.PostStatus_POST_STATUS_VISIBLE,
		Width: int32(walk.First(m, "original_width", "dimensions.width").Int()), Height: int32(walk.First(m, "original_height", "dimensions.height").Int()),
		AiLabel: walk.First(m, "ai_label_info.attribution_label_text", "ai_label_info.label").String(),
	}
	if p.OwnerPk == 0 {
		rep.AddOptional("user.pk")
	}
	// The owner as the post names it (D-027: identities shown).
	for _, k := range []string{"user", "owner"} {
		if o := m.Get(k); o.IsObject() {
			if p.OwnerUsername == "" {
				p.OwnerUsername = o.Get("username").String()
			}
			if p.OwnerFullName == "" {
				p.OwnerFullName = o.Get("full_name").String()
			}
			if p.OwnerProfilePicUrl == "" {
				p.OwnerProfilePicUrl = o.Get("profile_pic_url").String()
			}
			if v := o.Get("is_verified"); v.Exists() && p.OwnerIsVerified == nil {
				b := v.Bool()
				p.OwnerIsVerified = &b
			}
		}
	}
	if v := m.Get("has_audio"); v.Exists() {
		b := v.Bool()
		p.HasAudio = &b
	}
	if !p.CountsHidden {
		if v := m.Get("like_count"); v.Type == gjson.Number {
			n := v.Int()
			p.LikeCount = &n
		} else {
			rep.AddOptional("like_count")
		}
	}
	if v := m.Get("comment_count"); v.Type == gjson.Number {
		n := v.Int()
		p.CommentCount = &n
	} else {
		rep.AddOptional("comment_count")
	}
	if v := walk.First(m, "play_count", "ig_play_count", "view_count"); v.Type == gjson.Number {
		n := v.Int()
		p.PlayCount = &n
	}
	p.Hashtags, p.Mentions = CaptionTags(p.Caption)
	if l := m.Get("location"); l.IsObject() {
		loc := &igv1.Location{Pk: walk.Int64(l.Get("pk")), Name: l.Get("name").String()}
		if v := l.Get("lat"); v.Type == gjson.Number {
			f := v.Float()
			loc.Lat = &f
		}
		if v := l.Get("lng"); v.Type == gjson.Number {
			f := v.Float()
			loc.Lng = &f
		}
		p.Location = loc
	}
	p.Usertags = usertags(m.Get("usertags.in"), 0)
	for _, c := range m.Get("coauthor_producers").Array() {
		co := &igv1.Coauthor{UserPk: walk.Int64(c.Get("pk")), Username: c.Get("username").String(),
			FullName: c.Get("full_name").String(), ProfilePicUrl: c.Get("profile_pic_url").String()}
		if v := c.Get("is_verified"); v.Exists() {
			b := v.Bool()
			co.IsVerified = &b
		}
		p.Coauthors = append(p.Coauthors, co)
	}
	if mi := m.Get("clips_metadata.music_info"); mi.IsObject() {
		p.Music = &igv1.Music{
			Title:   walk.First(mi, "music_asset_info.title", "title").String(),
			Artist:  walk.First(mi, "music_asset_info.display_artist", "display_artist").String(),
			AudioId: walk.First(mi, "music_asset_info.audio_cluster_id", "music_asset_info.audio_asset_id", "audio_asset_id").String(),
		}
	} else if snd := m.Get("clips_metadata.original_sound_info"); snd.IsObject() {
		p.Music = &igv1.Music{
			Title: snd.Get("original_audio_title").String(), Artist: snd.Get("ig_artist.username").String(),
			AudioId: walk.First(snd, "audio_asset_id", "audio_id").String(), OriginalAudio: true,
			ArtistPk: walk.Int64(walk.First(snd, "ig_artist.pk", "ig_artist.id")),
		}
		// A user's id is the pk here, but elsewhere it can be the
		// 17-digit Graph API id (17841…), which names no account of ours.
		if p.Music.ArtistPk >= 1e16 {
			p.Music.ArtistPk = 0
		}
	}
	for _, t := range m.Get("related_topic_pills").Array() {
		if n := walk.First(t, "topic_name", "name").String(); n != "" {
			p.Topics = append(p.Topics, n)
		}
	}
	p.VideoDurationMs = durationMS(m)
	if code != "" {
		kind := "p"
		if p.ProductType == "clips" {
			kind = "reel"
		}
		p.Permalink = strings.TrimRight(base, "/") + "/" + kind + "/" + code + "/"
	}
	mc := MediaCtx{UserPK: p.OwnerPk, MediaPK: pk, OwnerType: "post", PostTakenAt: takenAt, AltText: p.AccessibilityCaption}
	var media []*igv1.Media
	children := m.Get("carousel_media").Array()
	if len(children) == 0 {
		media = Renditions(m, mc)
	} else if cover := Renditions(m, mc); len(cover) > 0 {
		// The carousel's own cover image, when it has one apart from its
		// first child.
		media = append(media, cover...)
	}
	for i, c := range children {
		cpk := walk.Int64(gjson.Parse(`"` + strings.SplitN(c.Get("pk").String(), "_", 2)[0] + `"`))
		parent := pk
		cmc := mc
		cmc.MediaPK, cmc.ParentMediaPK, cmc.Position, cmc.AltText = cpk, &parent, int32(i), c.Get("accessibility_caption").String()
		cm := Renditions(c, cmc)
		child := &igv1.CarouselChild{MediaPk: cpk, Position: int32(i), MediaType: igv1.MediaType(walk.Int64(c.Get("media_type"))),
			AccessibilityCaption: cmc.AltText}
		for _, x := range cm {
			child.MediaIds = append(child.MediaIds, x.MediaId)
		}
		p.Children = append(p.Children, child)
		p.Usertags = append(p.Usertags, usertags(c.Get("usertags.in"), cpk)...)
		media = append(media, cm...)
	}
	for _, x := range media {
		p.MediaIds = append(p.MediaIds, x.MediaId)
	}
	if len(media) == 0 {
		rep.AddOptional("image_versions2")
	}
	return p, media
}

func usertags(in gjson.Result, child int64) []*igv1.UserTag {
	var out []*igv1.UserTag
	for _, t := range in.Array() {
		ut := &igv1.UserTag{UserPk: walk.Int64(t.Get("user.pk")), Username: t.Get("user.username").String(), ChildMediaPk: child,
			FullName: t.Get("user.full_name").String(), ProfilePicUrl: t.Get("user.profile_pic_url").String()}
		if v := t.Get("user.is_verified"); v.Exists() {
			b := v.Bool()
			ut.IsVerified = &b
		}
		if pos := t.Get("position").Array(); len(pos) == 2 {
			x, y := pos[0].Float(), pos[1].Float()
			ut.X, ut.Y = &x, &y
		}
		if ut.UserPk != 0 || ut.Username != "" {
			out = append(out, ut)
		}
	}
	return out
}

// durationMS is a video's length: video_duration (seconds) or, as on the
// post pages the probe read, the DASH manifest's duration.
func durationMS(m gjson.Result) int64 {
	if v := m.Get("video_duration"); v.Type == gjson.Number && v.Float() > 0 {
		return int64(math.Round(v.Float() * 1000))
	}
	g := dashRe.FindStringSubmatch(m.Get("video_dash_manifest").String())
	if g == nil {
		return 0
	}
	h, _ := strconv.ParseFloat(g[1], 64)
	mi, _ := strconv.ParseFloat(g[2], 64)
	s, _ := strconv.ParseFloat(g[3], 64)
	return int64(math.Round((h*3600 + mi*60 + s) * 1000))
}

// pkTime is a timestamp from a media pk, or nil.
func pkTime(pk string) *timestamppb.Timestamp {
	if t := TakenAtFromPK(pk); !t.IsZero() {
		return timestamppb.New(t)
	}
	return nil
}

// CaptionTags are the hashtags and the accounts mentioned in a caption, in
// lower case.
func CaptionTags(caption string) (hashtags, mentions []string) {
	seen := map[string]bool{}
	for _, h := range hashtagRe.FindAllStringSubmatch(caption, -1) {
		if t := strings.ToLower(h[1]); !seen[t] {
			seen[t] = true
			hashtags = append(hashtags, t)
		}
	}
	for _, m := range mentionRe.FindAllStringSubmatch(caption, -1) {
		mentions = append(mentions, strings.ToLower(strings.TrimRight(m[1], ".")))
	}
	return hashtags, mentions
}
