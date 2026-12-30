// Package emit publishes igs's entities (securebrand.ig.v1) to the ig.*.v1
// topics: it stamps each message's Observation (content hash and a stable
// event id), and applies the privacy rules to people (ADR 0005 §6):
// author keys, the pseudonymized mode and suppression.
package emit

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/zeebo/xxh3"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/common/v1"
	igv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/ig/v1"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/rawclean"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/topics"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/buildinfo"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/kafka"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/suppress"
)

// AuthorKey is the stable pseudonymous key of an Instagram user:
// HMAC-SHA256(key, "ig:user:" + pk), domain-separated from fbs's (ADR 0005
// §1). Usernames change; the pk does not.
func AuthorKey(key []byte, pk int64) []byte {
	if pk == 0 {
		return nil
	}
	m := hmac.New(sha256.New, key)
	m.Write([]byte("ig:user:" + strconv.FormatInt(pk, 10)))
	return m.Sum(nil)
}

// Source describes how entities were obtained.
type Source struct {
	JobID         string
	Query         string
	DocID         string
	ParserVersion uint32
	Mode          commonv1.CrawlMode
	// RawRef is where the response that carried the entity is kept
	// (rawsink), if it is.
	RawRef string
}

// Collector names igs in every event's envelope.
const Collector = "igs"

// Emitter publishes entities.
type Emitter struct {
	HMACKey      []byte
	Pseudonymize bool
	Suppression  *suppress.Suppression
	Now          func() time.Time
}

func (e *Emitter) now() time.Time {
	if e.Now != nil {
		return e.Now()
	}
	return time.Now().UTC()
}

var marshal = proto.MarshalOptions{Deterministic: true}

// stamp computes the content hash over msg without its observation and
// volatile CDN signatures, and sets a fresh Observation.
func (e *Emitter) stamp(src Source, entityKey string, msg proto.Message, set func(*commonv1.Observation)) {
	set(nil)
	b, _ := marshal.Marshal(hashable(msg))
	h := xxh3.Hash128(b).Bytes()
	ev := xxh3.Hash128(append([]byte(entityKey+"|"), h[:]...)).Bytes()
	var jobs []string
	if src.JobID != "" {
		jobs = []string{src.JobID}
	}
	now := e.now()
	_, native, _ := strings.Cut(entityKey, ":")
	set(&commonv1.Observation{
		EventId: hex.EncodeToString(ev[:]), ObservedAt: timestamppb.New(now), JobIds: jobs,
		QueryName: src.Query, DocId: src.DocID, ParserVersion: src.ParserVersion, ContentHash: h[:], Mode: src.Mode,
		Platform: commonv1.Platform_PLATFORM_INSTAGRAM, NativeId: native, Version: now.UnixMicro(),
		Collector: Collector, CollectorVersion: buildinfo.Version(), RawRef: src.RawRef,
	})
}

func key(n int64) string { return strconv.FormatInt(n, 10) }

// Profile publishes a profile (keyed by user pk) with its author key.
func (e *Emitter) Profile(ctx context.Context, b *kafka.Batch, src Source, p *igv1.Profile) error {
	p.AuthorKey = AuthorKey(e.HMACKey, p.UserPk)
	if _, ok := e.erasure(p.UserPk); ok {
		return nil // an erased person's profile is never stored again (D-098)
	}
	e.stamp(src, "profile:"+key(p.UserPk), p, func(o *commonv1.Observation) { p.Obs = o })
	return b.AddProto(ctx, topics.Profile, key(p.UserPk), p)
}

// Post publishes a post's detail and a metrics sample (keyed by media pk).
func (e *Emitter) Post(ctx context.Context, b *kafka.Batch, src Source, p *igv1.Post) error {
	e.replaceErased(p)
	e.stamp(src, "post:"+key(p.MediaPk), p, func(o *commonv1.Observation) { p.Obs = o })
	if err := b.AddProto(ctx, topics.Post, key(p.MediaPk), p); err != nil {
		return err
	}
	// An unavailable post (gone, or its page walled) was read without its
	// counts, and so was one known from a list only: it gets no sample,
	// never an empty one (REQ-008 fix 15).
	if p.Status == igv1.PostStatus_POST_STATUS_UNAVAILABLE || p.ListOnly {
		return nil
	}
	return e.Metrics(ctx, b, src, &igv1.PostMetrics{MediaPk: p.MediaPk, OwnerPk: p.OwnerPk, TakenAt: p.TakenAt,
		LikeCount: p.LikeCount, CommentCount: p.CommentCount, PlayCount: p.PlayCount, CountsHidden: p.CountsHidden})
}

// Metrics publishes an engagement sample (the persister stores it only
// when the counts changed).
func (e *Emitter) Metrics(ctx context.Context, b *kafka.Batch, src Source, m *igv1.PostMetrics) error {
	if x, ok := e.erasure(m.OwnerPk); ok && x.Replacement != "" {
		m.OwnerPk = x.Stand
	}
	m.CapturedAt = timestamppb.New(e.now())
	e.stamp(src, "post_metrics:"+key(m.MediaPk), m, func(o *commonv1.Observation) { m.Obs = o })
	return b.AddProto(ctx, topics.PostMetrics, key(m.MediaPk), m)
}

// Comment applies the privacy rules and publishes a comment (keyed by its
// post). It returns false when the comment was redacted.
func (e *Emitter) Comment(ctx context.Context, b *kafka.Batch, src Source, c *igv1.Comment) (bool, error) {
	keep := e.Privatize(c)
	e.stamp(src, "comment:"+key(c.CommentPk), c, func(o *commonv1.Observation) { c.Obs = o })
	return keep, b.AddProto(ctx, topics.Comment, key(c.MediaPk), c)
}

// CommentDeleted publishes that a stored comment is gone (a complete read
// of its post no longer returned it): the comment's keys, its creation
// time (stores that partition by it place the deletion beside the
// comment) and its status.
func (e *Emitter) CommentDeleted(ctx context.Context, b *kafka.Batch, src Source, c *igv1.Comment) error {
	d := &igv1.Comment{CommentPk: c.CommentPk, MediaPk: c.MediaPk, OwnerPk: c.OwnerPk, PostTakenAt: c.PostTakenAt,
		CreatedAt: c.CreatedAt, Status: igv1.CommentStatus_COMMENT_STATUS_DELETED}
	if x, ok := e.erasure(d.OwnerPk); ok && x.Replacement != "" {
		d.OwnerPk, d.OwnerErasedId = x.Stand, x.Replacement
	}
	e.stamp(src, "comment:"+key(c.CommentPk), d, func(o *commonv1.Observation) { d.Obs = o })
	return b.AddProto(ctx, topics.Comment, key(c.MediaPk), d)
}

// Erased reports an erased account, by its pk.
func (e *Emitter) Erased(userPk int64) bool {
	_, ok := e.erasure(userPk)
	return ok || e.Suppression.PageSuppressed(userPk)
}

// CleanRaw takes erased people out of a raw answer before it is kept
// (D-098).
func (e *Emitter) CleanRaw(line []byte) []byte {
	if !e.Suppression.Any() {
		return line
	}
	line, _ = rawclean.Who{ID: func(pk int64) (string, bool) {
		x, ok := e.erasure(pk)
		return x.Replacement, ok
	}}.Line(line)
	return line
}

// replaceErased puts an erased person's replacement id where the post names
// them, as owner, tagged account, co-author or its original sound's maker,
// with none of their personal fields (D-098). An erasure from before
// replacement ids drops them from the tags and co-authors instead.
func (e *Emitter) replaceErased(p *igv1.Post) {
	if x, ok := e.erasure(p.OwnerPk); ok && x.Replacement != "" {
		p.OwnerPk, p.OwnerErasedId = x.Stand, x.Replacement
		p.OwnerUsername, p.OwnerFullName, p.OwnerProfilePicUrl, p.OwnerIsVerified = "", "", "", nil
	}
	p.Usertags = slices.DeleteFunc(p.Usertags, func(t *igv1.UserTag) bool {
		x, ok := e.erasure(t.UserPk)
		if ok && x.Replacement != "" {
			*t = igv1.UserTag{UserPk: x.Stand, ErasedId: x.Replacement, X: t.X, Y: t.Y, ChildMediaPk: t.ChildMediaPk}
		}
		return ok && x.Replacement == ""
	})
	p.Coauthors = slices.DeleteFunc(p.Coauthors, func(c *igv1.Coauthor) bool {
		x, ok := e.erasure(c.UserPk)
		if ok && x.Replacement != "" {
			*c = igv1.Coauthor{UserPk: x.Stand, ErasedId: x.Replacement}
		}
		return ok && x.Replacement == ""
	})
	if m := p.Music; m.GetOriginalAudio() {
		if x, ok := e.erasure(m.ArtistPk); ok {
			m.Title, m.Artist, m.ArtistPk, m.ArtistErasedId = "", "", x.Stand, x.Replacement
		}
	}
}

// erasure returns userPk's replacement when the person is erased.
func (e *Emitter) erasure(userPk int64) (suppress.Erased, bool) {
	if userPk <= 0 {
		return suppress.Erased{}, false
	}
	return e.Suppression.Replacement(AuthorKey(e.HMACKey, userPk))
}

// Privatize sets the author key, applies the pseudonymized mode and
// redacts a suppressed author's comment. It returns false if redacted.
func (e *Emitter) Privatize(c *igv1.Comment) bool {
	if c.Author == nil {
		return true
	}
	if x, ok := e.erasure(c.OwnerPk); ok && x.Replacement != "" {
		c.OwnerPk, c.OwnerErasedId = x.Stand, x.Replacement
	}
	if c.Author.ErasedId != "" {
		return true // already replaced
	}
	c.Author.AuthorKey = AuthorKey(e.HMACKey, c.Author.UserPk)
	if x, ok := e.Suppression.Replacement(c.Author.AuthorKey); ok && x.Replacement != "" {
		// An erased person's comment keeps its text, under their
		// replacement id, with none of their personal fields (D-098).
		c.Author = &igv1.Author{UserPk: x.Stand, AuthorKey: c.Author.AuthorKey, ErasedId: x.Replacement}
		return true
	}
	if e.Suppression.AuthorSuppressed(c.Author.AuthorKey) {
		c.Author = &igv1.Author{AuthorKey: c.Author.AuthorKey}
		c.Text = ""
		c.Redacted = true
		return false
	}
	if e.Pseudonymize {
		c.Author = &igv1.Author{AuthorKey: c.Author.AuthorKey, IsVerified: c.Author.IsVerified}
	}
	return true
}

// Media publishes discovered media metadata (keyed by media id).
func (e *Emitter) Media(ctx context.Context, b *kafka.Batch, src Source, m *igv1.Media) error {
	e.stamp(src, "media:"+m.MediaId, m, func(o *commonv1.Observation) { m.Obs = o })
	return b.AddProto(ctx, topics.Media, m.MediaId, m)
}

// KeepMedia applies D-098 to a medium before it is published or
// downloaded: an erased person's profile picture is dropped (false); a
// medium they own otherwise gets their stand-in.
func (e *Emitter) KeepMedia(m *igv1.Media) bool {
	x, ok := e.erasure(m.UserPk)
	if !ok {
		return true
	}
	if m.OwnerType == "profile" || x.Replacement == "" {
		return false
	}
	m.UserPk = x.Stand
	return true
}

// Highlight publishes a highlight (keyed by its owner).
func (e *Emitter) Highlight(ctx context.Context, b *kafka.Batch, src Source, h *igv1.Highlight) error {
	e.stamp(src, "highlight:"+key(h.HighlightId), h, func(o *commonv1.Observation) { h.Obs = o })
	return b.AddProto(ctx, topics.Highlight, key(h.UserPk), h)
}

// hashable returns a copy of msg without volatile values: signed CDN URLs
// carry per-request expiry and signature parameters, and source expiries
// move with them, so they would change the hash on every scrape.
func hashable(msg proto.Message) proto.Message {
	c := proto.Clone(msg)
	strip(c.ProtoReflect())
	return c
}

func strip(m protoreflect.Message) {
	m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		switch {
		case fd.Name() == "source_expires_at":
			m.Clear(fd)
		case fd.IsList():
			l := v.List()
			for i := 0; i < l.Len(); i++ {
				if fd.Kind() == protoreflect.MessageKind {
					strip(l.Get(i).Message())
				} else if fd.Kind() == protoreflect.StringKind {
					l.Set(i, protoreflect.ValueOfString(stableURL(l.Get(i).String())))
				}
			}
		case fd.IsMap():
		case fd.Kind() == protoreflect.MessageKind:
			strip(v.Message())
		case fd.Kind() == protoreflect.StringKind:
			if s := v.String(); strings.Contains(s, "oe=") || strings.Contains(s, "_nc_") {
				m.Set(fd, protoreflect.ValueOfString(stableURL(s)))
			}
		}
		return true
	})
}

func stableURL(s string) string {
	if !strings.Contains(s, "?") {
		return s
	}
	u, err := url.Parse(s)
	if err != nil {
		return s
	}
	q := u.Query()
	if q.Get("oe") == "" && !strings.Contains(u.RawQuery, "_nc_") {
		return s
	}
	u.RawQuery = ""
	return u.String()
}
