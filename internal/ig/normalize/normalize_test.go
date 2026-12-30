package normalize

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/abdullah95k/securebrand-contracts/conformance"
	contentv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/content/v1"
	discoveryv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/discovery/v1"

	commonv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/common/v1"
	igv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/ig/v1"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/topics"
)

var at = time.Date(2026, 11, 4, 9, 0, 0, 0, time.UTC)

func obs() *commonv1.Observation {
	return &commonv1.Observation{EventId: "ev", ObservedAt: timestamppb.New(at), Platform: commonv1.Platform_PLATFORM_INSTAGRAM,
		Version: at.UnixMicro(), Collector: "igs", CollectorVersion: "v1.2.3", RawRef: "s3://raw/k#1",
		QueryName: "grid", DocId: "1234", ParserVersion: 3, JobIds: []string{"job-1"}, Mode: commonv1.CrawlMode_CRAWL_MODE_FULL}
}

func i64(n int64) *int64 { return &n }

// conform checks every event as production does (REQ-019 item 1.10), and
// that it goes to its type's topic.
func conform(t *testing.T, outs []Out) {
	t.Helper()
	opt := conformance.Options{Production: true}
	for _, o := range outs {
		var err error
		var want string
		switch m := o.Msg.(type) {
		case *contentv1.Account:
			err, want = conformance.Account(m, opt), topics.ContentAccount
		case *contentv1.AccountSnapshot:
			err, want = conformance.AccountSnapshot(m, opt), topics.ContentAccountSnapshot
		case *contentv1.Post:
			err, want = conformance.Post(m, opt), topics.ContentPost
		case *contentv1.Comment:
			err, want = conformance.Comment(m, opt), topics.ContentComment
		case *contentv1.Metrics:
			err, want = conformance.Metrics(m, opt), topics.ContentMetrics
		case *contentv1.Media:
			err, want = conformance.Media(m, opt), topics.ContentMedia
		case *contentv1.Playlist:
			err, want = conformance.Playlist(m, opt), topics.ContentPlaylist
		case *discoveryv1.Candidate:
			err, want = conformance.Candidate(m, opt), topics.DiscoveryCandidate
		case *contentv1.Audio:
			// The contract has no Audio check yet: its envelope, and a
			// lossless round trip (as tks does).
			err, want = conformance.Envelope(m.Envelope, "audio", opt).Err(), topics.ContentAudio
			b, _ := proto.Marshal(m)
			var back contentv1.Audio
			if uerr := proto.Unmarshal(b, &back); uerr != nil || !proto.Equal(&back, m) {
				t.Errorf("audio does not round-trip: %v", uerr)
			}
		default:
			t.Fatalf("unexpected %T", o.Msg)
		}
		if err != nil {
			t.Errorf("%T not conformant: %v", o.Msg, err)
		}
		if o.Topic != want {
			t.Errorf("%T on %s, want %s", o.Msg, o.Topic, want)
		}
	}
}

func one[T proto.Message](t *testing.T, outs []Out) (T, Out) {
	t.Helper()
	var got []Out
	for _, o := range outs {
		if _, ok := o.Msg.(T); ok {
			got = append(got, o)
		}
	}
	if len(got) != 1 {
		var zero T
		t.Fatalf("%d %T events, want 1: %v", len(got), zero, outs)
	}
	return got[0].Msg.(T), got[0]
}

// The envelope: platform ig, the kind, an ig:<kind>:<native> ID, the
// observation's time and version, a SHA-256 hash and event ID, and the
// provenance (collector, "<query>:<n>" parser version, operation and doc_id,
// jobs, logged-out scraping, the crawl mode and the raw response).
func checkEnvelope(t *testing.T, e *contentv1.Envelope, kind, id string) {
	t.Helper()
	pv := e.GetProvenance()
	if e.Platform != "ig" || e.Kind != kind || e.Id != id || e.Version != at.UnixMicro() || !e.ObservedAt.AsTime().Equal(at) ||
		len(e.ContentHash) != 64 || len(e.EventId) != 64 || pv.Collector != "igs" || pv.CollectorVersion != "v1.2.3" ||
		pv.ParserVersion != "grid:3" || pv.SourceOperation != "grid" || pv.SourceVariant != "1234" ||
		!slices.Equal(pv.JobIds, []string{"job-1"}) || pv.Acquisition != contentv1.Acquisition_ACQUISITION_SCRAPED_LOGGED_OUT ||
		pv.Mode != contentv1.CrawlMode_CRAWL_MODE_FULL || pv.RawRef != "s3://raw/k#1" {
		t.Fatalf("envelope %v", e)
	}
}

// A profile becomes an account (bio with spans, every link with its domain
// and platform, the linked Facebook page, verified, extras) and a snapshot
// with its counts. Type and business stay unset: Instagram doesn't say
// logged out.
func TestProfileToAccountAndSnapshot(t *testing.T) {
	outs := Map(&igv1.Profile{Obs: obs(), UserPk: 42, Username: "brand", FullName: "Brand", Biography: "Baghdad shop #بغداد @partner",
		BioLinks:           []*igv1.BioLink{{Url: "https://shop.brand.iq/x", Title: "site"}, {Url: "https://youtube.com/@brand"}},
		ExternalUrl:        "https://brand.iq",
		LinkedFacebookPage: "Brand Page", LinkedFacebookPageId: "540790833730240", IsVerified: true, Category: "Shop", IsBusiness: true,
		FollowerCount: i64(1000), FollowingCount: i64(10), MediaCount: i64(55), Pronouns: "they", HighlightCount: proto.Int32(3),
		Status: igv1.ProfileStatus_PROFILE_STATUS_ACTIVE})
	conform(t, outs)
	a, ao := one[*contentv1.Account](t, outs)
	checkEnvelope(t, a.Envelope, "account", "ig:account:42")
	if ao.Key != "ig:account:42" || a.Handle != "brand" || a.DisplayName != "Brand" || a.Url != "https://www.instagram.com/brand/" ||
		!a.GetVerified() || a.GetIsPrivate() || a.IsBusiness != nil || a.Type != contentv1.AccountType_ACCOUNT_TYPE_UNSPECIFIED ||
		!slices.Equal(a.Categories, []string{"Shop"}) || a.Status.GetAvailability() != contentv1.Availability_AVAILABILITY_VISIBLE {
		t.Fatalf("account %v", a)
	}
	if len(a.Bio.GetSpans()) != 2 || a.Bio.Spans[0].Value != "بغداد" || a.Bio.Spans[1].Value != "partner" {
		t.Errorf("bio spans %v", a.Bio.GetSpans())
	}
	want := []struct {
		url, domain, platform string
		source                contentv1.LinkSource
	}{
		{"https://shop.brand.iq/x", "brand.iq", "", contentv1.LinkSource_LINK_SOURCE_BIO},
		{"https://youtube.com/@brand", "youtube.com", "yt", contentv1.LinkSource_LINK_SOURCE_BIO},
		{"https://brand.iq", "brand.iq", "", contentv1.LinkSource_LINK_SOURCE_WEBSITE_FIELD},
		{"https://www.facebook.com/540790833730240", "facebook.com", "fb", contentv1.LinkSource_LINK_SOURCE_LINKED_ACCOUNT},
	}
	if len(a.Links) != len(want) {
		t.Fatalf("links %v", a.Links)
	}
	for i, w := range want {
		l := a.Links[i]
		if l.Url != w.url || l.Domain != w.domain || l.TargetPlatform != w.platform || l.Source != w.source {
			t.Errorf("link %d: %v, want %+v", i, l, w)
		}
	}
	if fb := a.Links[3]; fb.TargetId != "540790833730240" || fb.Title != "Brand Page" {
		t.Errorf("the linked Facebook page: %v", fb)
	}
	if a.Extras.GetFields()["ig.pronouns"].GetStringValue() != "they" || a.Extras.GetFields()["ig.highlight_count"].GetNumberValue() != 3 {
		t.Errorf("extras %v", a.Extras)
	}
	s, so := one[*contentv1.AccountSnapshot](t, outs)
	checkEnvelope(t, s.Envelope, "account_snapshot", "ig:account:42")
	c := s.Counts
	if so.Key != "ig:account:42" || c.Followers.GetValue() != 1000 || c.Following.GetValue() != 10 || c.Posts.GetValue() != 55 ||
		c.Followers.Exactness != contentv1.CountExactness_COUNT_EXACTNESS_EXACT || a.Counts != nil {
		t.Errorf("snapshot %v; account counts %v", s, a.Counts)
	}
}

// Private: the account, private, its status private. Gone: a partial event
// with only the status. Erased: nothing.
func TestProfileStatuses(t *testing.T) {
	outs := Map(&igv1.Profile{Obs: obs(), UserPk: 7, Username: "p", IsPrivate: true, Status: igv1.ProfileStatus_PROFILE_STATUS_PRIVATE})
	conform(t, outs)
	a, _ := one[*contentv1.Account](t, outs)
	if !a.GetIsPrivate() || a.Status.Availability != contentv1.Availability_AVAILABILITY_PRIVATE {
		t.Errorf("private %v", a)
	}
	outs = Map(&igv1.Profile{Obs: obs(), UserPk: 8, RequestedRef: "u:gone", Status: igv1.ProfileStatus_PROFILE_STATUS_UNAVAILABLE})
	conform(t, outs)
	a, _ = one[*contentv1.Account](t, outs)
	if !a.Envelope.Partial || a.Status.Availability != contentv1.Availability_AVAILABILITY_UNAVAILABLE || a.Handle != "" {
		t.Errorf("unavailable %v", a)
	}
	if outs := Map(&igv1.Profile{Obs: obs(), UserPk: 9, Status: igv1.ProfileStatus_PROFILE_STATUS_SUPPRESSED}); len(outs) != 0 {
		t.Errorf("an erased profile published %v", outs)
	}
}

// Each Instagram kind gets the README's type and subtype.
func TestPostTypes(t *testing.T) {
	for _, c := range []struct {
		media   igv1.MediaType
		product string
		typ     contentv1.PostType
		sub     string
		url     string
	}{
		{igv1.MediaType_MEDIA_TYPE_PHOTO, "feed", contentv1.PostType_POST_TYPE_POST, "photo", "/p/C1/"},
		{igv1.MediaType_MEDIA_TYPE_CAROUSEL, "carousel_container", contentv1.PostType_POST_TYPE_POST, "carousel", "/p/C1/"},
		{igv1.MediaType_MEDIA_TYPE_VIDEO, "feed", contentv1.PostType_POST_TYPE_VIDEO, "video", "/p/C1/"},
		{igv1.MediaType_MEDIA_TYPE_VIDEO, "igtv", contentv1.PostType_POST_TYPE_VIDEO, "igtv", "/p/C1/"},
		{igv1.MediaType_MEDIA_TYPE_VIDEO, "clips", contentv1.PostType_POST_TYPE_SHORT_VIDEO, "reel", "/reel/C1/"},
	} {
		outs := Map(&igv1.Post{Obs: obs(), MediaPk: 5, Shortcode: "C1", OwnerPk: 42, TakenAt: timestamppb.New(at.Add(-time.Hour)),
			MediaType: c.media, ProductType: c.product, VideoDurationMs: 15000})
		conform(t, outs)
		p, _ := one[*contentv1.Post](t, outs)
		if p.Type != c.typ || p.Subtype != c.sub || p.Url != "https://www.instagram.com"+c.url {
			t.Errorf("%s %s: %v %q %s", c.media, c.product, p.Type, p.Subtype, p.Url)
		}
		if (c.typ == contentv1.PostType_POST_TYPE_POST) != (p.Video == nil) {
			t.Errorf("%s: video info %v", c.sub, p.Video)
		}
	}
}

// A post: its account, the caption with spans, mentions, tags, co-authors,
// place, audio, the AI label, flags and counts (a hidden like count has no
// value), visible, with replies unavailable logged out.
func TestPostToContent(t *testing.T) {
	outs := Map(&igv1.Post{Obs: obs(), MediaPk: 5, Shortcode: "C1", OwnerPk: 42, TakenAt: timestamppb.New(at.Add(-time.Hour)),
		MediaType: igv1.MediaType_MEDIA_TYPE_PHOTO, ProductType: "feed", Caption: "Hello #iraq with @friend.", Hashtags: []string{"iraq"},
		Mentions: []string{"friend"}, Usertags: []*igv1.UserTag{{UserPk: 9, Username: "tagged", X: proto.Float64(0.5), Y: proto.Float64(0.4)}},
		Coauthors: []*igv1.Coauthor{{UserPk: 42, Username: "owner"}, {UserPk: 11, Username: "collab"}},
		Location:  &igv1.Location{Pk: 77, Name: "Baghdad", Lat: proto.Float64(33.3), Lng: proto.Float64(44.4)},
		Music:     &igv1.Music{Title: "Song", Artist: "Artist", AudioId: "900"}, AiLabel: "AI info", IsPinned: proto.Bool(true),
		LikeCount: i64(3), CountsHidden: true, CommentCount: i64(4), Topics: []string{"Food"}})
	conform(t, outs)
	p, o := one[*contentv1.Post](t, outs)
	checkEnvelope(t, p.Envelope, "post", "ig:post:5")
	if o.Key != "ig:post:5" || p.AccountId != "ig:account:42" || p.Account.GetId() != "ig:account:42" ||
		p.PublishedAt.GetPrecision() != contentv1.TimePrecision_TIME_PRECISION_EXACT || p.Text.GetText() != "Hello #iraq with @friend." {
		t.Fatalf("post %v", p)
	}
	sp := p.Text.Spans
	if len(sp) != 2 || sp[0].Type != contentv1.SpanType_SPAN_TYPE_HASHTAG || sp[0].Offset != 6 || sp[0].Length != 5 ||
		sp[1].Type != contentv1.SpanType_SPAN_TYPE_MENTION || sp[1].Value != "friend" || sp[1].Unit != contentv1.OffsetUnit_OFFSET_UNIT_CODE_POINT {
		t.Errorf("spans %v", sp)
	}
	if len(p.Mentions) != 1 || len(p.Tagged) != 1 || p.Tagged[0].Id != "ig:account:9" || len(p.Coauthors) != 1 ||
		p.Coauthors[0].Handle != "collab" || p.Location.GetPlatformLocationId() != "77" || p.Audio.GetAudioId() != "ig:audio:900" ||
		!p.Labels.GetAiGenerated() || !p.Flags.GetPinned() || !slices.Equal(p.PlatformTopics, []string{"Food"}) {
		t.Errorf("post details %v", p)
	}
	if !p.Counts.Likes.GetHidden() || p.Counts.Likes.Value != nil || p.Counts.Comments.GetValue() != 4 {
		t.Errorf("counts %v", p.Counts)
	}
	if p.Status.Availability != contentv1.Availability_AVAILABILITY_VISIBLE || p.Coverage.RepliesAvailable == nil || p.Coverage.GetRepliesAvailable() {
		t.Errorf("status %v, coverage %v", p.Status, p.Coverage)
	}
	// No AI label: unknown, not "not AI".
	outs = Map(&igv1.Post{Obs: obs(), MediaPk: 6, OwnerPk: 42, TakenAt: timestamppb.New(at)})
	if p, _ := one[*contentv1.Post](t, outs); p.Labels != nil {
		t.Errorf("labels without Instagram's label: %v", p.Labels)
	}
}

// A walled post (E10) is restricted with what the grid gave and no counts;
// a post gone from a re-read is unavailable, one of a private account
// private. All are partial, so stored content isn't blanked.
func TestUnavailablePosts(t *testing.T) {
	for reason, want := range map[string]contentv1.Availability{
		"login_wall": contentv1.Availability_AVAILABILITY_RESTRICTED, "not_found": contentv1.Availability_AVAILABILITY_UNAVAILABLE,
		"private": contentv1.Availability_AVAILABILITY_PRIVATE,
	} {
		outs := Map(&igv1.Post{Obs: obs(), MediaPk: 5, Shortcode: "C1", OwnerPk: 42, TakenAt: timestamppb.New(at), Caption: "x",
			LikeCount: i64(1), Status: igv1.PostStatus_POST_STATUS_UNAVAILABLE, StatusReason: reason})
		conform(t, outs)
		p, _ := one[*contentv1.Post](t, outs)
		if !p.Envelope.Partial || p.Status.Availability != want || p.Status.Reason != reason || p.Counts != nil || p.Text != nil ||
			p.PublishedAt == nil {
			t.Errorf("%s: %v", reason, p)
		}
	}
}

// A comment is keyed by its post and threads one level; its counts go to a
// comment metrics event keyed by the post. A deletion is a partial event; a
// redacted comment, nothing; a pseudonymized author is hidden.
func TestCommentToContent(t *testing.T) {
	outs := Map(&igv1.Comment{Obs: obs(), CommentPk: 100, MediaPk: 5, OwnerPk: 42, ParentCommentPk: i64(99), Text: "nice @brand",
		CreatedAt: timestamppb.New(at.Add(-time.Minute)), LikeCount: i64(2), ChildCommentCount: i64(0), IsOp: true,
		Author: &igv1.Author{UserPk: 9, Username: "fan", IsVerified: true, ProfilePicUrl: "https://cdn/p.jpg"}})
	conform(t, outs)
	c, co := one[*contentv1.Comment](t, outs)
	checkEnvelope(t, c.Envelope, "comment", "ig:comment:100")
	if co.Key != "ig:post:5" || c.PostId != "ig:post:5" || c.AccountId != "ig:account:42" || c.Depth != 1 ||
		c.ParentCommentId != "ig:comment:99" || c.RootCommentId != "ig:comment:99" || c.Author.GetAccount().GetId() != "ig:account:9" ||
		!c.Author.Account.GetVerified() || !c.Flags.GetByPostOwner() || c.Flags.Edited != nil || len(c.Text.GetSpans()) != 1 {
		t.Fatalf("comment %v", c)
	}
	m, mo := one[*contentv1.Metrics](t, outs)
	if mo.Key != "ig:post:5" || m.TargetKind != "comment" || m.ParentId != "ig:post:5" || m.Envelope.Id != "ig:comment:100" ||
		m.Counts.Likes.GetValue() != 2 {
		t.Errorf("comment metrics %v (key %s)", m, mo.Key)
	}
	outs = Map(&igv1.Comment{Obs: obs(), CommentPk: 101, MediaPk: 5, OwnerPk: 42, Status: igv1.CommentStatus_COMMENT_STATUS_DELETED})
	conform(t, outs)
	d, _ := one[*contentv1.Comment](t, outs)
	if !d.Envelope.Partial || d.Status.Availability != contentv1.Availability_AVAILABILITY_DELETED || d.Text != nil || d.Status.Since == nil {
		t.Errorf("deleted %v", d)
	}
	if outs := Map(&igv1.Comment{Obs: obs(), CommentPk: 102, MediaPk: 5, Redacted: true}); len(outs) != 0 {
		t.Errorf("a redacted comment published %v", outs)
	}
	outs = Map(&igv1.Comment{Obs: obs(), CommentPk: 103, MediaPk: 5, OwnerPk: 42, Text: "x", CreatedAt: timestamppb.New(at),
		Author: &igv1.Author{AuthorKey: []byte{1}}})
	conform(t, outs)
	if h, _ := one[*contentv1.Comment](t, outs); !h.Author.GetHidden() || h.Author.Account != nil {
		t.Errorf("pseudonymized author %v", h.Author)
	}
}

// Post metrics: the post's counts at their capture time, its account as the
// parent, keyed by the post.
func TestPostMetrics(t *testing.T) {
	captured := at.Add(time.Minute)
	outs := Map(&igv1.PostMetrics{Obs: obs(), MediaPk: 5, OwnerPk: 42, CapturedAt: timestamppb.New(captured), LikeCount: i64(10),
		CommentCount: i64(2), PlayCount: i64(300)})
	conform(t, outs)
	m, o := one[*contentv1.Metrics](t, outs)
	if o.Key != "ig:post:5" || m.TargetKind != "post" || m.ParentId != "ig:account:42" || m.Envelope.Id != "ig:post:5" ||
		!m.Envelope.ObservedAt.AsTime().Equal(captured) || m.Envelope.Version != captured.UnixMicro() || m.Counts.Views.GetValue() != 300 {
		t.Errorf("post metrics %v", m)
	}
}

// Event IDs: the same observation maps to the same ID (a redelivery is a
// repeat), a later one to another. A post's content hash ignores its
// counts; a metrics hash is its counts.
func TestEventIDsAndHashes(t *testing.T) {
	base := &igv1.Post{Obs: obs(), MediaPk: 5, OwnerPk: 42, TakenAt: timestamppb.New(at), Caption: "x", LikeCount: i64(1)}
	a, _ := one[*contentv1.Post](t, Map(base))
	b, _ := one[*contentv1.Post](t, Map(proto.Clone(base)))
	if a.Envelope.EventId != b.Envelope.EventId {
		t.Error("a redelivered observation got a new event ID")
	}
	more := proto.Clone(base).(*igv1.Post)
	more.LikeCount = i64(99)
	c, _ := one[*contentv1.Post](t, Map(more))
	if c.Envelope.ContentHash != a.Envelope.ContentHash {
		t.Error("a count changed the post's content hash")
	}
	later := proto.Clone(base).(*igv1.Post)
	later.Obs.ObservedAt = timestamppb.New(at.Add(time.Hour))
	d, _ := one[*contentv1.Post](t, Map(later))
	if d.Envelope.EventId == a.Envelope.EventId {
		t.Error("a later observation kept the event ID")
	}
	m1, _ := one[*contentv1.Metrics](t, Map(&igv1.PostMetrics{Obs: obs(), MediaPk: 5, OwnerPk: 42, LikeCount: i64(1)}))
	m2, _ := one[*contentv1.Metrics](t, Map(&igv1.PostMetrics{Obs: obs(), MediaPk: 5, OwnerPk: 42, LikeCount: i64(2)}))
	if m1.Envelope.ContentHash == m2.Envelope.ContentHash {
		t.Error("different counts hashed the same")
	}
}

// The volume rule: Metrics are published when a count changed, and once a
// day while the item is still read; everything else always passes.
func TestVolumeRule(t *testing.T) {
	v := &MemVolume{}
	ctx := context.Background()
	read := func(likes int64, when time.Time) []Out {
		o := obs()
		o.ObservedAt = timestamppb.New(when)
		return append(Map(&igv1.PostMetrics{Obs: o, MediaPk: 5, OwnerPk: 42, LikeCount: i64(likes)}),
			Map(&igv1.Post{Obs: o, MediaPk: 5, OwnerPk: 42, TakenAt: timestamppb.New(at)})...)
	}
	count := func(outs []Out) int {
		k := 0
		for _, o := range outs {
			if _, ok := o.Msg.(*contentv1.Metrics); ok {
				k++
			}
		}
		return k
	}
	for i, c := range []struct {
		likes int64
		when  time.Time
		want  int
	}{
		{1, at, 1},                     // first sight
		{1, at.Add(time.Hour), 0},      // unchanged, same day
		{2, at.Add(2 * time.Hour), 1},  // changed
		{2, at.Add(24 * time.Hour), 1}, // unchanged, a new day
		{2, at.Add(25 * time.Hour), 0}, // unchanged again
	} {
		outs := Filter(ctx, v, read(c.likes, c.when))
		if count(outs) != c.want || len(outs) != c.want+1 {
			t.Errorf("step %d: %d metrics of %d events, want %d metrics and the post", i, count(outs), len(outs), c.want)
		}
	}
}

// failingVolume is a volume store that never answers.
type failingVolume struct{}

func (failingVolume) Publish(context.Context, string, string, string) (bool, error) {
	return false, errors.New("valkey down")
}

// A volume store that fails lets the counts through: a repeat costs a row,
// a dropped change would lose a count.
func TestVolumeRuleFailsOpen(t *testing.T) {
	outs := Map(&igv1.PostMetrics{Obs: obs(), MediaPk: 5, OwnerPk: 42, LikeCount: i64(1)})
	if got := Filter(context.Background(), failingVolume{}, outs); len(got) != len(outs) || len(got) == 0 {
		t.Fatalf("kept %d of %d events with the store down", len(got), len(outs))
	}
}

// Spans: hashtags in any script, mentions with dots and underscores, a
// sentence's dot after a mention left out, an e-mail address no mention.
func TestSpans(t *testing.T) {
	got := spans("#كربلاء mail a@b.iq, ask @the_shop.iq. #2026 x#no")
	var vals []string
	for _, s := range got {
		vals = append(vals, s.Value)
	}
	if want := []string{"كربلاء", "the_shop.iq", "2026"}; !slices.Equal(vals, want) {
		t.Errorf("spans %v, want %v", vals, want)
	}
	if got[0].Offset != 0 || got[0].Length != 7 {
		t.Errorf("first span at %d+%d", got[0].Offset, got[0].Length)
	}
}

// Topics that aren't content (jobs) give nothing, and a record
// that doesn't decode is an error.
func TestRecord(t *testing.T) {
	b, _ := proto.Marshal(&igv1.Post{Obs: obs(), MediaPk: 5, OwnerPk: 42, TakenAt: timestamppb.New(at)})
	if outs, err := Record(topics.Post, b); err != nil || len(outs) != 1 {
		t.Fatalf("post: %v %v", outs, err)
	}
	if outs, err := Record(topics.Job, b); err != nil || outs != nil {
		t.Errorf("job: %v %v", outs, err)
	}
	if _, err := Record(topics.Post, []byte{0xff}); err == nil {
		t.Error("garbage decoded")
	}
}

// Media (REQ-019 slice 2): a post's photo, a carousel child owned by its
// post, a comment's GIF and a profile picture, each with its type and role;
// highlight media waits for slice 3. Re-signed CDN URLs keep the hash.
func TestMediaToContent(t *testing.T) {
	const id = "0b5c4f0e-1111-5222-8333-444455556666"
	photo := &igv1.Media{Obs: obs(), MediaId: id, SourceMediaId: "77", Kind: commonv1.MediaKind_MEDIA_KIND_PHOTO, Variant: "original",
		OwnerType: "post", UserPk: 42, MediaPk: 77, ParentMediaPk: i64(5), Position: 2, SourceUrl: "https://cdn.example.invalid/a.jpg?oe=1",
		SourceExpiresAt: timestamppb.New(at.Add(time.Hour)), Width: 1080, Height: 1350, Mime: "image/jpeg", AltText: "a photo"}
	outs := Map(photo)
	conform(t, outs)
	m, o := one[*contentv1.Media](t, outs)
	checkEnvelope(t, m.Envelope, "media", "ig:media:"+id)
	if o.Key != "ig:media:"+id || m.OwnerId != "ig:post:5" || m.OwnerKind != "post" || m.Type != contentv1.MediaType_MEDIA_TYPE_IMAGE ||
		m.Role != contentv1.MediaRole_MEDIA_ROLE_CONTENT || m.PlatformKind != "carousel_child" || m.Position != 2 ||
		m.PlatformMediaId != "77" || m.GetWidth() != 1080 || m.DurationMs != nil || m.AltText != "a photo" {
		t.Errorf("photo: key %s, %+v", o.Key, m)
	}
	resigned := proto.Clone(photo).(*igv1.Media)
	resigned.SourceUrl, resigned.SourceExpiresAt = "https://cdn.example.invalid/a.jpg?oe=2", timestamppb.New(at.Add(2*time.Hour))
	if again, _ := one[*contentv1.Media](t, Map(resigned)); again.Envelope.ContentHash != m.Envelope.ContentHash {
		t.Error("a re-signed URL changed the content hash")
	}
	for _, c := range []struct {
		m           *igv1.Media
		owner       string
		typ         contentv1.MediaType
		role        contentv1.MediaRole
		publishedAs bool
	}{
		{&igv1.Media{Obs: obs(), MediaId: id, Kind: commonv1.MediaKind_MEDIA_KIND_COMMENT_GIF, OwnerType: "comment", UserPk: 42, MediaPk: 5, CommentPk: i64(100)},
			"ig:comment:100", contentv1.MediaType_MEDIA_TYPE_GIF, contentv1.MediaRole_MEDIA_ROLE_ATTACHMENT, true},
		{&igv1.Media{Obs: obs(), MediaId: id, Kind: commonv1.MediaKind_MEDIA_KIND_PROFILE_PIC, OwnerType: "profile", UserPk: 42},
			"ig:account:42", contentv1.MediaType_MEDIA_TYPE_IMAGE, contentv1.MediaRole_MEDIA_ROLE_PROFILE_PICTURE, true},
		{&igv1.Media{Obs: obs(), MediaId: id, Kind: commonv1.MediaKind_MEDIA_KIND_REEL, OwnerType: "post", UserPk: 42, MediaPk: 9, DurationMs: 15000},
			"ig:post:9", contentv1.MediaType_MEDIA_TYPE_VIDEO, contentv1.MediaRole_MEDIA_ROLE_CONTENT, true},
		{&igv1.Media{Obs: obs(), MediaId: id, Kind: commonv1.MediaKind_MEDIA_KIND_HIGHLIGHT, OwnerType: "highlight", UserPk: 42, MediaPk: 9}, "", 0, 0, false},
	} {
		outs := Map(c.m)
		if !c.publishedAs {
			if len(outs) != 0 {
				t.Errorf("%v published %v", c.m.Kind, outs)
			}
			continue
		}
		conform(t, outs)
		got, _ := one[*contentv1.Media](t, outs)
		if got.OwnerId != c.owner || got.Type != c.typ || got.Role != c.role {
			t.Errorf("%v: owner %s type %v role %v", c.m.Kind, got.OwnerId, got.Type, got.Role)
		}
	}
	if id2, ok := NativeMediaID("ig:media:" + id); !ok || id2 != id {
		t.Errorf("NativeMediaID: %q %v", id2, ok)
	}
	if _, ok := NativeMediaID("tt:media:" + id); ok {
		t.Error("another platform's media ID taken for igs's")
	}
}

// Highlights become a Playlist of type highlight (REQ-019 slice 3), with
// their count but no items until the story posts are published.
func TestHighlightToPlaylist(t *testing.T) {
	outs := Map(&igv1.Highlight{Obs: obs(), HighlightId: 1790, UserPk: 42, Title: "Trips #iraq", ItemCount: 3,
		Items: []*igv1.HighlightItem{{ItemPk: 1}, {ItemPk: 2}, {ItemPk: 3}}})
	conform(t, outs)
	p, o := one[*contentv1.Playlist](t, outs)
	checkEnvelope(t, p.Envelope, "playlist", "ig:playlist:1790")
	if o.Key != "ig:playlist:1790" || p.AccountId != "ig:account:42" || p.Type != contentv1.PlaylistType_PLAYLIST_TYPE_HIGHLIGHT ||
		p.Title.GetText() != "Trips #iraq" || p.ItemCount.GetValue() != 3 || len(p.Items) != 0 ||
		p.Url != "https://www.instagram.com/stories/highlights/1790/" {
		t.Errorf("playlist: key %s %+v", o.Key, p)
	}
	if outs := Map(&igv1.Highlight{Obs: obs(), UserPk: 42}); len(outs) != 0 {
		t.Errorf("a highlight without an ID published %v", outs)
	}
}

// A post's sound is published as Audio, keyed by its ID; the post points
// at it with the same contract ID.
func TestPostAudio(t *testing.T) {
	outs := Map(&igv1.Post{Obs: obs(), MediaPk: 5, OwnerPk: 42, TakenAt: timestamppb.New(at),
		Music: &igv1.Music{Title: "Song", Artist: "Band", AudioId: "900", OriginalAudio: true}})
	conform(t, outs)
	a, o := one[*contentv1.Audio](t, outs)
	p, _ := one[*contentv1.Post](t, outs)
	checkEnvelope(t, a.Envelope, "audio", "ig:audio:900")
	if o.Key != "ig:audio:900" || p.Audio.GetAudioId() != a.Envelope.Id || a.Title != "Song" || a.Artist != "Band" ||
		!a.GetOriginal() || a.Url != "https://www.instagram.com/reels/audio/900/" {
		t.Errorf("audio: key %s %+v", o.Key, a)
	}
	// An original sound's maker, by ID alone; none for a licensed track.
	for _, c := range []struct {
		m    *igv1.Music
		want string
	}{
		{&igv1.Music{Artist: "maker", AudioId: "900", OriginalAudio: true, ArtistPk: 77}, "ig:account:77"},
		{&igv1.Music{AudioId: "900", OriginalAudio: true, ArtistPk: -5, ArtistErasedId: "ig:account:erased:abc"}, "ig:account:erased:abc"},
		{&igv1.Music{Artist: "maker", AudioId: "900", OriginalAudio: true}, ""},
		{&igv1.Music{Artist: "Band", AudioId: "900", ArtistPk: 77}, ""},
	} {
		outs := Map(&igv1.Post{Obs: obs(), MediaPk: 5, OwnerPk: 42, TakenAt: timestamppb.New(at), Music: c.m})
		conform(t, outs)
		p, _ := one[*contentv1.Post](t, outs)
		a, _ := one[*contentv1.Audio](t, outs)
		if p.Audio.GetAuthorId() != c.want || a.Author.GetId() != c.want || a.Author.GetHandle() != "" || (c.want == "") != (a.Author == nil) {
			t.Errorf("%v: maker %q on the post, %v on the sound, want %q", c.m, p.Audio.GetAuthorId(), a.Author, c.want)
		}
	}
	if outs := Map(&igv1.Post{Obs: obs(), MediaPk: 5, OwnerPk: 42, Music: &igv1.Music{Title: "untitled"}}); len(outs) != 1 {
		t.Errorf("a sound without an ID published %d events", len(outs)-1)
	}
}

// A profile's newest story and Threads hint go to the account's registered
// extras (REQ-019 item 4.4); unknown, they are left out.
func TestProfileActivityExtras(t *testing.T) {
	yes := true
	outs := Map(&igv1.Profile{Obs: obs(), UserPk: 42, Username: "brand", LatestStoryAt: timestamppb.New(at.Add(-time.Hour)), ThreadsBadge: &yes})
	conform(t, outs)
	a, _ := one[*contentv1.Account](t, outs)
	x := a.Extras.AsMap()
	if x["ig.latest_story_at"] != at.Add(-time.Hour).Format(time.RFC3339) || x["ig.threads_badge"] != true {
		t.Errorf("extras %v", x)
	}
	a, _ = one[*contentv1.Account](t, Map(&igv1.Profile{Obs: obs(), UserPk: 42, Username: "brand"}))
	if x := a.Extras.AsMap(); x["ig.latest_story_at"] != nil || x["ig.threads_badge"] != nil {
		t.Errorf("unknown activity published: %v", x)
	}
}

// A profile's links to Facebook, TikTok and YouTube are candidates for
// those platforms' collectors, pending their decision; an Instagram link,
// or a platform with no collector, is not. The volume rule passes each
// once a day.
func TestLinkCandidates(t *testing.T) {
	prof := &igv1.Profile{Obs: obs(), UserPk: 42, Username: "brand",
		BioLinks:    []*igv1.BioLink{{Url: "https://youtube.com/@brand"}, {Url: "https://www.instagram.com/other/"}, {Url: "https://x.com/brand"}},
		ExternalUrl: "https://www.tiktok.com/@brand", LinkedFacebookPageId: "1234"}
	outs := Map(prof)
	conform(t, outs)
	got := map[string]*discoveryv1.Candidate{}
	for _, o := range outs {
		if c, ok := o.Msg.(*discoveryv1.Candidate); ok {
			got[o.Key] = c
		}
	}
	for key, platform := range map[string]string{"yt:url:https://youtube.com/@brand": "yt", "tt:url:https://www.tiktok.com/@brand": "tt",
		"fb:id:1234": "fb"} {
		c := got[key]
		if c == nil {
			t.Errorf("no candidate %s (have %v)", key, got)
			continue
		}
		if c.TargetPlatform != platform || c.SourcePlatform != "ig" || c.Source != discoveryv1.Source_SOURCE_PROFILE_LINK ||
			c.Outcome != discoveryv1.Outcome_OUTCOME_PENDING || c.FoundBy != "igs" || len(c.Evidence) != 1 ||
			c.Evidence[0].ContentId != "ig:account:42" {
			t.Errorf("%s: %+v", key, c)
		}
	}
	if len(got) != 3 {
		t.Errorf("%d candidates, want 3 (no Instagram or X link)", len(got))
	}
	v := &MemVolume{}
	ctx := context.Background()
	count := func(outs []Out) int {
		n := 0
		for _, o := range outs {
			if _, ok := o.Msg.(*discoveryv1.Candidate); ok {
				n++
			}
		}
		return n
	}
	if n := count(Filter(ctx, v, Map(prof))); n != 3 {
		t.Errorf("first read passed %d candidates", n)
	}
	if n := count(Filter(ctx, v, Map(prof))); n != 0 {
		t.Errorf("a second read the same day passed %d candidates", n)
	}
}

// A post known from its account's list alone (ig.list_first) is a full event,
// so that consumers take its text at once: its time to the minute, no count
// (not 0) and its comments not read. Where the list didn't show the text it
// is partial; one that has none is not.
func TestListOnlyPost(t *testing.T) {
	for name, c := range map[string]struct {
		caption string
		unknown bool
	}{"text": {"news #iraq", false}, "no text": {"", false}, "text not shown": {"", true}} {
		in := &igv1.Post{Obs: obs(), MediaPk: 5, Shortcode: "C1", OwnerPk: 42, TakenAt: timestamppb.New(at.Add(30*time.Second + 250*time.Millisecond)),
			Caption: c.caption, MediaType: igv1.MediaType_MEDIA_TYPE_PHOTO, ProductType: "feed", ListOnly: true, TextUnknown: c.unknown}
		if c.caption != "" {
			in.Hashtags = []string{"iraq"}
		}
		outs := Map(in)
		conform(t, outs)
		p, _ := one[*contentv1.Post](t, outs)
		if len(outs) != 1 || p.Envelope.Partial != c.unknown || p.Envelope.Id != "ig:post:5" || p.Counts != nil || p.Text.GetText() != c.caption ||
			len(p.Hashtags) != len(in.Hashtags) || p.Url == "" || p.AccountId != "ig:account:42" ||
			p.Status.Availability != contentv1.Availability_AVAILABILITY_VISIBLE || p.Coverage.CommentsState != contentv1.CommentsState_COMMENTS_STATE_NOT_READ ||
			p.Coverage.Reason != "list_only" ||
			p.PublishedAt.Precision != contentv1.TimePrecision_TIME_PRECISION_MINUTE || !p.PublishedAt.At.AsTime().Equal(at.Add(30*time.Second).Truncate(time.Minute)) {
			t.Fatalf("%s: %d events, %v", name, len(outs), p)
		}
	}
}
