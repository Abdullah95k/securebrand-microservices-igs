package normalize

import (
	"context"
	"testing"

	contentv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/content/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	igv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/ig/v1"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/topics"
)

func seenOf(outs []Out) map[string]*contentv1.Account {
	m := map[string]*contentv1.Account{}
	for _, o := range outs {
		if a, ok := o.Msg.(*contentv1.Account); ok && o.Seen {
			if o.Topic != topics.ContentAccount || !a.GetEnvelope().GetPartial() {
				panic("a seen account is not a partial content.account")
			}
			m[a.GetHandle()] = a
		}
	}
	return m
}

// D-027: a post names its owner, tagged accounts and co-authors as
// Instagram served them, and each becomes a partial account; a mention
// known only by handle gets none.
func TestPostIdentities(t *testing.T) {
	p := &igv1.Post{Obs: obs(), MediaPk: 11, Shortcode: "C1", OwnerPk: 1, TakenAt: timestamppb.New(at), Caption: "hi @fan_x", Mentions: []string{"fan_x"},
		OwnerUsername: "shop_a", OwnerFullName: "Shop A", OwnerProfilePicUrl: "https://cdn.example/a.jpg", OwnerIsVerified: proto.Bool(true),
		Usertags:  []*igv1.UserTag{{UserPk: 2, Username: "tag_b", FullName: "Tag B", ProfilePicUrl: "https://cdn.example/b.jpg", IsVerified: proto.Bool(false)}},
		Coauthors: []*igv1.Coauthor{{UserPk: 1, Username: "shop_a"}, {UserPk: 3, Username: "co_c", FullName: "Co C"}},
		Status:    igv1.PostStatus_POST_STATUS_VISIBLE}
	outs := Map(p)
	conform(t, outs)
	var post *contentv1.Post
	for _, o := range outs {
		if v, ok := o.Msg.(*contentv1.Post); ok {
			post = v
		}
	}
	a := post.GetAccount()
	if a.GetHandle() != "shop_a" || a.GetDisplayName() != "Shop A" || a.GetUrl() != "https://www.instagram.com/shop_a/" ||
		a.GetPictureUrl() != "https://cdn.example/a.jpg" || !a.GetVerified() || a.GetNativeId() != "1" || a.GetId() != "ig:account:1" {
		t.Errorf("owner ref %v", a)
	}
	if tg := post.GetTagged(); len(tg) != 1 || tg[0].GetDisplayName() != "Tag B" || tg[0].GetVerified() || tg[0].Verified == nil {
		t.Errorf("tagged %v", tg)
	}
	if co := post.GetCoauthors(); len(co) != 1 || co[0].GetDisplayName() != "Co C" {
		t.Errorf("co-authors %v", co)
	}
	s := seenOf(outs)
	if len(s) != 3 || s["shop_a"].GetDisplayName() != "Shop A" || s["tag_b"].GetDisplayName() != "Tag B" || s["co_c"] == nil {
		t.Fatalf("seen accounts %v", s)
	}
	if s["fan_x"] != nil {
		t.Error("a mention known only by handle got an account")
	}
	if s["shop_a"].GetEnvelope().GetId() != "ig:account:1" {
		t.Errorf("seen account id %q", s["shop_a"].GetEnvelope().GetId())
	}
}

// A comment's author carries its name, and becomes a partial account; a
// comment with no author served gets none.
func TestCommentIdentity(t *testing.T) {
	c := &igv1.Comment{Obs: obs(), CommentPk: 5, MediaPk: 11, OwnerPk: 1, Text: "nice", CreatedAt: timestamppb.New(at),
		Author: &igv1.Author{UserPk: 9, Username: "fan_y", FullName: "Fan Y", ProfilePicUrl: "https://cdn.example/y.jpg", IsVerified: true}}
	outs := Map(c)
	conform(t, outs)
	var cm *contentv1.Comment
	for _, o := range outs {
		if v, ok := o.Msg.(*contentv1.Comment); ok {
			cm = v
		}
	}
	if r := cm.GetAuthor().GetAccount(); r.GetDisplayName() != "Fan Y" || r.GetPictureUrl() != "https://cdn.example/y.jpg" || !r.GetVerified() {
		t.Errorf("author %v", r)
	}
	if s := seenOf(outs); len(s) != 1 || s["fan_y"].GetDisplayName() != "Fan Y" {
		t.Errorf("seen %v", s)
	}
	if s := seenOf(Map(&igv1.Comment{Obs: obs(), CommentPk: 6, MediaPk: 11, Text: "x"})); len(s) != 0 {
		t.Errorf("an authorless comment made accounts: %v", s)
	}
}

// The volume rule passes a seen account once a day, and again when its
// name changes.
func TestSeenAccountsOncePerDay(t *testing.T) {
	ctx := context.Background()
	v := &MemVolume{}
	mk := func(name string) []Out {
		return Map(&igv1.Comment{Obs: obs(), CommentPk: 5, MediaPk: 11, Text: "x", Author: &igv1.Author{UserPk: 9, Username: "fan_y", FullName: name}})
	}
	count := func(outs []Out) int { return len(seenOf(Filter(ctx, v, outs))) }
	if n := count(mk("Fan Y")); n != 1 {
		t.Fatalf("first: %d", n)
	}
	if n := count(mk("Fan Y")); n != 0 {
		t.Fatalf("again the same day: %d", n)
	}
	if n := count(mk("Fan Y Renamed")); n != 1 {
		t.Fatalf("after a rename: %d", n)
	}
}

// D-098: content collected after an erasure names the person by their
// replacement id alone, and makes no account record for them.
func TestErasedPublishedAsReplacement(t *testing.T) {
	repl := "ig:account:erased:abc"
	p := &igv1.Post{Obs: obs(), MediaPk: 12, Shortcode: "C2", OwnerPk: -5, OwnerErasedId: repl, TakenAt: timestamppb.New(at),
		Usertags:  []*igv1.UserTag{{UserPk: -5, ErasedId: repl}, {UserPk: 8, Username: "kept"}},
		Coauthors: []*igv1.Coauthor{{UserPk: -5, ErasedId: repl}}, Status: igv1.PostStatus_POST_STATUS_VISIBLE}
	outs := Map(p)
	conform(t, outs)
	var post *contentv1.Post
	for _, o := range outs {
		if v, ok := o.Msg.(*contentv1.Post); ok {
			post = v
		}
	}
	if post.GetAccountId() != repl || post.GetAccount().GetId() != repl || post.GetAccount().GetHandle() != "" ||
		post.GetTagged()[0].GetId() != repl || len(post.GetCoauthors()) != 0 {
		t.Fatalf("post %v", post)
	}
	if s := seenOf(outs); len(s) != 1 || s["kept"] == nil {
		t.Fatalf("seen %v, want only the other account", s)
	}
	c := &igv1.Comment{Obs: obs(), CommentPk: 7, MediaPk: 12, OwnerPk: -5, OwnerErasedId: repl, Text: "as written", CreatedAt: timestamppb.New(at),
		Author: &igv1.Author{UserPk: -5, ErasedId: repl}}
	outs = Map(c)
	conform(t, outs)
	for _, o := range outs {
		if v, ok := o.Msg.(*contentv1.Comment); ok && (v.GetAccountId() != repl || v.GetAuthor().GetAccount().GetId() != repl ||
			v.GetAuthor().GetAccount().GetHandle() != "" || v.GetText().GetText() != "as written") {
			t.Fatalf("comment %v", v)
		}
	}
	if s := seenOf(outs); len(s) != 0 {
		t.Fatalf("an erased author got an account record: %v", s)
	}
}
