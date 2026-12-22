package emit

import (
	"testing"

	"google.golang.org/protobuf/proto"

	igv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/ig/v1"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/suppress"
)

// D-098: an erased person stays in a post and its comments under their
// replacement id, with none of their personal fields; their profile and
// profile picture are never published again. An erasure from before
// replacement ids still drops them from tags and redacts their comments.
func TestErasedReplaced(t *testing.T) {
	key := []byte("k")
	repl := "ig:account:erased:abc"
	x := suppress.Erased{Replacement: repl, Stand: suppress.StandPK(repl)}
	s := suppress.NewSuppression(nil)
	s.AddErased(AuthorKey(key, 7), x)
	s.Add(AuthorKey(key, 6), 0) // erased before replacement ids
	e := &Emitter{HMACKey: key, Suppression: s}

	p := &igv1.Post{OwnerPk: 7, OwnerUsername: "gone", OwnerFullName: "Gone", OwnerIsVerified: proto.Bool(true),
		Usertags:  []*igv1.UserTag{{UserPk: 7, Username: "gone", FullName: "Gone"}, {UserPk: 6, Username: "old"}, {UserPk: 8, Username: "kept"}},
		Coauthors: []*igv1.Coauthor{{UserPk: 7, Username: "gone"}, {UserPk: 9, Username: "co"}},
		Music:     &igv1.Music{Title: "gone - Original audio", Artist: "gone", AudioId: "900", OriginalAudio: true, ArtistPk: 7}}
	e.replaceErased(p)
	if m := p.Music; m.Title != "" || m.Artist != "" || m.ArtistPk != x.Stand || m.ArtistErasedId != repl || m.AudioId != "900" {
		t.Fatalf("their sound %v", m)
	}
	for _, m := range []*igv1.Music{{Title: "Song", Artist: "Band", AudioId: "1"}, {Title: "Original audio", Artist: "kept", OriginalAudio: true, ArtistPk: 8}} {
		if e.replaceErased(&igv1.Post{OwnerPk: 7, Music: m}); m.Title == "" || m.Artist == "" {
			t.Fatalf("another's sound lost its name: %v", m)
		}
	}
	if !e.Erased(7) || !e.Erased(6) || e.Erased(8) || e.Erased(0) {
		t.Fatal("Erased")
	}
	if p.OwnerPk != x.Stand || p.OwnerErasedId != repl || p.OwnerUsername != "" || p.OwnerFullName != "" || p.OwnerIsVerified != nil {
		t.Fatalf("owner %v", p)
	}
	if len(p.Usertags) != 2 || p.Usertags[0].ErasedId != repl || p.Usertags[0].Username != "" || p.Usertags[0].UserPk != x.Stand || p.Usertags[1].UserPk != 8 {
		t.Fatalf("tags %v", p.Usertags)
	}
	if len(p.Coauthors) != 2 || p.Coauthors[0].ErasedId != repl || p.Coauthors[1].UserPk != 9 {
		t.Fatalf("co-authors %v", p.Coauthors)
	}

	c := &igv1.Comment{OwnerPk: 7, Text: "kept as written", Author: &igv1.Author{UserPk: 7, Username: "gone", ProfilePicUrl: "https://cdn.example/p.jpg"}}
	if !e.Privatize(c) || c.Text != "kept as written" || c.Author.ErasedId != repl || c.Author.Username != "" || c.Author.ProfilePicUrl != "" ||
		c.Author.UserPk != x.Stand || c.OwnerPk != x.Stand || c.OwnerErasedId != repl {
		t.Fatalf("comment %v", c)
	}
	old := &igv1.Comment{Text: "x", Author: &igv1.Author{UserPk: 6}}
	if e.Privatize(old) || old.Text != "" || !old.Redacted {
		t.Fatalf("an erasure without a replacement: %v", old)
	}
	if e.KeepMedia(&igv1.Media{OwnerType: "profile", UserPk: 7}) {
		t.Fatal("an erased person's profile picture was kept")
	}
	if m := (&igv1.Media{OwnerType: "post", UserPk: 7}); !e.KeepMedia(m) || m.UserPk != x.Stand {
		t.Fatalf("an erased owner's post medium: %v", m)
	}
	if !e.KeepMedia(&igv1.Media{OwnerType: "profile", UserPk: 8}) {
		t.Fatal("another person's picture was dropped")
	}
}
