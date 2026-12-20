package stage

import (
	"testing"

	igv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/ig/v1"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/parse"
)

// D-097: each commenter's picture is sent once, as media owned by their
// account; again only when the picture changes; never for an erased author
// or one without a picture.
func TestAvatars(t *testing.T) {
	pic := func(f string) string { return "https://cdn.example/v/t51/" + f + ".jpg?oe=1&_nc_sid=2" }
	cs := []*igv1.Comment{
		{Author: &igv1.Author{UserPk: 7001, ProfilePicUrl: pic("a")}},
		{Author: &igv1.Author{UserPk: 7001, ProfilePicUrl: pic("a") + "&new_sig=1"}}, // same picture, new signature
		{Author: &igv1.Author{UserPk: 7002, ProfilePicUrl: pic("b")}},
		{Author: &igv1.Author{UserPk: 7003}},                                          // no picture
		{Author: &igv1.Author{UserPk: 7004, ProfilePicUrl: pic("c")}, Redacted: true}, // erased
	}
	d := &Deps{}
	got := d.avatars(cs)
	if len(got) != 2 || got[0].UserPk != 7001 || got[1].UserPk != 7002 || got[0].OwnerType != "profile" ||
		got[0].MediaId != parse.ProfilePicMedia(7001, pic("a")).MediaId {
		t.Fatalf("avatars %v", got)
	}
	if again := d.avatars(cs); len(again) != 0 {
		t.Fatalf("sent again: %v", again)
	}
	if changed := d.avatars([]*igv1.Comment{{Author: &igv1.Author{UserPk: 7001, ProfilePicUrl: pic("a2")}}}); len(changed) != 1 {
		t.Fatalf("a changed picture: %v", changed)
	}
}
