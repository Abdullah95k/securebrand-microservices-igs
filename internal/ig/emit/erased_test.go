package emit

import (
	"testing"

	igv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/ig/v1"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/suppress"
)

// An erased account is left out of a post's tags and co-authors; the
// others stay.
func TestDropErased(t *testing.T) {
	key := []byte("k")
	s := suppress.NewSuppression(nil)
	s.Add(AuthorKey(key, 7), 0)
	e := &Emitter{HMACKey: key, Suppression: s}
	p := &igv1.Post{Usertags: []*igv1.UserTag{{UserPk: 7, Username: "gone"}, {UserPk: 8, Username: "kept"}},
		Coauthors: []*igv1.Coauthor{{UserPk: 7}, {UserPk: 9, Username: "co"}}}
	e.dropErased(p)
	if len(p.Usertags) != 1 || p.Usertags[0].UserPk != 8 || len(p.Coauthors) != 1 || p.Coauthors[0].UserPk != 9 {
		t.Fatalf("tags %v, co-authors %v", p.Usertags, p.Coauthors)
	}
	(&Emitter{}).dropErased(p) // no suppression list: nothing dropped
	if len(p.Usertags) != 1 || len(p.Coauthors) != 1 {
		t.Fatal("dropped without a suppression list")
	}
}
