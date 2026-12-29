package jobs

import (
	"context"
	"slices"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

// A list counts as read only when every page of it is there and its end is
// marked.
func TestListed(t *testing.T) {
	ctx := context.Background()
	tr := New(redis.NewClient(&redis.Options{Addr: miniredis.RunT(t).Addr()}))
	pinned := func(i int) bool { return i == 0 }
	none := func(int) bool { return false }
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	read := func(job string, wantOK bool) Listed {
		t.Helper()
		l, ok, err := tr.ReadListed(ctx, job, "grid")
		if err != nil || ok != wantOK {
			t.Fatalf("%s: read %v (%v), want %v: %+v", job, ok, err, wantOK, l)
		}
		return l
	}

	read("unread", false)
	must(tr.EndListed(ctx, "unread", "grid", true))
	read("unread", false)

	must(tr.AddListed(ctx, "a", "grid", true, pinned, 9, 30, 20))
	read("a", false)
	must(tr.AddListed(ctx, "a", "grid", false, none, 10))
	must(tr.EndListed(ctx, "a", "grid", false))
	if l := read("a", true); l.Ended || l.Empty || !slices.Equal(l.Pinned, []int64{9}) || !slices.Equal(l.Posts, []int64{30, 20, 10}) {
		t.Errorf("a list that stopped: %+v", l)
	}
	// Read again from its last page, as after a crash.
	must(tr.AddListed(ctx, "a", "grid", false, none, 10))
	read("a", false)
	must(tr.EndListed(ctx, "a", "grid", true))
	if l := read("a", true); !l.Ended || len(l.Posts) != 4 {
		t.Errorf("a list read to its end: %+v", l)
	}

	// The first page is lost: the later ones don't make a list.
	must(tr.DropListed(ctx, "a", "grid"))
	must(tr.AddListed(ctx, "a", "grid", false, none, 10))
	must(tr.EndListed(ctx, "a", "grid", true))
	read("a", false)

	must(tr.EmptyListed(ctx, "b", "grid"))
	if l := read("b", true); !l.Empty || !l.Ended || len(l.Posts) != 0 {
		t.Errorf("an empty list: %+v", l)
	}
}
