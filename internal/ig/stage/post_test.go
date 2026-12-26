package stage

import (
	"testing"

	"github.com/abdullah95k/securebrand-microservices-igs/internal/crawl/checkpoint"
)

// "No such post" counts once a second exit says the same; with no other
// exit to ask, at the third look.
func TestConfirmGone(t *testing.T) {
	for name, tc := range map[string]struct {
		exits []string
		want  int // the look that settles it
	}{
		"another exit":         {[]string{"isp#1", "isp#2"}, 2},
		"the same exit, twice": {[]string{"isp#1", "isp#1", "isp#2"}, 3},
		"one exit":             {[]string{"isp#1", "isp#1", "isp#1"}, 3},
		"no exits":             {[]string{"", "", ""}, 3},
	} {
		var st checkpoint.State
		for i, exit := range tc.exits {
			if got := confirmGone(&st, exit); got != (i+1 == tc.want) {
				t.Errorf("%s: look %d settled it: %v, want at look %d", name, i+1, got, tc.want)
			}
		}
	}
}
