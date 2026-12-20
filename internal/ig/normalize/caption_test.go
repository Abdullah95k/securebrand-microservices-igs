package normalize

import (
	"testing"

	discoveryv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/discovery/v1"
	"google.golang.org/protobuf/types/known/timestamppb"

	igv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/ig/v1"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/topics"
)

// D-027: links to Facebook, TikTok and YouTube written in a caption become
// candidates for those collectors, with the post as evidence. Instagram's
// own links and other sites don't.
func TestCaptionCandidates(t *testing.T) {
	p := &igv1.Post{Obs: obs(), MediaPk: 11, Shortcode: "C1", OwnerPk: 1, TakenAt: timestamppb.New(at),
		Caption: "Find us: tiktok.com/@shop_t, https://www.youtube.com/@shopyt and facebook.com/shopfb. " +
			"Also instagram.com/other_ig and example.com/x; again tiktok.com/@shop_t",
		Status: igv1.PostStatus_POST_STATUS_VISIBLE}
	got := map[string]*discoveryv1.Candidate{}
	for _, o := range Map(p) {
		if c, ok := o.Msg.(*discoveryv1.Candidate); ok {
			if o.Topic != topics.DiscoveryCandidate {
				t.Fatalf("candidate on %s", o.Topic)
			}
			got[c.GetTargetPlatform()+" "+c.GetAccount().GetUrl()] = c
		}
	}
	for _, k := range []string{"tt tiktok.com/@shop_t", "yt https://www.youtube.com/@shopyt", "fb facebook.com/shopfb"} {
		c := got[k]
		if c == nil {
			t.Errorf("no candidate %q (got %v)", k, len(got))
			continue
		}
		ev := c.GetEvidence()
		if c.GetSource() != discoveryv1.Source_SOURCE_LINK_IN_CONTENT || c.GetFoundBy() != "igs" || c.GetSourcePlatform() != "ig" ||
			len(ev) != 1 || ev[0].GetContentId() != "ig:post:11" || ev[0].GetVia() != "caption" || ev[0].GetUrl() == "" {
			t.Errorf("%s: %v", k, c)
		}
	}
	if len(got) != 3 {
		t.Errorf("%d candidates, want 3", len(got))
	}
}
