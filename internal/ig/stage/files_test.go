package stage

import (
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	"github.com/tidwall/gjson"

	commonv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/common/v1"
	igv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/ig/v1"
	igstaskv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/igs/task/v1"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/config"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/parse"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/metrics"
)

const (
	policyNone  = igstaskv1.VideoPolicy_VIDEO_POLICY_NONE
	policyThumb = igstaskv1.VideoPolicy_VIDEO_POLICY_THUMBNAIL
	policySD    = igstaskv1.VideoPolicy_VIDEO_POLICY_SD
	policyHD    = igstaskv1.VideoPolicy_VIDEO_POLICY_HD
)

func fetched(ms []*igv1.Media, vp igstaskv1.VideoPolicy) string {
	has := variantsOf(ms)
	var out []string
	for _, m := range ms {
		if wanted(m, vp, has) {
			out = append(out, m.Variant)
		}
	}
	slices.Sort(out)
	return strings.Join(out, " ")
}

// The bug of January 2027: a post page gives its video's one address three
// times, which is the variant "hd" alone, and the policy sd took "sd" only.
// No reel and no video was ever fetched.
func TestVideoOfOneVersionIsFetched(t *testing.T) {
	page := mustRead(t, "../../../testdata/ig/post_page/post_page_reel/response.html")
	code := gjson.GetBytes(mustRead(t, "../../../testdata/ig/post_page/post_page_reel/meta.json"), "shortcode").String()
	res, rep := parse.PostPage(page, code, "https://www.instagram.com")
	if !rep.OK() {
		t.Fatalf("the reel's page: %v", rep)
	}
	for vp, want := range map[igstaskv1.VideoPolicy]string{policyNone: "", policyThumb: "thumbnail", policySD: "hd thumbnail", policyHD: "hd thumbnail"} {
		if got := fetched(res.Media, vp); got != want {
			t.Errorf("a reel's files under %v: %q, want %q", vp, got, want)
		}
	}
	// The id stays what the stored rows have.
	for _, m := range res.Media {
		if m.Kind == commonv1.MediaKind_MEDIA_KIND_REEL && (m.Variant != "hd" || m.MediaId != parse.MediaID(m.SourceMediaId, "hd")) {
			t.Errorf("the reel's row: variant %s, id %s", m.Variant, m.MediaId)
		}
	}

	// A list's picture of a reel is a still picture too; a photo's is always
	// wanted.
	for _, video := range []bool{true, false} {
		ms := []*igv1.Media{parse.ListPicture("https://cdn.example/l.jpg", video, parse.MediaCtx{MediaPK: 1})}
		if none, sd := fetched(ms, policyNone), fetched(ms, policySD); sd != "list" || (none == "") != video {
			t.Errorf("a list's picture (video %v): %q under none, %q under sd", video, none, sd)
		}
	}
	if m := parse.ListPicture("", false, parse.MediaCtx{MediaPK: 1}); m != nil {
		t.Errorf("a picture the list doesn't show: %v", m)
	}

	// Two sizes: one of them, by the policy.
	two := parse.Renditions(gjson.Parse(`{"pk":"1","media_type":2,"video_versions":[
		{"url":"https://cdn.example/big.mp4","width":720},{"url":"https://cdn.example/small.mp4","width":480}]}`), parse.MediaCtx{})
	if sd, hd := fetched(two, policySD), fetched(two, policyHD); sd != "sd" || hd != "hd" {
		t.Errorf("of two sizes: sd takes %q, hd takes %q", sd, hd)
	}
}

// A post is counted as missing a file when one of its pictures or videos has
// none to fetch; a video's still picture doesn't count for it.
func TestPostFiles(t *testing.T) {
	lim := &igstaskv1.Limits{IncludeMedia: true, VideoPolicy: policySD}
	d := &Deps{Cfg: &config.Config{}}
	m := func(item, variant string) *igv1.Media { return &igv1.Media{SourceMediaId: item, Variant: variant} }
	reel := &igv1.Post{MediaPk: 1, ProductType: "clips", MediaType: igv1.MediaType_MEDIA_TYPE_VIDEO}
	carousel := &igv1.Post{MediaPk: 1, MediaType: igv1.MediaType_MEDIA_TYPE_CAROUSEL, Children: []*igv1.CarouselChild{{MediaPk: 2}, {MediaPk: 3}}}
	for _, tc := range []struct {
		name        string
		lim         *igstaskv1.Limits
		p           *igv1.Post
		ms          []*igv1.Media
		kind, files string
	}{
		{"photo", lim, &igv1.Post{MediaPk: 1, MediaType: igv1.MediaType_MEDIA_TYPE_PHOTO}, []*igv1.Media{m("1", "original"), m("1", "thumbnail")}, "photo", "queued"},
		{"reel", lim, reel, []*igv1.Media{m("1", "thumbnail"), m("1", "hd")}, "reel", "queued"},
		{"reel with its still picture only", lim, reel, []*igv1.Media{m("1", "thumbnail")}, "reel", "missing"},
		{"video without anything", lim, &igv1.Post{MediaPk: 1, MediaType: igv1.MediaType_MEDIA_TYPE_VIDEO}, nil, "video", "missing"},
		{"carousel", lim, carousel, []*igv1.Media{m("2", "original"), m("3", "thumbnail"), m("3", "hd")}, "carousel", "queued"},
		{"carousel whose video has none", lim, carousel, []*igv1.Media{m("1", "original"), m("2", "original"), m("3", "thumbnail")}, "carousel", "missing"},
		{"no files wanted", &igstaskv1.Limits{VideoPolicy: policySD}, reel, nil, "", ""},
		{"still pictures wanted", &igstaskv1.Limits{IncludeMedia: true, VideoPolicy: policyThumb}, reel, []*igv1.Media{m("1", "thumbnail")}, "", ""},
	} {
		before := postFilesCounted(t)
		d.postFiles(&igstaskv1.Task{Limits: tc.lim}, tc.p, tc.ms)
		for k, v := range postFilesCounted(t) {
			want := 0.0
			if k == tc.kind+" "+tc.files {
				want = 1
			}
			if v-before[k] != want {
				t.Errorf("%s: %s counted %v, want %v", tc.name, k, v-before[k], want)
			}
		}
	}
}

// What a first read reaches back to gives no videos, only their still
// pictures (limits.backfill_video_policy, which nothing read until January
// 2027). A post of the last days does, and so does a job someone asked for.
func TestOldVideosGiveTheirStillPicture(t *testing.T) {
	cfg := &config.Config{Limits: config.Limits{BackfillVideoPolicy: "thumbnail"}}
	cfg.IG.Schedule.PostRefreshWindow = 7 * 24 * time.Hour
	d := &Deps{Cfg: cfg}
	const p0, p1, p2 = igstaskv1.Lane_LANE_P0, igstaskv1.Lane_LANE_P1, igstaskv1.Lane_LANE_P2
	day := 24 * time.Hour
	for _, tc := range []struct {
		lane      igstaskv1.Lane
		age       time.Duration
		job, want igstaskv1.VideoPolicy
	}{
		{p2, day, policySD, policySD},
		{p2, 8 * day, policySD, policyThumb},
		{p1, 30 * day, policyHD, policyThumb},
		{p1, 30 * day, policyNone, policyNone},
		{p0, 300 * day, policySD, policySD},
		{p2, 0, policySD, policySD}, // time unknown
	} {
		var taken time.Time
		if tc.age > 0 {
			taken = time.Now().Add(-tc.age)
		}
		if got := d.videoPolicy(&igstaskv1.Task{Lane: tc.lane, Limits: &igstaskv1.Limits{VideoPolicy: tc.job}}, taken); got != tc.want {
			t.Errorf("%v, %v old, job %v: %v, want %v", tc.lane, tc.age, tc.job, got, tc.want)
		}
	}
}

func postFilesCounted(t *testing.T) map[string]float64 {
	t.Helper()
	out := map[string]float64{}
	for _, kind := range []string{"photo", "carousel", "video", "reel"} {
		for _, files := range []string{"queued", "missing"} {
			var m dto.Metric
			if err := metrics.PostFiles.WithLabelValues(kind, files).Write(&m); err != nil {
				t.Fatal(err)
			}
			out[kind+" "+files] = m.GetCounter().GetValue()
		}
	}
	return out
}

func mustRead(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}
