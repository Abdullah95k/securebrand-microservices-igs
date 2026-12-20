package normalize

import (
	"crypto/sha256"
	"encoding/hex"
	"regexp"
	"strings"
	"time"

	contentv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/content/v1"
	discoveryv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/discovery/v1"

	commonv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/common/v1"
	igv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/ig/v1"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/topics"
)

// candidatePlatforms are the platforms whose collectors take candidates
// (registry/platforms.yaml, status active), Instagram aside.
var candidatePlatforms = map[string]bool{"fb": true, "tt": true, "yt": true}

// linkVia names how an Instagram profile linked an account elsewhere.
var linkVia = map[contentv1.LinkSource]string{
	contentv1.LinkSource_LINK_SOURCE_BIO:            "bio_link",
	contentv1.LinkSource_LINK_SOURCE_WEBSITE_FIELD:  "website_field",
	contentv1.LinkSource_LINK_SOURCE_LINKED_ACCOUNT: "linked_account",
}

// linkCandidates turns a profile's links to Facebook, TikTok and YouTube
// into candidates for those platforms' collectors (REQ-019 item 4.1, "a
// link found on one platform becomes a candidate for another"), keyed by
// the target platform and the link. Each is pending: the other collector
// decides. The volume rule passes each at most once a day.
func linkCandidates(p *igv1.Profile, links []*contentv1.Link) []Out {
	native := pk(p.UserPk)
	return candidates(links, found{obs: p.Obs, kind: KindAccount, entity: KindAccount, native: native,
		source: discoveryv1.Source_SOURCE_PROFILE_LINK, contentID: ID(KindAccount, native), url: ProfileURL(p.Username),
		via: func(l *contentv1.Link) string { return linkVia[l.Source] }})
}

// contentURL is a link to Facebook, TikTok or YouTube written in text.
var contentURL = regexp.MustCompile(`(?i)\b(?:https?://)?(?:[a-z0-9-]+\.)*(?:facebook\.com|fb\.com|fb\.me|tiktok\.com|youtube\.com|youtu\.be)/[^\s<>"'()\[\]{}]+`)

// captionCandidates turns the links to Facebook, TikTok and YouTube written
// in a post's caption into candidates for those collectors (D-027), with
// the post as evidence.
func captionCandidates(p *igv1.Post) []Out {
	var links []*contentv1.Link
	for _, m := range contentURL.FindAllString(p.Caption, -1) {
		links = append(links, link(strings.TrimRight(m, ".,;:!?…،"), "", contentv1.LinkSource_LINK_SOURCE_UNSPECIFIED))
	}
	native := pk(p.MediaPk)
	return candidates(links, found{obs: p.Obs, kind: KindPost, entity: "post", native: native,
		source: discoveryv1.Source_SOURCE_LINK_IN_CONTENT, contentID: ID("post", native), url: PostURL(p),
		via: func(*contentv1.Link) string { return "caption" }})
}

// found is where candidate links were met.
type found struct {
	obs                  *commonv1.Observation
	kind, entity, native string
	source               discoveryv1.Source
	contentID, url       string
	via                  func(*contentv1.Link) string
}

func candidates(links []*contentv1.Link, f found) []Out {
	var out []Out
	seen := map[string]bool{}
	at := f.obs.GetObservedAt()
	for _, l := range links {
		if !candidatePlatforms[l.TargetPlatform] || (l.Url == "" && l.TargetId == "") {
			continue
		}
		ref := &contentv1.AccountRef{Platform: l.TargetPlatform, Url: l.Url, NativeId: l.TargetId}
		key := l.TargetPlatform + ":url:" + l.Url
		if l.TargetId != "" {
			key = l.TargetPlatform + ":id:" + l.TargetId
		}
		if seen[key] {
			continue
		}
		seen[key] = true
		day := time.Now().UTC().Format(time.DateOnly)
		if at != nil {
			day = at.AsTime().UTC().Format(time.DateOnly)
		}
		sum := sha256.Sum256([]byte("candidate|" + key + "|" + f.native + "|" + day))
		pv := envelope(f.obs, f.kind, f.entity, f.native).Provenance
		out = append(out, Out{Topic: topics.DiscoveryCandidate, Key: key, Msg: &discoveryv1.Candidate{
			EventId: hex.EncodeToString(sum[:]), TargetPlatform: l.TargetPlatform, Account: ref, FoundAt: at, FoundBy: "igs",
			SourcePlatform: Platform, Source: f.source, Outcome: discoveryv1.Outcome_OUTCOME_PENDING,
			Evidence:   []*discoveryv1.Evidence{{ContentId: f.contentID, Url: f.url, Via: f.via(l), Sightings: 1}},
			Provenance: pv,
		}})
	}
	return out
}
