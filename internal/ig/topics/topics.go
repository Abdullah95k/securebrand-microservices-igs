// Package topics names every Kafka topic igs produces or consumes (ADR
// 0005 §3). Names get kafka.topic_prefix prepended. None of them is one of
// fbs's (ADR 0004 §4): public topics are ig.*, internal ones igs.*.
package topics

import (
	"fmt"
	"slices"

	igstaskv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/igs/task/v1"
)

// Public contract.
const (
	Profile     = "ig.profile.v1"
	Post        = "ig.post.v1"
	PostMetrics = "ig.post_metrics.v1"
	Comment     = "ig.comment.v1"
	Media       = "ig.media.v1"
	Highlight   = "ig.highlight.v1"
	Job         = "ig.job.v1"
	Erasure     = "ig.erasure.v1"
)

// The SecureBrand contract's content topics (securebrand-contracts
// registry/topics.yaml), produced by igs-normalizer from the ig.* topics.
// Every collector publishes to the same topics; the platform creates them
// and registers their subjects, never igs.
const (
	ContentPost            = "content.post.v1"
	ContentComment         = "content.comment.v1"
	ContentAccount         = "content.account.v1"
	ContentAccountSnapshot = "content.account_snapshot.v1"
	ContentMetrics         = "content.metrics.v1"
	ContentMedia           = "content.media.v1"
	// The media hand-off to analysis (securebrand.media.v1): igs-media
	// announces stored files, the consumers acknowledge them, igs-media
	// records their deletion. They replace igs's ig.media.ready, processed
	// and deleted topics, which no other service read.
	ContentMediaReady     = "content.media.ready.v1"
	ContentMediaProcessed = "content.media.processed.v1"
	ContentMediaDeleted   = "content.media.deleted.v1"
	ContentPlaylist       = "content.playlist.v1"
	ContentAudio          = "content.audio.v1"
	// One coverage record per finished job (securebrand.coverage.v1).
	CollectionCoverage = "collection.coverage.v1"
	// Discovery's checked candidates, with their outcomes
	// (securebrand.discovery.v1).
	DiscoveryCandidate = "discovery.candidate.v1"
	// The platform's account requests, which igs consumes
	// (securebrand.registry.v1).
	RegistryAccountRequest = "registry.account_request.v1"
	// analysis's keyword variants (compacted, keyed by the source
	// KeywordID) and its relevance score per candidate (compacted), which
	// igs consumes (securebrand.analysis.v1, contracts v1.3.0; D-027).
	AnalysisKeywordVariants = "analysis.keyword_variants.v1"
	AnalysisCandidateScore  = "analysis.candidate_score.v1"
	// analysis's discovered keywords (compacted, keyed by KeywordID; D-094).
	AnalysisDiscoveredKeywords = "analysis.discovered_keywords.v1"
	// Erasure requests (compacted, keyed by the subject; contracts v1.8.0,
	// D-098), which igs consumes for platform ig.
	LifecycleErasure = "lifecycle.erasure.v1"
	// igs's answer to each (compacted, keyed "<request id>:igs"; v1.15.0).
	LifecycleErasureOutcomes = "lifecycle.erasure_outcomes.v1"
)

// Content lists the content topics igs publishes or reads (REQ-019
// slices 1 to 3), in configs/ig/topics.yaml's order.
var Content = []string{ContentPost, ContentComment, ContentAccount, ContentAccountSnapshot, ContentMetrics, ContentMedia,
	ContentMediaReady, ContentMediaProcessed, ContentMediaDeleted, ContentPlaylist, ContentAudio, CollectionCoverage, DiscoveryCandidate, RegistryAccountRequest}

// Internal work queues.
const (
	TaskMedia = "igs.task.media"
	Retry30s  = "igs.task.retry.30s"
	Retry5m   = "igs.task.retry.5m"
	DLQ       = "igs.task.dlq"
	// PersistDLQ holds entity records the persister could not write.
	PersistDLQ = "igs.persist.dlq"
)

// Entity lists the public entity topics the persister consumes; the job
// finalizer waits for the persister to catch up on exactly these.
var Entity = []string{Profile, Post, PostMetrics, Comment, Media, Highlight}

// RetryGroup is the retry relay's consumer group, and CrawlerGroup the one
// that runs a stage's tasks (profile or post) of a lane. They differ from
// the copied Facebook crawler's, which shares the cluster in tests.
const RetryGroup = "igs-ig-retry-relay"

func CrawlerGroup(stage string, lane igstaskv1.Lane) string {
	return "igs-ig-crawler-" + stage + "-" + LaneName(lane)
}

// RetryTopics are consumed by the retry relay.
var RetryTopics = []string{Retry30s, Retry5m}

// Lanes in priority order: those that share the crawlers' places and the
// regular addresses. LANE_SHARED stands beside them (ig.shared).
var Lanes = []igstaskv1.Lane{igstaskv1.Lane_LANE_P0, igstaskv1.Lane_LANE_P1, igstaskv1.Lane_LANE_P2}

// TaskTopic returns the work topic for a task kind and lane, and false for
// a kind with no topic (a task from another producer).
func TaskTopic(kind igstaskv1.Kind, lane igstaskv1.Lane) (string, bool) {
	var stage string
	switch kind {
	case igstaskv1.Kind_KIND_MEDIA:
		return TaskMedia, true
	case igstaskv1.Kind_KIND_PROFILE:
		stage = "profile"
	case igstaskv1.Kind_KIND_POST:
		stage = "post"
	default:
		return "", false
	}
	return fmt.Sprintf("igs.task.%s.%s", stage, LaneName(lane)), true
}

// TaskTopics lists every work topic of the profile and post stages.
func TaskTopics() []string {
	var out []string
	for _, k := range []igstaskv1.Kind{igstaskv1.Kind_KIND_PROFILE, igstaskv1.Kind_KIND_POST} {
		for _, l := range append(slices.Clone(Lanes), igstaskv1.Lane_LANE_SHARED) {
			t, _ := TaskTopic(k, l)
			out = append(out, t)
		}
	}
	return append(out, TaskMedia)
}

// LaneName returns p0/p1/p2, or shared.
func LaneName(l igstaskv1.Lane) string {
	switch l {
	case igstaskv1.Lane_LANE_P0:
		return "p0"
	case igstaskv1.Lane_LANE_P2:
		return "p2"
	case igstaskv1.Lane_LANE_SHARED:
		return "shared"
	default:
		return "p1"
	}
}

// ParseLane is the inverse of LaneName.
func ParseLane(s string) igstaskv1.Lane {
	switch s {
	case "p0":
		return igstaskv1.Lane_LANE_P0
	case "p2":
		return igstaskv1.Lane_LANE_P2
	case "shared":
		return igstaskv1.Lane_LANE_SHARED
	default:
		return igstaskv1.Lane_LANE_P1
	}
}

// ValueSchemas maps each public topic to the proto file (import path in
// api/proto) declaring its value message, for the Schema Registry subjects
// (<topic>-value). Records carry plain protobuf and the message type in the
// igs-type header.
var ValueSchemas = map[string]string{
	Profile:     "securebrand/ig/v1/profile.proto",
	Post:        "securebrand/ig/v1/post.proto",
	PostMetrics: "securebrand/ig/v1/post.proto",
	Comment:     "securebrand/ig/v1/comment.proto",
	Media:       "securebrand/ig/v1/media.proto",
	Highlight:   "securebrand/ig/v1/highlight.proto",
	Job:         "securebrand/common/v1/job.proto",
	Erasure:     "securebrand/common/v1/erasure.proto",
}
