package discovery

import (
	"context"
	"log/slog"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	igv1 "github.com/abdullah95k/securebrand-microservices-igs/gen/go/securebrand/ig/v1"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/config"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/metrics"
)

// Collector counts the accounts a crawler meets in the posts it reads and
// writes them to ig.discovery_candidates every FlushEvery. Counts held in
// memory when a crawler dies are lost: sightings are a priority, not a
// record. A nil Collector does nothing.
type Collector struct {
	DB *pgxpool.Pool
	// Suppressed reports an erased account (by user pk): it is never a
	// candidate.
	Suppressed func(pk int64) bool

	sources map[string]bool
	every   time.Duration

	mu      sync.Mutex
	pending map[string]*sighting
	kick    chan struct{}
}

type sighting struct {
	pk int64
	Sightings
	// from are the registered accounts (user pks) it was met in since the
	// last flush; Flush counts the ones new to ig.discovery_sources.
	from map[int64]bool
	// arabic: its display name is in Arabic or Kurdish letters.
	arabic bool
}

// maxPending flushes early when this many accounts wait.
const maxPending = 20000

// NewCollector returns a collector for cfg's sources. Commenters are
// collected only when piiFull: with pseudonymized authors, igs keeps no
// commenter's name, and discovery does not either.
func NewCollector(db *pgxpool.Pool, cfg config.IGDiscovery, piiFull bool) *Collector {
	c := &Collector{DB: db, sources: map[string]bool{}, every: cfg.FlushEvery, pending: map[string]*sighting{}, kick: make(chan struct{}, 1)}
	for _, s := range cfg.Sources {
		if s != "commenters" || piiFull {
			c.sources[s] = true
		}
	}
	if c.every <= 0 {
		c.every = 10 * time.Second
	}
	return c
}

var usernameRe = regexp.MustCompile(`^[a-z0-9._]{1,30}$`)

// ValidUsername reports whether u (lower case, no @) is an Instagram
// username discovery can keep.
func ValidUsername(u string) bool { return usernameRe.MatchString(u) }

// add counts one sighting of username, with the display name shown beside it
// ("" when none is). Callers hold c.mu.
func (c *Collector) add(username, name string, pk, ownerPK int64, iraq bool, source string, bump func(*Sightings)) {
	u := strings.ToLower(strings.TrimPrefix(strings.TrimSpace(username), "@"))
	if !usernameRe.MatchString(u) || (pk != 0 && pk == ownerPK) || (pk != 0 && c.Suppressed != nil && c.Suppressed(pk)) {
		return
	}
	s := c.pending[u]
	if s == nil {
		s = &sighting{from: map[int64]bool{}}
		c.pending[u] = s
	}
	if pk != 0 {
		s.pk = pk
	}
	if ownerPK != 0 {
		s.from[ownerPK] = true
	}
	s.arabic = s.arabic || arabicName(name)
	bump(&s.Sightings)
	if iraq {
		s.IraqContext++
	}
	metrics.DiscoverySightings.WithLabelValues(source).Inc()
}

// Post counts the post's tagged accounts, co-authors and mentions, each
// once per post. A post located in Iraq counts for each as Iraqi context.
func (c *Collector) Post(p *igv1.Post) {
	if c == nil || p == nil {
		return
	}
	iraq := false
	if l := p.GetLocation(); l != nil {
		iraq = InIraq(l.GetName(), l.Lat, l.Lng)
	}
	c.mu.Lock()
	seen := map[string]bool{}
	once := func(kind, u string) bool {
		k := kind + ":" + strings.ToLower(u)
		if seen[k] {
			return false
		}
		seen[k] = true
		return true
	}
	if c.sources["tags"] {
		for _, t := range p.GetUsertags() {
			if once("tag", t.GetUsername()) {
				c.add(t.GetUsername(), t.GetFullName(), t.GetUserPk(), p.GetOwnerPk(), iraq, "tags", func(s *Sightings) { s.Tags++ })
			}
		}
	}
	if c.sources["coauthors"] {
		for _, a := range p.GetCoauthors() {
			if once("coauthor", a.GetUsername()) {
				c.add(a.GetUsername(), a.GetFullName(), a.GetUserPk(), p.GetOwnerPk(), iraq, "coauthors", func(s *Sightings) { s.Coauthors++ })
			}
		}
	}
	if c.sources["mentions"] {
		for _, m := range p.GetMentions() {
			if once("mention", m) {
				c.add(m, "", 0, p.GetOwnerPk(), iraq, "mentions", func(s *Sightings) { s.Mentions++ })
			}
		}
	}
	full := len(c.pending) >= maxPending
	c.mu.Unlock()
	if full {
		c.wake()
	}
}

// Comments counts the comments' authors (not the post's owner).
func (c *Collector) Comments(ownerPK int64, cs []*igv1.Comment) {
	if c == nil || !c.sources["commenters"] || len(cs) == 0 {
		return
	}
	c.mu.Lock()
	for _, cm := range cs {
		a := cm.GetAuthor()
		if a.GetUsername() == "" || cm.GetIsOp() {
			continue
		}
		c.add(a.GetUsername(), "", a.GetUserPk(), ownerPK, false, "commenters", func(s *Sightings) { s.Comments++ })
	}
	full := len(c.pending) >= maxPending
	c.mu.Unlock()
	if full {
		c.wake()
	}
}

func (c *Collector) wake() {
	select {
	case c.kick <- struct{}{}:
	default:
	}
}

// Run flushes every FlushEvery, and once more when ctx ends.
func (c *Collector) Run(ctx context.Context) error {
	t := time.NewTicker(c.every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			defer cancel()
			if err := c.Flush(fctx); err != nil {
				slog.Warn("discovery: last flush failed", "err", err)
			}
			return nil
		case <-t.C:
		case <-c.kick:
		}
		if err := c.Flush(ctx); err != nil && ctx.Err() == nil {
			slog.Warn("discovery: flush failed", "err", err)
		}
	}
}

// Flush writes the sightings gathered since the last flush: the registered
// accounts each candidate was met in (ig.discovery_sources), then its
// counts, with the sources new to it, in one transaction. Those it could
// not write are kept for the next.
func (c *Collector) Flush(ctx context.Context) error {
	c.mu.Lock()
	batch := c.pending
	c.pending = map[string]*sighting{}
	c.mu.Unlock()
	if len(batch) == 0 {
		return nil
	}
	n := len(batch)
	users := make([]string, 0, n)
	pks := make([]int64, 0, n)
	var tags, coauthors, mentions, comments, iraq []int32
	var arabic []bool
	var edgeUsers []string
	var edgeFrom []int64
	for u, s := range batch {
		users = append(users, u)
		pks = append(pks, s.pk)
		tags = append(tags, int32(s.Tags))
		coauthors = append(coauthors, int32(s.Coauthors))
		mentions = append(mentions, int32(s.Mentions))
		comments = append(comments, int32(s.Comments))
		iraq = append(iraq, int32(s.IraqContext))
		arabic = append(arabic, s.arabic)
		for from := range s.from {
			edgeUsers = append(edgeUsers, u)
			edgeFrom = append(edgeFrom, from)
		}
	}
	err := pgx.BeginFunc(ctx, c.DB, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `
			WITH new_sources AS (
				INSERT INTO discovery_sources (username, source_pk)
				SELECT * FROM unnest($8::text[], $9::bigint[]) ON CONFLICT DO NOTHING
				RETURNING username
			), added AS (SELECT username, count(*)::int AS n FROM new_sources GROUP BY username)
			INSERT INTO discovery_candidates AS c (username, user_pk, tags, coauthors, mentions, comments, iraq_context, sources, priority, origins, arabic_name)
			SELECT x.u, NULLIF(x.pk, 0), x.t, x.co, x.m, x.cm, x.iq, coalesce(a.n, 0),
				3*x.co + 2*x.t + 2*x.m + x.cm + 2*x.iq + 3*coalesce(a.n, 0), '{network}', x.ar
			FROM unnest($1::text[], $2::bigint[], $3::int[], $4::int[], $5::int[], $6::int[], $7::int[], $10::bool[]) AS x(u, pk, t, co, m, cm, iq, ar)
			LEFT JOIN added a ON a.username = x.u
			ON CONFLICT (username) DO UPDATE SET
				user_pk = COALESCE(c.user_pk, EXCLUDED.user_pk),
				tags = c.tags + EXCLUDED.tags, coauthors = c.coauthors + EXCLUDED.coauthors,
				mentions = c.mentions + EXCLUDED.mentions, comments = c.comments + EXCLUDED.comments,
				iraq_context = c.iraq_context + EXCLUDED.iraq_context, sources = c.sources + EXCLUDED.sources,
				priority = c.priority + EXCLUDED.priority, last_seen_at = now(), arabic_name = c.arabic_name OR EXCLUDED.arabic_name,
				origins = CASE WHEN 'network' = ANY(c.origins) THEN c.origins ELSE c.origins || '{network}'::text[] END`,
			users, pks, tags, coauthors, mentions, comments, iraq, edgeUsers, edgeFrom, arabic)
		return err
	})
	if err != nil {
		c.mu.Lock()
		for u, s := range batch {
			if p := c.pending[u]; p != nil {
				p.Tags += s.Tags
				p.Coauthors += s.Coauthors
				p.Mentions += s.Mentions
				p.Comments += s.Comments
				p.IraqContext += s.IraqContext
				p.arabic = p.arabic || s.arabic
				for from := range s.from {
					p.from[from] = true
				}
			} else if len(c.pending) < maxPending {
				c.pending[u] = s
			}
		}
		c.mu.Unlock()
		return err
	}
	return nil
}
