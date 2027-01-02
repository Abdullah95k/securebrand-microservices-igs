package graphql

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/tidwall/gjson"

	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/breaker"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/metrics"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/scrape/detect"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/scrape/proxy"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/scrape/ratelimit"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/scrape/registry"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/scrape/session"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/scrape/transport"
)

// RawSink receives raw responses for replay and drift debugging, with the
// request's template values (page_id, feedback_id, ...) so they can be
// parsed again with their context.
type RawSink interface {
	// Capture offers one response and returns its reference, or "" when
	// the sink does not keep it (rawsink keeps failures, a sample and,
	// with capture_raw all, the rest).
	Capture(ctx context.Context, r Raw) string
}

// Raw is one response offered to a RawSink.
type Raw struct {
	Query  string // registry name, or a page load's name (post_page)
	DocID  string
	Parser string // the parser that reads it (registry.Query.Parser)
	Class  detect.Class
	Body   []byte
	Vars   map[string]any
	Exit   string // the exit it came through, by name (isp#3)
}

// Request is one logical GraphQL call.
type Request struct {
	Query   string         // registry name
	Vars    map[string]any // template values
	PageID  int64          // fleet-wide per-page limit key; 0 = none
	Fast    bool           // p0 per-page rate
	Referer string
	Lane    string // p0 | p1 | p2, for the traffic budget
}

// Response is the decoded result.
type Response struct {
	Query  registry.Query
	Parts  []gjson.Result
	Body   []byte
	Status int
	// ContentType is the response's header (Facebook labels JSON text/html).
	ContentType string
	Class       detect.Class
	Reason      string
	Errors      []detect.GQLError
	Exit        string // the exit it came through, by name
	Elapsed     time.Duration
	// Vars are the request's template values.
	Vars map[string]any
	// Wire bytes (compressed, as billed by proxies).
	BytesIn  int64
	BytesOut int64
	// RawRef is where the raw response is kept, if it was captured.
	RawRef string
}

// Ceiling is the most requests a second AIMD allows.
type Ceiling interface{ RPS() int }

// Outcomes receives every response.
type Outcomes interface {
	Observe(c detect.Class, lane string, wireBytes int64)
}

// Group is the ceiling of a proxy tier that stands by itself, and where its
// responses are counted. Its breakers are its own too: an answer that only
// its addresses get wrong doesn't stop the question for the others.
type Group struct {
	Ceiling  Ceiling
	Outcomes Outcomes
}

// OutcomesOf is where the responses of tier's requests are counted; nil when
// nothing counts them.
func (c *Client) OutcomesOf(tier string) Outcomes {
	if g, ok := c.Groups[tier]; ok {
		return g.Outcomes
	}
	return c.Outcomes
}

// Client sends GraphQL requests on behalf of identities.
type Client struct {
	Registry    registry.Registry
	Rules       detect.Rules
	Limiter     ratelimit.Limiter
	PageRPS     int
	PageRPSFast int
	GlobalRPS   int
	// Builder writes the platform's request (internal/fb/client.Builder
	// for fbs).
	Builder RequestBuilder
	// Raw is offered every response; it decides which to keep.
	Raw RawSink
	// Ceiling, when set, replaces GlobalRPS with the fleet ceiling AIMD
	// publishes; Outcomes receives every response (class, lane, wire
	// bytes) for AIMD and the traffic budget.
	Ceiling  Ceiling
	Outcomes Outcomes
	// Groups are the proxy tiers that are paced and counted by themselves:
	// their requests take nothing of the fleet's ceiling and tell nothing of
	// its block rate.
	Groups map[string]Group
	// Breakers short-circuit a (query, doc_id) whose responses keep being
	// rejected or failing to parse, so a Facebook change does not turn into
	// a wave of wasted requests. nil disables them.
	Breakers *breaker.Set
}

func (c *Client) breakerKey(tier string, q registry.Query) string {
	key := q.Name + "|" + q.DocID
	if _, ok := c.Groups[tier]; ok {
		key += "|" + tier
	}
	return key
}

// Parsed reports whether a response of resp's query parsed with every
// required field. Stages call it after parsing; it feeds the breakers, and
// a drifted response is captured (the transport classed it OK, so the
// capture of failures did not see it).
func (c *Client) Parsed(resp *Response, ok bool) {
	if resp == nil {
		return
	}
	if c.Breakers != nil && resp.Query.DocID != "" {
		c.Breakers.Observe(c.breakerKey(proxy.ExitTier(resp.Exit), resp.Query), !ok)
	}
	// Also when the OK copy was kept: the drifted ones belong with the
	// failures, kept for good, where replay looks first.
	if !ok && c.Raw != nil && resp.Class == detect.OK {
		c.Raw.Capture(context.Background(), Raw{Query: resp.Query.Name, DocID: resp.Query.DocID, Parser: resp.Query.Parser,
			Class: detect.SchemaDrift, Body: resp.Body, Vars: resp.Vars, Exit: resp.Exit})
	}
}

// withHeaders applies a query's headers to the client's list: a name already
// in the list takes the query's value in place, so the browser's header
// order holds; a new name is appended.
func withHeaders(hdr [][2]string, extra []registry.Header) [][2]string {
	for _, h := range extra {
		found := false
		for i := range hdr {
			if hdr[i][0] == h.Name {
				hdr[i][1], found = h.Value, true
				break
			}
		}
		if !found {
			hdr = append(hdr, [2]string{h.Name, h.Value})
		}
	}
	return hdr
}

// ErrTransport wraps network/proxy failures.
var ErrTransport = errors.New("graphql: transport")

// Do runs req with identity id. Non-OK classes are reported in Response.Class
// (not as errors); only transport failures return an error. When the active
// doc_id is rejected, Do retries once with a fallback registry entry.
func (c *Client) Do(ctx context.Context, id *session.Identity, req Request) (*Response, error) {
	q, err := c.Registry.Get(req.Query)
	if err != nil {
		return nil, err
	}
	tier := id.Endpoint.Tier
	if c.Breakers != nil && !c.Breakers.Allow(c.breakerKey(tier, q)) {
		fb, ok := c.Registry.Fallback(req.Query, q.DocID)
		if !ok || !c.Breakers.Allow(c.breakerKey(tier, fb)) {
			metrics.QueryShortCircuit.WithLabelValues(q.Name).Inc()
			return &Response{Query: q, Class: detect.SchemaDrift,
				Reason: "breaker open for " + q.Name + " doc_id " + q.DocID + ": its responses keep failing; waiting for a registry or parser update"}, nil
		}
		q = fb
	}
	resp, err := c.do(ctx, id, q, req)
	if err != nil {
		return nil, err
	}
	if resp.Class == detect.RegistryStale {
		if c.Breakers != nil {
			c.Breakers.Observe(c.breakerKey(tier, q), true)
		}
		if fb, ok := c.Registry.Fallback(req.Query, q.DocID); ok {
			return c.do(ctx, id, fb, req)
		}
	}
	return resp, nil
}

func (c *Client) do(ctx context.Context, id *session.Identity, q registry.Query, req Request) (*Response, error) {
	vars, err := registry.Render(q.Variables, req.Vars)
	if err != nil {
		return nil, err
	}
	if err := c.pace(ctx, id, req); err != nil {
		if errors.Is(err, session.ErrExitResting) {
			// Not sent: the exit was limited meanwhile. The caller fails
			// over as it would on the limit itself.
			metrics.Requests.WithLabelValues(q.Name, "exit_resting", id.Endpoint.Tier).Inc()
			return &Response{Query: q, Class: detect.RateLimited, Reason: err.Error(), Vars: req.Vars}, nil
		}
		return nil, err
	}
	referer := req.Referer
	if referer == "" {
		referer = id.Base.String()
	}
	b := c.Builder.Build(id, q, vars, c.Registry.ClientParams(), referer)
	path := b.Path
	if q.Endpoint != "" {
		path = q.Endpoint
	}
	endpoint, err := id.Base.Parse(path)
	if err != nil {
		return nil, fmt.Errorf("graphql: %s endpoint: %w", q.Name, err)
	}
	body := b.Body
	hdr := withHeaders(b.Header, q.Headers)
	start := time.Now()
	tr, err := id.Doer.Do(ctx, &transport.Request{Method: "POST", URL: endpoint.String(), Header: hdr, Body: body})
	elapsed := time.Since(start)
	tier := id.Endpoint.Tier
	metrics.RequestSeconds.WithLabelValues(q.Name, tier).Observe(elapsed.Seconds())
	if err != nil {
		if ctx.Err() == nil { // a cancelled request says nothing about the exit
			session.Outcome(id, detect.Transport)
		}
		if o := c.OutcomesOf(tier); o != nil {
			o.Observe(detect.Transport, req.Lane, int64(len(body))) // the request went out
		}
		metrics.Requests.WithLabelValues(q.Name, detect.Transport.String(), tier).Inc()
		return nil, fmt.Errorf("%w: %w", ErrTransport, err)
	}
	metrics.ProxyBytes.WithLabelValues(tier, "in").Add(float64(tr.BytesIn))
	metrics.ProxyBytes.WithLabelValues(tier, "out").Add(float64(tr.BytesOut))
	metrics.ResponseBytes.WithLabelValues(q.Name).Observe(float64(len(tr.Body)))

	parts := SplitParts(tr.Body)
	errs := Errors(parts)
	ct := tr.Header.Get("Content-Type")
	cls, reason := c.Rules.Classify(detect.Input{Status: tr.Status, Location: tr.Location,
		ContentType: ct, Body: tr.Body, Errors: errs, HasData: HasData(parts), Expect: "graphql"})
	if cls == detect.OK && len(parts) == 0 {
		cls, reason = detect.SoftError, "empty body"
	}
	session.Outcome(id, cls)
	if o := c.OutcomesOf(tier); o != nil {
		o.Observe(cls, req.Lane, tr.BytesIn+tr.BytesOut)
	}
	metrics.Requests.WithLabelValues(q.Name, cls.String(), tier).Inc()
	var ref string
	if c.Raw != nil {
		ref = c.Raw.Capture(ctx, Raw{Query: q.Name, DocID: q.DocID, Parser: q.Parser, Class: cls, Body: tr.Body, Vars: req.Vars,
			Exit: proxy.ExitLabel(id.Endpoint.Exit())})
	}
	return &Response{Exit: proxy.ExitLabel(id.Endpoint.Exit()), Query: q, Parts: parts, Body: tr.Body, Status: tr.Status, ContentType: ct, Class: cls,
		Reason: reason, Errors: errs, Elapsed: elapsed, Vars: req.Vars, BytesIn: tr.BytesIn, BytesOut: tr.BytesOut, RawRef: ref}, nil
}

// pace applies identity pacing, then the per-page and global fleet limits.
func (c *Client) pace(ctx context.Context, id *session.Identity, req Request) error {
	if err := id.Wait(ctx); err != nil {
		return err
	}
	if c.Limiter == nil {
		return nil
	}
	if req.PageID != 0 {
		rps := c.PageRPS
		if req.Fast && c.PageRPSFast > 0 {
			rps = c.PageRPSFast
		}
		if err := c.Limiter.Wait(ctx, "page:"+strconv.FormatInt(req.PageID, 10), rps); err != nil {
			return err
		}
	}
	global, ceiling, key := c.GlobalRPS, c.Ceiling, "global"
	if g, ok := c.Groups[id.Endpoint.Tier]; ok {
		ceiling, key = g.Ceiling, "global:"+id.Endpoint.Tier
	}
	if ceiling != nil {
		if v := ceiling.RPS(); v > 0 {
			global = v
		}
	}
	return c.Limiter.Wait(ctx, key, global)
}
