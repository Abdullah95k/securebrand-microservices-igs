package proxy

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"

	"github.com/abdullah95k/securebrand-microservices-igs/internal/config"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/breaker"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/metrics"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/scrape/detect"
)

func testPool(t *testing.T) *Pool {
	t.Helper()
	p, err := New(config.Proxy{
		Tiers: []config.ProxyTier{
			{Name: "isp", Kind: "static_list", Endpoints: []string{
				"http://u:p@203.0.113.10:8000", "http://u:p@203.0.113.11:8000", "http://u:p@198.51.100.7:8000"}},
			{Name: "res", Kind: "gateway", Gateway: "http://gw.example:7777", Username: "u", Password: "p", Country: "us"},
		},
		Routing: map[string][]string{"default": {"isp", "res"}},
		Breaker: breaker.Config{MinEvents: 4, OpenRate: 0.5, Cooldown: time.Hour},
	})
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func block(p *Pool, ep Endpoint, n int) {
	for i := 0; i < n; i++ {
		p.Observe(ep, detect.RateLimited)
	}
}

// Buckets group endpoints by /24 (IPv4), /48 (IPv6) or, for a host that
// names its exits by port, host, port and user name; they are numbered in
// list order and named by tier and number, never by address or login.
func TestBuckets(t *testing.T) {
	for raw, want := range map[string]string{
		"http://u:p@203.0.113.10:8000":  "203.0.113.0/24",
		"http://proxy.example:8000":     "@proxy.example:8000",
		"http://u:p@proxy.example:8001": "u@proxy.example:8001",
		"http://proxy.example":          "proxy.example",
		"socks5://[2001:db8::1]:1080":   "2001:db8::/48",
	} {
		if got := staticGroup(raw); got != want {
			t.Errorf("staticGroup(%q) = %q, want %q", raw, got, want)
		}
	}
	got := staticBuckets("isp", []string{"http://u:p@203.0.113.10:8000", "http://u:p@198.51.100.7:8000",
		"http://u:p@203.0.113.11:8000", "http://u:p@proxy.example:8001", "http://u:p@proxy.example:8002",
		// Another package on the same host and ports.
		"http://user2:p@proxy.example:8001", "http://user2:p@proxy.example:8002", "http://u:p@proxy.example:8001"})
	if want := []string{"isp/b1", "isp/b2", "isp/b1", "isp/b3", "isp/b4", "isp/b5", "isp/b6", "isp/b3"}; strings.Join(got, ",") != strings.Join(want, ",") {
		t.Errorf("staticBuckets = %v, want %v", got, want)
	}
	p := testPool(t)
	ep, err := p.Next("res")
	if err != nil || ep.Bucket != "res/gw-us" {
		t.Fatalf("%+v %v", ep, err)
	}
	for _, b := range append(got, ep.Bucket, ep.Exit()) {
		if strings.ContainsAny(b, ":.") || strings.Contains(b, "example") || strings.Contains(b, "user2") {
			t.Errorf("%q names an address or a login", b)
		}
	}
}

func TestStaticListSkipsOpenBuckets(t *testing.T) {
	p := testPool(t)
	ep, _ := p.Next("isp")
	if ep.Bucket != "isp/b1" {
		t.Fatalf("first endpoint: %+v", ep)
	}
	block(p, ep, 4)
	if !p.IsOpen(ep) || !p.Available("isp") {
		t.Fatal("one bucket open, the tier still has another")
	}
	for i := 0; i < 5; i++ {
		next, err := p.Next("isp")
		if err != nil || next.Bucket != "isp/b2" {
			t.Fatalf("Next must skip the open /24: %+v %v", next, err)
		}
	}
	other, _ := p.Next("isp")
	block(p, other, 4)
	if p.Available("isp") {
		t.Fatal("every bucket open")
	}
	if _, err := p.Next("isp"); !errors.Is(err, ErrTierOpen) {
		t.Fatalf("want ErrTierOpen, got %v", err)
	}
}

func TestGatewayBreaker(t *testing.T) {
	p := testPool(t)
	ep, _ := p.Next("res")
	for i := 0; i < 4; i++ {
		p.Observe(ep, detect.OK)
	}
	p.Observe(ep, detect.Transport)
	p.Observe(ep, detect.LoginWall)
	p.Observe(ep, detect.Checkpoint)
	if p.IsOpen(ep) {
		t.Fatal("3 of 7 is below 50%")
	}
	p.Observe(ep, detect.RateLimited)
	if !p.IsOpen(ep) || p.Available("res") {
		t.Fatal("4 of 8 opens the gateway bucket")
	}
	if _, err := p.Next("res"); !errors.Is(err, ErrTierOpen) {
		t.Fatalf("want ErrTierOpen, got %v", err)
	}
	// Direct never opens.
	d, err := p.Next("direct")
	if err != nil || d.Bucket != "" || !p.Available("direct") {
		t.Fatal(d, err)
	}
	block(p, d, 10)
	if p.IsOpen(d) {
		t.Fatal("direct has no breaker")
	}
}

func TestNonExitClassesCountAsSuccess(t *testing.T) {
	p := testPool(t)
	ep, _ := p.Next("res")
	for _, c := range []detect.Class{detect.SchemaDrift, detect.RegistryStale, detect.SoftError, detect.ContentUnavailable,
		detect.SchemaDrift, detect.RegistryStale, detect.SoftError, detect.ContentUnavailable} {
		p.Observe(ep, c)
	}
	if p.IsOpen(ep) {
		t.Fatal("parser and registry problems are not the exit's fault")
	}
}

func TestRestSkipsAnExit(t *testing.T) {
	p := testPool(t)
	ep, _ := p.Next("isp")
	p.Rest(ep, 30*time.Minute)
	if !p.IsOpen(ep) || !p.Available("isp") {
		t.Fatal("a rested exit is open; the tier still has another")
	}
	for i := 0; i < 4; i++ {
		if next, err := p.Next("isp"); err != nil || next.Exit() == ep.Exit() {
			t.Fatalf("Next must skip the rested exit: %+v %v", next, err)
		}
	}
	// The rest is the exit's alone: the other exit of its /24 carries on.
	if p.breakers.IsOpen(ep.Bucket) || !p.Available("isp") {
		t.Fatal("a rest must not cool down the exit's bucket")
	}
	p.Rest(Endpoint{Tier: "direct"}, time.Minute) // no bucket: nothing to rest
	if !p.Available("direct") {
		t.Fatal("direct cannot rest")
	}
}

// An exit is one IP, named by tier and number: a static endpoint is its
// tier's nth (two in one /24 share a bucket, not an exit), a gateway
// session is its own exit; direct egress has none. No name holds an
// address or a credential.
func TestExits(t *testing.T) {
	p := testPool(t)
	a, _ := p.Next("isp")
	b, _ := p.Next("isp")
	if a.Bucket != b.Bucket || a.Exit() == b.Exit() || a.Exit() != "isp#1" || b.Exit() != "isp#2" {
		t.Fatalf("%q %q", a.Exit(), b.Exit())
	}
	g1, _ := p.Next("res")
	g2, _ := p.Next("res")
	if g1.Exit() == g2.Exit() || !strings.HasPrefix(g1.Exit(), "res#s") || strings.Contains(g1.Exit(), "u:p") {
		t.Fatalf("gateway sessions are their own exits: %q %q", g1.Exit(), g2.Exit())
	}
	if d, _ := p.Next("direct"); d.Exit() != "" {
		t.Fatalf("direct: %q", d.Exit())
	}
	if ExitTier(a.Exit()) != "isp" || ExitTier(g1.Exit()) != "res" {
		t.Fatalf("tiers of %q, %q", a.Exit(), g1.Exit())
	}
	// An endpoint made outside a tier is named by a hash, not its host.
	odd := Endpoint{Tier: "isp", URL: "http://u:p@203.0.113.99:8000"}
	if x := odd.Exit(); !strings.HasPrefix(x, "isp#h") || strings.Contains(x, "203.0.113") {
		t.Fatalf("%q", x)
	}
}

// NextWhere skips the endpoints the caller names, tells "all skipped" from
// "all cooling", and never spends a half-open probe on a skipped exit.
func TestNextWhereSkips(t *testing.T) {
	p := testPool(t)
	busy := map[string]bool{"isp#1": true, "isp#2": true}
	skip := func(ep Endpoint) bool { return busy[ep.Exit()] }
	for range 4 {
		ep, err := p.NextWhere("isp", skip)
		if err != nil || ep.Exit() != "isp#3" {
			t.Fatalf("%+v %v", ep, err)
		}
	}
	busy["isp#3"] = true
	if _, err := p.NextWhere("isp", skip); !errors.Is(err, ErrNoFreeExit) {
		t.Fatalf("every exit skipped: %v", err)
	}
	for _, ep := range p.tiers["isp"].Static() {
		p.Rest(ep, time.Hour)
	}
	if p.Available("isp") {
		t.Fatal("every exit rests")
	}
	if _, err := p.NextWhere("isp", nil); !errors.Is(err, ErrTierOpen) {
		t.Fatalf("every bucket rests: %v", err)
	}
	if _, err := p.NextWhere("isp", skip); !errors.Is(err, ErrTierOpen) {
		t.Fatalf("every bucket rests, whatever is skipped: %v", err)
	}
}

// A rested exit is probed by one identity once its rest ends; a probe that
// is blocked again rests it twice as long, and good answers put it back.
func TestRestedExitIsProbed(t *testing.T) {
	p, err := New(config.Proxy{
		Tiers:   []config.ProxyTier{{Name: "isp", Kind: "static_list", Endpoints: []string{"http://isp.example:10001", "http://isp.example:10002"}}},
		Breaker: breaker.Config{Cooldown: time.Minute, MaxCooldown: time.Hour, ProbeSuccesses: 2},
	})
	if err != nil {
		t.Fatal(err)
	}
	clk := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	p.rests.SetClock(func() time.Time { return clk })
	a, _ := p.Next("isp")
	p.Rest(a, 10*time.Minute)
	for range 3 {
		if ep, _ := p.Next("isp"); ep.Exit() == a.Exit() {
			t.Fatal("resting")
		}
	}
	clk = clk.Add(10 * time.Minute)
	probes := 0
	for range 4 {
		if ep, _ := p.Next("isp"); ep.Exit() == a.Exit() {
			probes++
		}
	}
	if probes != 1 {
		t.Fatalf("one identity probes the exit after its rest, got %d", probes)
	}
	p.Observe(a, detect.RateLimited)
	clk = clk.Add(20*time.Minute - time.Second)
	if !p.IsOpen(a) {
		t.Fatal("a blocked probe rests the exit twice as long")
	}
	clk = clk.Add(time.Second)
	if p.IsOpen(a) {
		t.Fatal("rested 20 minutes")
	}
	p.Observe(a, detect.OK)
	p.Observe(a, detect.OK)
	for range 4 {
		if _, err := p.NextWhere("isp", func(ep Endpoint) bool { return ep.Exit() != a.Exit() }); err != nil {
			t.Fatalf("good answers put the exit back in use: %v", err)
		}
	}
}

func value(g prometheus.Gauge) float64 {
	var m dto.Metric
	if err := g.Write(&m); err != nil {
		panic(err)
	}
	return m.GetGauge().GetValue()
}

type noRests struct{}

func (noRests) Publish(context.Context, string, time.Time) error   { return nil }
func (noRests) Load(context.Context) (map[string]time.Time, error) { return nil, nil }

// An ended rest leaves igs_exits_resting at the next rest sync, though
// this pod hasn't used the exit since (pilot, 10 Nov 2026: idle pods
// counted 8 of 10 resting while 7 were).
func TestEndedRestLeavesTheGauge(t *testing.T) {
	p, err := New(config.Proxy{Tiers: []config.ProxyTier{{Name: "sweep", Kind: "static_list",
		Endpoints: []string{"http://sweep.example:10001", "http://sweep.example:10002"}}}})
	if err != nil {
		t.Fatal(err)
	}
	gauge := metrics.ExitsResting.WithLabelValues("sweep")
	before := value(gauge)
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	p.rests.SetClock(func() time.Time { return t0 })
	a, _ := p.Next("sweep")
	p.Rest(a, 10*time.Minute)
	if got := value(gauge); got != before+1 {
		t.Fatalf("resting %v, want %v", got, before+1)
	}
	p.rests.SetClock(func() time.Time { return t0.Add(11 * time.Minute) })
	p.ShareRests(noRests{})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- p.SyncRests(ctx, time.Hour) }()
	deadline := time.Now().Add(2 * time.Second)
	for value(gauge) != before && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	<-done
	if got := value(gauge); got != before {
		t.Fatalf("after its rest ended the exit still counts as resting: %v, want %v", got, before)
	}
}

func counterValue(c prometheus.Counter) float64 {
	var m dto.Metric
	if err := c.Write(&m); err != nil {
		panic(err)
	}
	return m.GetCounter().GetValue()
}

// A probe blocked after a rest rests the exit again and counts as a rest
// of its own (probe_failed), labelled with the exit's name; a gateway's
// sessions share one label value per tier.
func TestFailedProbeCountsAsARest(t *testing.T) {
	p, err := New(config.Proxy{Tiers: []config.ProxyTier{{Name: "probe", Kind: "static_list",
		Endpoints: []string{"http://probe.example:10001"}}}})
	if err != nil {
		t.Fatal(err)
	}
	clk := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	p.rests.SetClock(func() time.Time { return clk })
	a, _ := p.Next("probe")
	c := metrics.ExitRests.WithLabelValues("probe", "probe_failed", a.Exit())
	before := counterValue(c)
	p.Rest(a, 10*time.Minute)
	clk = clk.Add(10 * time.Minute)
	if ep, err := p.Next("probe"); err != nil || ep.Exit() != a.Exit() {
		t.Fatalf("the probe: %v %v", ep, err)
	}
	p.Observe(a, detect.RateLimited)
	if got := counterValue(c); got != before+1 {
		t.Fatalf("probe_failed %v, want %v", got, before+1)
	}
	p.Observe(a, detect.RateLimited) // resting again: not a probe
	if got := counterValue(c); got != before+1 {
		t.Fatalf("a request while resting counted: %v", got)
	}
	if a.Exit() != "probe#1" {
		t.Fatalf("exit name %q", a.Exit())
	}
	for in, want := range map[string]string{"isp#3": "isp#3", "res#sab12": "res#s", "isp#h0a1b2c3d": "isp#h0a1b2c3d", "": ""} {
		if got := ExitLabel(in); got != want {
			t.Errorf("ExitLabel(%q) = %q, want %q", in, got, want)
		}
	}
}

// A static exit's rest series exist at 0 from the start, so increase()
// counts the first rest after a restart (pilot, 11 Nov 2026: a fresh pod
// showed 5 rests for 8 resting exits).
func TestExitRestSeriesStartAtZero(t *testing.T) {
	if _, err := New(config.Proxy{Tiers: []config.ProxyTier{{Name: "zero", Kind: "static_list",
		Endpoints: []string{"http://zero.example:10001", "http://zero.example:10002"}}}}); err != nil {
		t.Fatal(err)
	}
	mfs, err := metrics.Registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, mf := range mfs {
		if mf.GetName() != "igs_exit_rests_total" {
			continue
		}
		for _, m := range mf.GetMetric() {
			l := map[string]string{}
			for _, lp := range m.GetLabel() {
				l[lp.GetName()] = lp.GetValue()
			}
			if l["tier"] == "zero" {
				if v := m.GetCounter().GetValue(); v != 0 {
					t.Errorf("%v starts at %v", l, v)
				}
				seen[l["exit"]+"/"+l["reason"]] = true
			}
		}
	}
	for _, exit := range []string{"zero#1", "zero#2"} {
		for _, r := range RestReasons {
			if !seen[exit+"/"+r] {
				t.Errorf("no series for %s %s", exit, r)
			}
		}
	}
	if len(seen) != 2*len(RestReasons) {
		t.Errorf("%d series, want %d", len(seen), 2*len(RestReasons))
	}
}
