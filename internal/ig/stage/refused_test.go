package stage

import (
	"context"
	"net/http"
	"net/url"
	"testing"

	dto "github.com/prometheus/client_model/go"

	"github.com/abdullah95k/securebrand-microservices-igs/configs"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/config"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/crawl/rawsink"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/client"
	igdetect "github.com/abdullah95k/securebrand-microservices-igs/internal/ig/detect"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/rawshape"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/metrics"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/scrape/detect"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/scrape/graphql"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/scrape/proxy"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/scrape/session"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/scrape/transport"
)

type refusing struct{}

func (refusing) Do(context.Context, *transport.Request) (*transport.Response, error) {
	return &transport.Response{Status: 401, Header: http.Header{"Content-Type": {"text/html"}},
		Body: []byte(`<html><p>Please wait a few minutes before you try again.</p></html>`)}, nil
}
func (refusing) Cookie(*url.URL, string) string     { return "" }
func (refusing) SetCookie(*url.URL, string, string) {}
func (refusing) Cookies(*url.URL) map[string]string { return nil }
func (refusing) Close()                             {}

type kept []graphql.Raw

func (k *kept) Capture(_ context.Context, r graphql.Raw) string {
	*k = append(*k, r)
	return "ref"
}

// A refused page is counted by what said so, and the first few are kept, so
// that a refusal can be looked at.
func TestRefusedPagesAreKept(t *testing.T) {
	proxies, err := proxy.New(config.Proxy{})
	if err != nil {
		t.Fatal(err)
	}
	b, _ := configs.FS.ReadFile("fingerprints.yaml")
	fps, err := session.LoadFingerprints(b)
	if err != nil {
		t.Fatal(err)
	}
	pool, err := session.NewPool(session.PoolConfig{BaseURL: client.BaseURL, Profile: "chrome_146",
		IdentityRPS: 1000, IdentityBurst: 1000, MaxRequestsMin: 1000, MaxRequestsMax: 1001, MaxPerTier: 20}, proxies, fps,
		func(transport.Options) (transport.Doer, error) { return refusing{}, nil })
	if err != nil {
		t.Fatal(err)
	}
	var k kept
	d := &Deps{Cfg: &config.Config{}, GQL: &graphql.Client{Raw: &k},
		Loader: &session.Loader{Rules: igdetect.Rules(), Hooks: client.Hooks()}}
	count := func() float64 {
		var m dto.Metric
		_ = metrics.PageRefused.WithLabelValues("http 401").Write(&m)
		return m.GetCounter().GetValue()
	}
	before := count()
	for range 10 {
		id, err := pool.Acquire(context.Background(), "direct")
		if err != nil {
			t.Fatal(err)
		}
		pl, err := d.load(context.Background(), id, client.BaseURL+"/p/abc/", 1)
		if err != nil || pl.Class != detect.RateLimited {
			t.Fatalf("%+v, %v", pl, err)
		}
	}
	if n := count() - before; n != 10 {
		t.Errorf("counted %v refused pages, want 10", n)
	}
	if len(k) != 3 {
		t.Fatalf("kept %d pages, want the first 3", len(k))
	}
	s := rawshape.Of(rawsink.Line{Query: k[0].Query, Class: k[0].Class.String(), Vars: k[0].Vars, Text: string(k[0].Body)})
	if s.Class != "rate_limited" || s.Reason != "http 401" || len(s.Phrases) != 1 || s.Phrases[0] != "Please wait a few minutes" {
		t.Errorf("described as %+v", s)
	}
}
