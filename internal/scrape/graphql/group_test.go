package graphql

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/abdullah95k/securebrand-microservices-igs/internal/platform/breaker"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/scrape/detect"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/scrape/registry"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/scrape/transport"
)

type waits map[string]int

func (w waits) Wait(_ context.Context, key string, rps int) error { w[key] = rps; return nil }

type rps int

func (r rps) RPS() int { return int(r) }

type seen map[detect.Class]int

func (s seen) Observe(c detect.Class, _ string, _ int64) { s[c]++ }

// A tier among Groups has its own ceiling, counts and breakers: what its
// addresses do takes nothing from the others and tells nothing about them.
func TestGroups(t *testing.T) {
	var reqs []*transport.Request
	fleet, group, paced := seen{}, seen{}, waits{}
	c := &Client{Rules: detect.DefaultRules(), Builder: stubBuilder{}, Limiter: paced, GlobalRPS: 50, Ceiling: rps(40), Outcomes: fleet,
		Breakers: breaker.New(breaker.Config{}),
		Registry: registry.NewStatic(registry.Seed{Queries: []registry.Query{{Name: "q", DocID: "1", Variables: json.RawMessage(`{}`), Status: registry.StatusActive}}}),
		Groups:   map[string]Group{"shared": {Ceiling: rps(7), Outcomes: group}}}
	regular, shared := testIdentity(t, &reqs), testIdentity(t, &reqs)
	shared.Endpoint.Tier, shared.Endpoint.Index = "shared", 1
	ctx := context.Background()
	if _, err := c.Do(ctx, regular, Request{Query: "q"}); err != nil {
		t.Fatal(err)
	}
	if fleet[detect.OK] != 1 || len(group) != 0 || len(paced) != 1 || paced["global"] != 40 {
		t.Fatalf("a regular request: fleet %v, group %v, paced %v", fleet, group, paced)
	}
	resp, err := c.Do(ctx, shared, Request{Query: "q"})
	if err != nil {
		t.Fatal(err)
	}
	if fleet[detect.OK] != 1 || group[detect.OK] != 1 || paced["global:shared"] != 7 {
		t.Errorf("a shared request: fleet %v, group %v, paced %v", fleet, group, paced)
	}
	// Its answers can't be read: the question stops for the group alone.
	resp.Exit = "shared#1"
	for range 25 {
		c.Parsed(resp, false)
	}
	before := len(reqs)
	if r, err := c.Do(ctx, shared, Request{Query: "q"}); err != nil || r.Class != detect.SchemaDrift || len(reqs) != before {
		t.Errorf("the group still asks: %+v, %v", r, err)
	}
	if r, err := c.Do(ctx, regular, Request{Query: "q"}); err != nil || r.Class != detect.OK {
		t.Errorf("the others don't ask any more: %+v, %v", r, err)
	}
}
