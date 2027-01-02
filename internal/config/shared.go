package config

import (
	"bufio"
	"errors"
	"fmt"
	"net/url"
	"os"
	"slices"
	"strings"
)

// SharedTier is the proxy tier of the shared addresses; exits are named by
// it (shared#3). It stands in no routing: only tasks of LANE_SHARED use it.
const SharedTier = "shared"

// Work the shared addresses can take (ig.shared.work).
const (
	SharedDiscovery = "discovery"
	SharedFirstRead = "first_read"
	SharedLight     = "light"
)

// IGShared is the second group of proxy addresses (the owner, 2 January
// 2027, D-233: 100 addresses other customers use too). It takes only the
// work named here, through queues of its own, and nothing crosses over: its
// work waits while it rests, and the regular addresses' work never goes
// there. Every brake counts it by itself. Clients' accounts are never read
// through it.
type IGShared struct {
	// File holds the addresses, one proxy URL a line (a Secret's file).
	// Empty: no second group.
	File string `koanf:"file"`
	// First is how many of the file's addresses are used, from its first.
	First int `koanf:"first"`
	// Work is what goes through them: discovery (checks of new names, and
	// hashtag and place pages), first_read (a new account's first read),
	// light (the accounts followed lightly, once that is built).
	Work []string `koanf:"work"`
	// PagesPerHour is the group's own number of page loads, and the most
	// name checks it starts.
	PagesPerHour int `koanf:"pages_per_hour"`
	// Beside leaves every second name check and first read with the regular
	// addresses, so that both groups do the same work side by side: for the
	// day on which they are compared.
	Beside bool `koanf:"beside"`
}

// SharedWork reports whether the shared addresses take kind of work.
func (g *IG) SharedWork(kind string) bool {
	return g.Shared.File != "" && slices.Contains(g.Shared.Work, kind)
}

// ReadShared reads the shared addresses' file: the first ig.shared.first of
// its lines. nil without a file. An error names the line, never what it
// holds; one bad line refuses the whole file, so that a wrong Secret is
// noticed at once instead of half used.
func (g *IG) ReadShared() ([]string, error) {
	if g.Shared.File == "" {
		return nil, nil
	}
	f, err := os.Open(g.Shared.File)
	if err != nil {
		return nil, fmt.Errorf("ig.shared.file: %w", err)
	}
	defer func() { _ = f.Close() }()
	seen := map[string]string{}
	for _, t := range g.Proxy.Tiers {
		for _, e := range t.Endpoints {
			if k := address(e); k != "" {
				seen[k] = "one of the regular addresses"
			}
		}
	}
	var list []string
	sc := bufio.NewScanner(f)
	for n := 1; sc.Scan(); n++ {
		line := strings.TrimSpace(strings.TrimPrefix(sc.Text(), "\ufeff"))
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		k := address(line)
		if k == "" {
			return nil, fmt.Errorf("ig.shared.file: line %d is not a proxy URL (http://user:password@host:port)", n)
		}
		if was := seen[k]; was != "" {
			return nil, fmt.Errorf("ig.shared.file: line %d is %s", n, was)
		}
		seen[k] = fmt.Sprintf("the same address as line %d", n)
		list = append(list, line)
	}
	if err := sc.Err(); err != nil {
		return nil, errors.New("ig.shared.file: a line is too long")
	}
	if len(list) == 0 {
		return nil, errors.New("ig.shared.file holds no address")
	}
	return list[:min(len(list), g.Shared.First)], nil
}

// address is what tells two proxy URLs apart: login, host and port. A
// provider names its addresses by port or by login on one host. "" when raw
// is no proxy URL.
func address(raw string) string {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.Port() == "" {
		return ""
	}
	switch u.Scheme {
	case "http", "https", "socks5", "socks5h":
	default:
		return ""
	}
	return u.User.Username() + "@" + strings.ToLower(u.Host)
}

// WithShared is the proxy config with the shared addresses as a tier of
// their own. The config itself keeps the regular tiers alone: what counts
// or routes by its tiers leaves the shared addresses out.
func (p Proxy) WithShared(endpoints []string) Proxy {
	if len(endpoints) == 0 {
		return p
	}
	p.Tiers = append(slices.Clone(p.Tiers), ProxyTier{Name: SharedTier, Kind: "static_list", Endpoints: endpoints})
	return p
}

func (c *Config) validateShared() []error {
	s := c.IG.Shared
	var errs []error
	if s.First < 1 || s.PagesPerHour < 1 {
		errs = append(errs, errors.New("ig.shared: first and pages_per_hour must be > 0"))
	}
	for _, w := range s.Work {
		if w != SharedDiscovery && w != SharedFirstRead && w != SharedLight {
			errs = append(errs, fmt.Errorf("ig.shared.work: %q must be discovery, first_read or light", w))
		}
	}
	if s.File == "" {
		return errs
	}
	if !c.IG.ShareExitRests {
		errs = append(errs, errors.New("ig.shared needs ig.share_exit_rests: its stop rules act through the shared rests"))
	}
	for _, t := range c.IG.Proxy.Tiers {
		if t.Name == SharedTier {
			errs = append(errs, fmt.Errorf("ig.proxy.tiers: the name %q is the shared addresses'", SharedTier))
		}
	}
	return errs
}
