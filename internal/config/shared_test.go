package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func sharedFile(t *testing.T, text string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "proxies.yaml")
	if err := os.WriteFile(p, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestReadShared(t *testing.T) {
	regular := Proxy{Tiers: []ProxyTier{{Name: "isp", Kind: "static_list", Endpoints: []string{"http://u:p@10.0.0.1:1", "http://a:p@gate.test:10001"}}}}
	read := func(text string, first int) ([]string, error) {
		g := IG{Proxy: regular, Shared: IGShared{File: sharedFile(t, text), First: first}}
		return g.ReadShared()
	}
	// Blank lines and comments count for nothing; the same port under
	// another login is another address.
	got, err := read("\ufeff# one a line\nhttp://s:secret@gate.test:10001\r\n\n  http://s:secret@gate.test:10002\nhttp://s:secret@gate.test:10003\n", 2)
	if err != nil || len(got) != 2 || got[1] != "http://s:secret@gate.test:10002" {
		t.Fatalf("got %v, %v", got, err)
	}
	if got, err := read("http://s:secret@gate.test:10001\n", 10); err != nil || len(got) != 1 {
		t.Errorf("fewer than first: %v, %v", got, err)
	}
	for name, text := range map[string]string{
		"no address":      "# nothing\n",
		"no URL":          "http://s:secret@gate.test:10001\ngate.test:10002:s:secret\n",
		"no port":         "http://s:secret@gate.test\n",
		"twice":           "http://s:secret@gate.test:10001\nhttp://s:other@GATE.test:10001\n",
		"regular address": "http://a:secret@gate.test:10001\n",
	} {
		_, err := read(text, 1)
		if err == nil {
			t.Errorf("%s: accepted", name)
		} else if strings.Contains(err.Error(), "secret") || strings.Contains(err.Error(), "gate.test") {
			t.Errorf("%s: the error shows what the file holds: %v", name, err)
		}
	}
	none := IG{Proxy: regular}
	if got, err := none.ReadShared(); got != nil || err != nil {
		t.Errorf("without a file: %v, %v", got, err)
	}
	gone := IG{Shared: IGShared{File: filepath.Join(t.TempDir(), "gone"), First: 1}}
	if _, err := gone.ReadShared(); err == nil {
		t.Error("a missing file was accepted")
	}
	// The config's own tiers stay as they are.
	with := regular.WithShared([]string{"http://s:p@gate.test:10002"})
	if len(with.Tiers) != 2 || with.Tiers[1].Name != SharedTier || len(regular.Tiers) != 1 {
		t.Errorf("with the shared addresses: %d tiers, the config %d", len(with.Tiers), len(regular.Tiers))
	}
}

func TestSharedSettings(t *testing.T) {
	c, err := Load("")
	if err != nil {
		t.Fatal(err)
	}
	if s := c.IG.Shared; s.File != "" || len(s.Work) != 0 || s.First != 10 || s.PagesPerHour != 190 || s.Beside {
		t.Errorf("defaults: %+v", s)
	}
	c.IG.Shared.Work = []string{SharedDiscovery}
	if c.IG.SharedWork(SharedDiscovery) {
		t.Error("work without a file counts")
	}
	c.IG.Shared.File = "/none"
	if !c.IG.SharedWork(SharedDiscovery) || c.IG.SharedWork(SharedFirstRead) {
		t.Error("work isn't what is named")
	}
	c.IG.ShareExitRests = true
	if err := c.Validate(); err != nil {
		t.Errorf("a file that isn't there is the crawler's to report: %v", err)
	}
	for name, change := range map[string]func(*Config){
		"work":  func(c *Config) { c.IG.Shared.Work = []string{"clients"} },
		"first": func(c *Config) { c.IG.Shared.First = 0 },
		"pages": func(c *Config) { c.IG.Shared.PagesPerHour = 0 },
		"rests": func(c *Config) { c.IG.ShareExitRests = false },
		"tier":  func(c *Config) { c.IG.Proxy.Tiers = append(c.IG.Proxy.Tiers, ProxyTier{Name: SharedTier}) },
	} {
		bad := *c
		change(&bad)
		if bad.Validate() == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}
