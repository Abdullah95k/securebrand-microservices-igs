// Package rawshape describes kept raw responses by their structure alone:
// what kind of page Instagram served, which routes, queries and modules it
// names and which root fields its answers hold. It is for finding out why a
// parser could not read a response without anyone reading the response.
//
// Nothing of its content comes out. Values are taken only from the few keys
// that hold Instagram's own code names (a route, a query, a module), must
// look like one, and are dropped when they equal one of the request's
// variables; of everything else only field names and kinds are given, and
// fixed phrases are only said to be present.
package rawshape

import (
	"bytes"
	"cmp"
	"fmt"
	"html"
	"regexp"
	"slices"
	"strings"

	"github.com/tidwall/gjson"

	"github.com/abdullah95k/securebrand-microservices-igs/internal/crawl/rawsink"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/parse"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/scrape/graphql"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/scrape/htmlx"
)

// Shape is one response's structure.
type Shape struct {
	Class string `json:"class"`
	// Reason is why a page counts as refused (query page_refused).
	Reason string `json:"reason,omitempty"`
	// Held is what a post page held in place of its post (parse.Held*).
	Held  string `json:"held,omitempty"`
	Title string `json:"title,omitempty"`
	// Phrases are the known phrases present in the page.
	Phrases []string `json:"phrases,omitempty"`
	// Routes, Pages and Views name the route the page was served for: its
	// name and trace policy, its page name in Instagram's own logging (and an
	// error page's type and failure reason), and its root component. Props are the route's properties and their kinds.
	Routes []string `json:"routes,omitempty"`
	Pages  []string `json:"pages,omitempty"`
	Views  []string `json:"views,omitempty"`
	Props  []string `json:"props,omitempty"`
	// Queries are the queries the page preloads; Data, the root fields of
	// the answers in it and their kinds; Errors, their error codes.
	Queries []string `json:"queries,omitempty"`
	Data    []string `json:"data,omitempty"`
	Errors  []string `json:"errors,omitempty"`
	// NamesPost: the page's JSON names the post asked for (its shortcode).
	NamesPost bool `json:"names_post"`

	bytes, blobs int
	modules      map[string]bool
}

var (
	// codeName is how Instagram names a route, a query, a module or a field.
	codeName  = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_.:-]{1,99}$`)
	fieldName = regexp.MustCompile(`^[A-Za-z_]{2,60}$`)
	preloader = regexp.MustCompile(`adp_([A-Za-z0-9]{3,90}?)RelayPreloader`)
	titleTag  = regexp.MustCompile(`(?is)<title[^>]*>(.*?)</title>`)
)

// titles are the page titles that name no one.
var titles = []string{"Instagram", "Page not found • Instagram", "Page not found", "Page Not Found • Instagram", "Login • Instagram",
	"Log in • Instagram", "Log into Instagram", "Post isn't available • Instagram", "Post not found • Instagram", "Restricted profile • Instagram", "Error"}

var phrases = []string{"isn't available", "Page not found", "Page Not Found", "may be broken", "may have been removed",
	"Restricted", "age-restricted", "in your country", "in your region", "Something went wrong", "Log in to continue", "Sensitive",
	"Please wait a few minutes", "emporarily blocked", "emporarily Blocked", "rate limit", "Rate limit"}

// Of describes a kept line.
func Of(l rawsink.Line) Shape {
	s := Shape{Class: l.Class, modules: map[string]bool{}}
	if l.Query == "page_refused" {
		s.Reason, _ = l.Vars["reason"].(string)
	}
	body := []byte(l.Text)
	if len(l.Body) > 0 {
		body = l.Body
	}
	s.bytes = len(body)
	private := map[string]bool{}
	for _, v := range l.Vars {
		if x, ok := v.(string); ok && x != "" {
			private[x] = true
		}
	}
	add := func(to *[]string, name string) {
		if codeName.MatchString(name) && !private[name] && !slices.Contains(*to, name) {
			*to = append(*to, name)
		}
	}
	var parts []gjson.Result
	if bytes.Contains(body, []byte("<script")) || bytes.Contains(body, []byte("<html")) {
		parts = htmlx.JSONBlobs(body)
		s.Title = "none"
		if m := titleTag.FindSubmatch(body); m != nil {
			s.Title = "another"
			if t := strings.TrimSpace(html.UnescapeString(string(m[1]))); slices.Contains(titles, strings.ReplaceAll(t, "’", "'")) {
				s.Title = t
			}
		}
		text := strings.ReplaceAll(html.UnescapeString(string(body)), "’", "'")
		for _, p := range phrases {
			if strings.Contains(text, p) {
				s.Phrases = append(s.Phrases, p)
			}
		}
		for _, m := range preloader.FindAllSubmatch(body, -1) {
			add(&s.Queries, string(m[1]))
		}
	} else {
		parts = graphql.SplitParts(body)
	}
	s.blobs = len(parts)
	if code, _ := l.Vars["shortcode"].(string); code != "" {
		if l.Query == "post_page" {
			res, rep := parse.PostParts(parts, code, "")
			if s.Held = res.Held; s.Held == "" && !rep.OK() {
				s.Held = "fields"
			}
		}
		for _, p := range parts {
			s.NamesPost = s.NamesPost || strings.Contains(p.Raw, `"`+code+`"`)
		}
	}
	for _, p := range parts {
		s.walk("", p, add)
	}
	for _, list := range []*[]string{&s.Routes, &s.Pages, &s.Views, &s.Props, &s.Queries, &s.Data, &s.Errors} {
		slices.Sort(*list)
	}
	return s
}

// walk collects the code names in v, the value of key.
func (s *Shape) walk(key string, v gjson.Result, add func(*[]string, string)) {
	switch {
	case v.IsArray():
		// The page's calls to its modules: "require":[["Module","method",…],…].
		// Only there: any other list may hold people's words.
		if key == "require" {
			for _, call := range v.Array() {
				s.module(call.Get("0"), add)
			}
		}
	case v.IsObject():
		if d := v.Get("data"); d.Exists() && (key == "" || key == "result") {
			s.answer(d, v.Get("errors"), add)
		}
		if key == "rootView" {
			s.fields(v.Get("props"), "", add)
		}
		if n := v.Get("canonicalRouteName"); n.Type == gjson.String {
			s.fields(v.Get("params"), "params.", add)
		}
	default:
		if v.Type != gjson.String {
			return
		}
		switch key {
		case "canonicalRouteName", "tracePolicy", "routeName":
			add(&s.Routes, v.Str)
		case "pageID", "page_id":
			if fieldName.MatchString(v.Str) {
				add(&s.Pages, v.Str)
			}
		case "page_type", "failure_reason":
			// The error page's own codes.
			add(&s.Pages, key+":"+v.Str)
		case "queryName":
			add(&s.Queries, v.Str)
		case "__dr":
			s.module(v, add)
		}
		return
	}
	v.ForEach(func(k, x gjson.Result) bool {
		name := ""
		if v.IsObject() {
			name = k.Str
		}
		switch {
		case (name == "page_logging" || name == "pageLogging") && x.Get("name").Type == gjson.String:
			add(&s.Pages, x.Get("name").Str)
		case name == "rootView" || name == "hostableView":
			for _, p := range []string{"resource.__dr", "allResources.0.__dr"} {
				if r := x.Get(p); r.Type == gjson.String {
					add(&s.Views, r.Str)
				}
			}
		}
		s.walk(name, x, add)
		return true
	})
}

func (s *Shape) module(v gjson.Result, add func(*[]string, string)) {
	var m []string
	if v.Type == gjson.String {
		add(&m, v.Str)
	}
	for _, x := range m {
		s.modules["module "+x] = true
	}
}

// answer adds an answer's root fields, each with its kind and the fields in
// it that are null, and its error codes.
func (s *Shape) answer(data, errs gjson.Result, add func(*[]string, string)) {
	if data.Type == gjson.Null {
		add(&s.Data, "data:null")
	}
	data.ForEach(func(k, x gjson.Result) bool {
		if !data.IsObject() || !fieldName.MatchString(k.Str) {
			return data.IsObject()
		}
		add(&s.Data, k.Str+":"+kind(x))
		if x.IsObject() {
			x.ForEach(func(c, y gjson.Result) bool {
				if y.Type == gjson.Null && fieldName.MatchString(c.Str) {
					add(&s.Data, k.Str+"."+c.Str+":null")
				}
				return true
			})
		}
		return true
	})
	for _, e := range errs.Array() {
		code := "error"
		for _, p := range []string{"code", "extensions.code", "severity"} {
			if c := e.Get(p); c.Type == gjson.Number || (c.Type == gjson.String && fieldName.MatchString(c.Str)) {
				code += ":" + c.String()
			}
		}
		add(&s.Errors, code)
	}
}

func (s *Shape) fields(o gjson.Result, prefix string, add func(*[]string, string)) {
	if !o.IsObject() {
		return
	}
	o.ForEach(func(k, x gjson.Result) bool {
		if fieldName.MatchString(k.Str) {
			add(&s.Props, prefix+k.Str+":"+kind(x))
		}
		return true
	})
}

func kind(v gjson.Result) string {
	switch {
	case v.IsObject():
		return "object"
	case v.IsArray():
		return "list"
	case v.Type == gjson.Null:
		return "null"
	case v.Type == gjson.String && v.Str == "":
		return "empty"
	case v.Type == gjson.String:
		return "text"
	case v.Type == gjson.Number:
		return "number"
	}
	return "bool"
}

// names are all the code names of s, for Compare.
func (s *Shape) names() map[string]bool {
	out := map[string]bool{}
	for k := range s.modules {
		out[k] = true
	}
	for prefix, list := range map[string][]string{"route ": s.Routes, "page ": s.Pages, "view ": s.Views, "prop ": s.Props,
		"query ": s.Queries, "data ": s.Data, "phrase ": s.Phrases} {
		for _, x := range list {
			out[prefix+x] = true
		}
	}
	out["title "+s.Title] = true
	return out
}

// Group is responses of the same shape.
type Group struct {
	Count int `json:"count"`
	Shape
	KBMin    int `json:"kb_min"`
	KBMax    int `json:"kb_max"`
	BlobsMin int `json:"json_blobs_min"`
	BlobsMax int `json:"json_blobs_max"`
}

// Set is a number of responses, grouped by shape, the most frequent first.
type Set struct {
	Count  int     `json:"count"`
	Groups []Group `json:"groups"`

	names map[string]int
}

// Add puts a response into the set.
func (g *Set) Add(s Shape) {
	if g.names == nil {
		g.names = map[string]int{}
	}
	g.Count++
	for n := range s.names() {
		g.names[n]++
	}
	kb := (s.bytes + 1023) / 1024
	id := s.id()
	for i := range g.Groups {
		x := &g.Groups[i]
		if x.id() == id {
			x.Count++
			x.KBMin, x.KBMax = min(x.KBMin, kb), max(x.KBMax, kb)
			x.BlobsMin, x.BlobsMax = min(x.BlobsMin, s.blobs), max(x.BlobsMax, s.blobs)
			return
		}
	}
	g.Groups = append(g.Groups, Group{Count: 1, Shape: s, KBMin: kb, KBMax: kb, BlobsMin: s.blobs, BlobsMax: s.blobs})
}

func (s *Shape) id() string {
	return fmt.Sprintf("%q", []any{s.Class, s.Reason, s.Held, s.Title, s.Phrases, s.Routes, s.Pages, s.Views, s.Props, s.Queries, s.Data, s.Errors, s.NamesPost})
}

// Top sorts the groups and keeps the n largest; Count still counts all.
func (g *Set) Top(n int) {
	slices.SortStableFunc(g.Groups, func(a, b Group) int { return b.Count - a.Count })
	if n > 0 && len(g.Groups) > n {
		g.Groups = g.Groups[:n]
	}
}

// maxNames bounds what Compare returns: a page names hundreds of modules.
const maxNames = 60

// Compare returns the code names in at least nine of ten responses of g and
// in none of other: what sets g apart. The modules come last.
func (g *Set) Compare(other *Set) []string {
	out := []string{}
	if g.Count == 0 || other.Count == 0 {
		return out
	}
	for n, c := range g.names {
		if c*10 >= g.Count*9 && other.names[n] == 0 {
			out = append(out, n)
		}
	}
	module := func(n string) int {
		if strings.HasPrefix(n, "module ") {
			return 1
		}
		return 0
	}
	slices.SortFunc(out, func(a, b string) int { return cmp.Or(module(a)-module(b), strings.Compare(a, b)) })
	return out[:min(len(out), maxNames)]
}
