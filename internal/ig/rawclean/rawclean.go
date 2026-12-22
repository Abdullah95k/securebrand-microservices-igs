// Package rawclean takes erased people out of kept raw answers (the owner's
// D-098): their IDs and links become their replacement id, and what
// describes them goes. Their posts and comments stay, with the text as
// written, and so does everyone else. An answer that names an erased person
// and can't be rewritten is dropped; its line stays, so that the references
// to the lines after it (raw_ref) hold.
package rawclean

import (
	"bytes"
	"cmp"
	"encoding/json"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/abdullah95k/securebrand-microservices-igs/internal/crawl/rawsink"
)

// Who says who is erased.
type Who struct {
	// IDs are the erased accounts' pks with their replacement ids.
	IDs map[string]string
	// ID, when set, is asked for each other number: for people known only
	// by a keyed hash of their pk. It is slower.
	ID func(pk int64) (string, bool)
	// Names are the erased people's known usernames (lower case, as
	// Instagram writes them) with their replacement ids. Others are learned
	// from each answer.
	Names map[string]string
}

// holds reports whether b contains one of m's keys: most lines don't, and
// this is far quicker than taking them apart.
func holds(b []byte, m map[string]string) bool {
	for k := range m {
		if bytes.Contains(b, []byte(k)) {
			return true
		}
	}
	return false
}

var (
	digits = regexp.MustCompile(`[0-9]{4,}`)
	word   = regexp.MustCompile(`[A-Za-z0-9._]+`)
	script = regexp.MustCompile(`(?s)<script type="application/json"[^>]*>(.*?)</script>`)
)

// graphID is where Instagram's 17-digit Graph API user ids (17841…) and
// media pks start: no account's pk is that high.
const graphID = 1e16

// Line cleans one line of a raw object (a rawsink.Line). It returns the
// line, and the replacement ids of the people taken out of it: none, and b
// itself, when it names no erased person outside of a text.
func (w Who) Line(b []byte) ([]byte, []string) {
	c := cleaner{ids: map[string]string{}, names: map[string]string{}, full: map[string]string{}, hits: map[string]bool{}}
	if w.ID != nil || holds(b, w.IDs) {
		seen := map[string]bool{}
		for _, d := range digits.FindAll(b, -1) {
			s := string(d)
			if len(s) > 16 || seen[s] {
				continue
			}
			seen[s] = true
			r, ok := w.IDs[s]
			if pk, _ := strconv.ParseInt(s, 10, 64); !ok && w.ID != nil && pk < graphID {
				r, ok = w.ID(pk)
			}
			if ok {
				c.ids[s] = cmp.Or(r, "erased")
			}
		}
	}
	if holds(b, w.Names) {
		for _, t := range word.FindAll(b, -1) {
			n := name(string(t))
			if r, ok := w.Names[n]; ok {
				c.names[n] = cmp.Or(r, "erased")
			}
		}
	}
	if len(c.ids)+len(c.names) == 0 {
		return b, nil
	}
	var l rawsink.Line
	if json.Unmarshal(b, &l) != nil {
		for _, r := range c.ids {
			c.hits[r] = true
		}
		for _, r := range c.names {
			c.hits[r] = true
		}
		l = rawsink.Line{}
	} else {
		l.Body, l.Text = c.body(l.Body), c.text(l.Text)
		if vars, ok := c.any("", mustAny(l.Vars), false).(map[string]any); ok {
			l.Vars = vars
		}
	}
	if len(c.hits) == 0 {
		return b, nil
	}
	l.Erased = true
	out, err := json.Marshal(l)
	if err != nil {
		out = []byte(`{"erased":true}`)
	}
	return out, slices.Sorted(maps.Keys(c.hits))
}

// cleaner is one line's work: whom it names, by every id and name found.
type cleaner struct {
	ids   map[string]string // pk or Graph API id -> replacement id
	names map[string]string // username, lower case
	full  map[string]string // full name
	hits  map[string]bool   // the replacements used
	n     int               // changes made
}

func (c *cleaner) hit(r string) {
	c.hits[r] = true
	c.n++
}

func (c *cleaner) body(b json.RawMessage) json.RawMessage {
	v, ok := parse(b)
	if !ok {
		return b
	}
	c.learn(v)
	before := c.n
	if v = c.any("", v, true); c.n == before {
		return b
	}
	out, _ := json.Marshal(v)
	return out
}

// text cleans an answer that isn't one JSON document: lines of JSON, or a
// page, of which only the embedded JSON is kept (all that igs reads of it).
// Anything else that names the person is dropped.
func (c *cleaner) text(s string) string {
	if s == "" {
		return s
	}
	var docs []any
	page := script.FindAllStringSubmatchIndex(s, -1)
	if page != nil {
		for _, m := range page {
			v, _ := parse([]byte(s[m[2]:m[3]]))
			docs = append(docs, v)
		}
	} else {
		for line := range strings.Lines(s) {
			v, ok := parse([]byte(line))
			if !ok && strings.TrimSpace(line) != "" {
				docs = nil
				break
			}
			docs = append(docs, v)
		}
	}
	for _, v := range docs {
		c.learn(v)
	}
	// What is outside of the JSON.
	rest, at := s, 0
	if docs != nil {
		rest = ""
		for _, m := range page {
			rest += s[at:m[2]]
			at = m[3]
		}
		if page != nil {
			rest += s[at:]
		}
	}
	outside := c.str("", rest) != rest
	if docs == nil {
		if outside {
			return ""
		}
		return s
	}
	before := c.n
	parts := make([]string, len(docs))
	for i, v := range docs {
		if v == nil { // an embedded document that doesn't parse
			if page != nil {
				raw := s[page[i][2]:page[i][3]]
				outside = c.str("", raw) != raw || outside
			}
			continue
		}
		out, _ := json.Marshal(c.any("", v, true))
		parts[i] = string(out)
	}
	if !outside && c.n == before {
		return s
	}
	if page == nil {
		return strings.Join(parts, "\n")
	}
	var b strings.Builder
	b.WriteString("<!DOCTYPE html><html><head><title>erased</title></head><body>\n")
	n := 0
	for i, m := range page {
		if parts[i] != "" {
			b.WriteString(c.str("", s[m[0]:m[2]]) + parts[i] + "</script>\n")
			n++
		}
	}
	if n == 0 {
		return ""
	}
	return b.String() + "</body></html>"
}

// learn collects the usernames, full names and other ids of the erased
// people from the objects that describe them, until nothing is new.
func (c *cleaner) learn(v any) {
	for range 4 {
		n := len(c.ids) + len(c.names) + len(c.full)
		c.look(v)
		if len(c.ids)+len(c.names)+len(c.full) == n {
			return
		}
	}
}

func (c *cleaner) look(v any) {
	switch x := v.(type) {
	case []any:
		for _, e := range x {
			c.look(e)
		}
	case map[string]any:
		if r, ok := c.person(x); ok {
			if u, _ := x["username"].(string); u != "" {
				c.names[name(u)] = r
			}
			if f, _ := x["full_name"].(string); len(f) > 1 {
				c.full[f] = r
			}
			for _, k := range []string{"id", "pk", "fbid_v2"} {
				if id := scalar(x[k]); len(id) > 3 && digits.FindString(id) == id {
					c.ids[id] = r
				}
			}
		}
		for _, e := range x {
			c.look(e)
		}
	case string:
		if d, ok := nested(x); ok {
			c.look(d)
		}
	}
}

// person reports whether an object describes an erased person: by its own
// id, or by its username unless it has another account's pk (the username
// can be someone else's by now).
func (c *cleaner) person(o map[string]any) (string, bool) {
	for _, k := range []string{"pk", "id", "pk_id", "strong_id__"} {
		if r, ok := c.ids[scalar(o[k])]; ok {
			return r, true
		}
	}
	u, _ := o["username"].(string)
	r, ok := c.names[name(u)]
	return r, ok && u != "" && !c.another(o)
}

// another reports whether an object has the pk of someone not erased.
func (c *cleaner) another(o map[string]any) bool {
	for _, k := range []string{"pk", "id"} {
		s := scalar(o[k])
		if pk, err := strconv.ParseInt(s, 10, 64); err == nil && pk > 0 && pk < graphID && c.ids[s] == "" {
			return true
		}
	}
	return false
}

// any returns v without the erased people. With people, an object that
// describes one loses all but its ids, and the posts inside it.
func (c *cleaner) any(key string, v any, people bool) any {
	switch x := v.(type) {
	case []any:
		for i, e := range x {
			x[i] = c.any(key, e, people)
		}
	case map[string]any:
		r, erased := "", false
		if people {
			r, erased = c.person(x)
		}
		keep, _ := x["username"].(string)
		out := make(map[string]any, len(x))
		for k, e := range x {
			switch {
			case erased && (k == "__typename" || e == nil):
				out[k] = e
			case erased && idKey(k) && scalar(e) != "":
				out[k] = r
				c.hit(r)
			case erased && !content(e):
				out[k] = nil
				c.hit(r)
			case !erased && k == "username" && keep != "" && c.another(x):
				out[k] = e // someone else's
			default:
				if n, ok := c.ids[k]; ok {
					k = n
					c.hit(n)
				} else if n, ok := c.names[name(k)]; ok && strings.ContainsAny(k, "._0123456789") {
					k = n
					c.hit(n)
				}
				out[k] = c.any(k, e, people)
			}
		}
		return out
	case json.Number:
		if r, ok := c.ids[x.String()]; ok && idKey(key) {
			c.hit(r)
			return r
		}
	case string:
		return c.str(key, x)
	}
	return v
}

// str replaces the ids and usernames in s, except in a text, which stays as
// written.
func (c *cleaner) str(key, s string) string {
	if key == "text" || key == "caption" {
		return s
	}
	if digits.FindString(s) == s && s != "" { // a number: only where ids are
		if r, ok := c.ids[s]; ok && (idKey(key) || key == "") {
			c.hit(r)
			return r
		}
		return s
	}
	if v, ok := nested(s); ok {
		before := c.n
		if v = c.any("", v, true); c.n == before {
			return s
		}
		out, _ := json.Marshal(v)
		return string(out)
	}
	if len(c.ids) > 0 {
		s = digits.ReplaceAllStringFunc(s, func(d string) string {
			if r, ok := c.ids[d]; ok {
				c.hit(r)
				return r
			}
			return d
		})
	}
	if len(c.names) > 0 {
		s = word.ReplaceAllStringFunc(s, func(t string) string {
			if r, ok := c.names[name(t)]; ok {
				c.hit(r)
				return r
			}
			return t
		})
	}
	if key == "accessibility_caption" { // "Photo by <full name> on …"
		for f, r := range c.full {
			if strings.Contains(s, f) {
				s = strings.ReplaceAll(s, f, r)
				c.hit(r)
			}
		}
	}
	return s
}

// content reports whether v holds posts, comments or highlights: they stay
// when the person around them goes.
func content(v any) bool {
	switch x := v.(type) {
	case []any:
		return slices.ContainsFunc(x, content)
	case map[string]any:
		for _, k := range []string{"code", "shortcode", "taken_at", "text"} {
			if _, ok := x[k]; ok {
				return true
			}
		}
		if id, _ := x["id"].(string); strings.HasPrefix(id, "highlight:") {
			return true
		}
		for _, e := range x {
			if content(e) {
				return true
			}
		}
	}
	return false
}

func idKey(k string) bool {
	k = strings.TrimRight(strings.ToLower(k), "_")
	return strings.HasSuffix(k, "id") || strings.HasSuffix(k, "ids") || strings.HasSuffix(k, "pk") || strings.HasSuffix(k, "pks") ||
		strings.Contains(k, "fbid")
}

func name(s string) string { return strings.ToLower(strings.TrimRight(s, ".")) }

func scalar(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case json.Number:
		return x.String()
	}
	return ""
}

// nested is the JSON document inside a string, if it is one.
func nested(s string) (any, bool) {
	if len(s) < 2 || (s[0] != '{' && s[0] != '[') {
		return nil, false
	}
	return parse([]byte(s))
}

func parse(b []byte) (any, bool) {
	if len(b) == 0 || !json.Valid(b) {
		return nil, false
	}
	d := json.NewDecoder(bytes.NewReader(b))
	d.UseNumber()
	var v any
	return v, d.Decode(&v) == nil && v != nil
}

func mustAny(m map[string]any) any {
	b, _ := json.Marshal(m)
	v, _ := parse(b)
	return v
}
