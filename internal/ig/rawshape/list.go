package rawshape

import (
	"cmp"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/tidwall/gjson"

	"github.com/abdullah95k/securebrand-microservices-igs/internal/crawl/rawsink"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/scrape/graphql"
)

// List is the structure of one kept GraphQL answer that holds a list (the
// posts or reels of an account) or the account itself: its fields and
// their kinds, whether a yes/no field says yes, how long its lists are and
// which errors stand beside its data. As with Shape, nothing of its content
// comes out: no text, name, link, number or ID.
type List struct {
	// Posts are the objects in it that look like a post, wherever they
	// stand: more than its list holds means the parser looks past them.
	Posts int
	// names are what the answer has; errors, its errors.
	names, errors map[string]bool
	// lists are the lengths of its lists, by path.
	lists map[string]int
	exit  string
	bytes int
}

// label is a streamed part's name ("Query$defer$field").
var label = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_$.:-]{1,150}$`)

// listDepth bounds how deep fields are named; lists' items never are.
const listDepth = 6

// ListOf describes a kept answer. private are values that must not come
// out even where a field name could stand (the account's name).
func ListOf(l rawsink.Line, private ...string) List {
	s := List{names: map[string]bool{"class " + l.Class: true}, errors: map[string]bool{}, lists: map[string]int{}, exit: l.Exit}
	body := []byte(l.Text)
	if len(l.Body) > 0 {
		body = l.Body
	}
	s.bytes = len(body)
	hidden := map[string]bool{}
	for _, p := range private {
		hidden[strings.ToLower(p)] = true
	}
	for _, v := range l.Vars {
		if x, ok := v.(string); ok && x != "" {
			hidden[strings.ToLower(x)] = true
		}
	}
	field := func(k string) (string, bool) {
		return k, fieldName.MatchString(k) && !hidden[strings.ToLower(k)]
	}
	parts := graphql.SplitParts(body)
	switch n := len(parts); {
	case n == 0:
		s.names["no JSON"] = true
	case n > 1:
		s.names["streamed in parts"] = true
	}
	for i, p := range parts {
		if n := p.Get("label").String(); label.MatchString(n) && !hidden[strings.ToLower(n)] {
			s.names["part "+n] = true
		}
		if i == len(parts)-1 {
			if f := p.Get("extensions.is_final"); f.IsBool() {
				s.names["last part is_final:"+strconv.FormatBool(f.Bool())] = true
			}
		}
		prefix := ""
		if i > 0 {
			prefix = "later part "
		}
		s.walk(prefix, p.Get("data"), 0, field)
		s.posts(p.Get("data"), 0)
		for _, e := range p.Get("errors").Array() {
			s.failed(e, field)
		}
		if c := p.Get("error"); c.Type == gjson.Number {
			s.errors["error code "+c.Raw] = true
		}
	}
	return s
}

func (s *List) walk(path string, v gjson.Result, depth int, field func(string) (string, bool)) {
	if !v.IsObject() {
		s.names[path+"data:"+kind(v)] = true
		return
	}
	v.ForEach(func(k, x gjson.Result) bool {
		name, ok := field(k.Str)
		if !ok {
			return true
		}
		at := path + name
		switch {
		case x.IsArray():
			n := len(x.Array())
			s.lists[at] = max(s.lists[at], n)
			if n == 0 {
				s.names[at+":no items"] = true
			} else {
				s.names[at+":items"] = true
			}
		case x.IsObject():
			s.names[at+":object"] = true
			if depth < listDepth {
				s.walk(at+".", x, depth+1, field)
			}
		case x.IsBool():
			s.names[at+":"+strconv.FormatBool(x.Bool())] = true
		default:
			s.names[at+":"+kind(x)] = true
		}
		return true
	})
}

// posts counts the objects that look like a post: a shortcode and an ID.
func (s *List) posts(v gjson.Result, depth int) {
	if depth > 24 || (!v.IsObject() && !v.IsArray()) {
		return
	}
	if v.IsObject() && v.Get("code").Type == gjson.String && (v.Get("pk").Exists() || v.Get("id").Exists()) {
		s.Posts++
		return
	}
	v.ForEach(func(_, x gjson.Result) bool { s.posts(x, depth+1); return true })
}

// failed names an error by its codes and the field it is for. Of its text
// only a known phrase is told.
func (s *List) failed(e gjson.Result, field func(string) (string, bool)) {
	var out []string
	for _, p := range []string{"code", "extensions.code", "api_error_code", "severity"} {
		if c := e.Get(p); c.Type == gjson.Number || (c.Type == gjson.String && fieldName.MatchString(c.Str)) {
			out = append(out, p+"="+c.String())
		}
	}
	text := e.Get("message").String() + " " + e.Get("summary").String() + " " + e.Get("description").String()
	for _, p := range []string{"field_exception", "rate limit", "not authorized", "log in", "logged in", "country", "region", "age"} {
		if strings.Contains(strings.ToLower(text), p) {
			out = append(out, "says "+strconv.Quote(p))
		}
	}
	var path []string
	for _, x := range e.Get("path").Array() {
		if n, ok := field(x.String()); ok && x.Type == gjson.String {
			path = append(path, n)
		} else {
			path = append(path, "#")
		}
	}
	out = append(out, "at "+cmp.Or(strings.Join(path, "."), "no field"))
	s.errors[strings.Join(out, ", ")] = true
}

// Lists are a number of answers to one query, counted together.
type Lists struct {
	Answers int `json:"answers"`
	// Accounts asked about; WithPosts are the answers that hold a post,
	// PostsMax the most in one.
	Accounts  int `json:"accounts"`
	WithPosts int `json:"answers_with_posts"`
	PostsMax  int `json:"posts_max"`
	KBMin     int `json:"kb_min"`
	KBMax     int `json:"kb_max"`
	// Errors beside the data, and the exits, each with its answers.
	Errors map[string]int `json:"errors"`
	Exits  map[string]int `json:"exits"`
	// ListLengths are each list's shortest and longest length.
	ListLengths map[string][2]int `json:"list_lengths"`

	names    map[string]int
	accounts map[int64]bool
}

// Add counts an answer about account.
func (g *Lists) Add(account int64, s List) {
	if g.names == nil {
		g.names, g.accounts = map[string]int{}, map[int64]bool{}
		g.Errors, g.Exits, g.ListLengths = map[string]int{}, map[string]int{}, map[string][2]int{}
	}
	g.accounts[account] = true
	kb := (s.bytes + 1023) / 1024
	if g.Answers == 0 {
		g.KBMin = kb
	}
	g.KBMin, g.KBMax = min(g.KBMin, kb), max(g.KBMax, kb)
	g.Answers++
	g.Accounts = len(g.accounts)
	if s.Posts > 0 {
		g.WithPosts++
	}
	g.PostsMax = max(g.PostsMax, s.Posts)
	for n := range s.names {
		g.names[n]++
	}
	for e := range s.errors {
		g.Errors[e]++
	}
	if s.exit != "" {
		g.Exits[s.exit]++
	}
	for p, n := range s.lists {
		l, ok := g.ListLengths[p]
		if !ok {
			l = [2]int{n, n}
		}
		g.ListLengths[p] = [2]int{min(l[0], n), max(l[1], n)}
	}
}

// Difference is something answers of one kind have more often than those of
// the other, in percent of each.
type Difference struct {
	What   string `json:"what"`
	Empty  int    `json:"empty_percent"`
	Others int    `json:"others_percent"`
}

// Differences are what sets the answers of g apart from other's: whatever
// one has at least 30 points more often, the largest first, 60 at most.
func (g *Lists) Differences(other *Lists) []Difference {
	out := []Difference{}
	if g.Answers == 0 || other.Answers == 0 {
		return out
	}
	names := map[string]bool{}
	for n := range g.names {
		names[n] = true
	}
	for n := range other.names {
		names[n] = true
	}
	for n := range names {
		d := Difference{What: n, Empty: 100 * g.names[n] / g.Answers, Others: 100 * other.names[n] / other.Answers}
		if d.gap() >= 30 {
			out = append(out, d)
		}
	}
	slices.SortFunc(out, func(a, b Difference) int { return cmp.Or(b.gap()-a.gap(), strings.Compare(a.What, b.What)) })
	return out[:min(len(out), 60)]
}

func (d Difference) gap() int { return max(d.Empty-d.Others, d.Others-d.Empty) }
