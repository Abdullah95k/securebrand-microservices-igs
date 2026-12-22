package rawclean

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/abdullah95k/securebrand-microservices-igs/internal/crawl/rawsink"
)

const repl = "ig:account:erased:abc"

// view is what a line holds, for comparing before and after.
type view struct {
	users   map[string]string // username -> pk ("" when only its id is there)
	pics    map[string]string // username -> picture
	full    map[string]string
	content []string // post codes and texts
	other   []string // every other string and number, with its key
}

func (v *view) walk(key string, x any) {
	switch x := x.(type) {
	case []any:
		for _, e := range x {
			v.walk(key, e)
		}
	case map[string]any:
		if u, _ := x["username"].(string); u != "" {
			v.users[u] = max(v.users[u], scalar(x["pk"]))
			if p, _ := x["profile_pic_url"].(string); p != "" {
				v.pics[u] = p
			}
			if f, _ := x["full_name"].(string); f != "" {
				v.full[u] = f
			}
		}
		for k, e := range x {
			v.other = append(v.other, k)
			v.walk(k, e)
		}
	case string:
		if key == "text" || key == "code" || key == "caption" {
			v.content = append(v.content, x)
		} else {
			v.other = append(v.other, x)
		}
	case json.Number:
		if idKey(key) {
			v.other = append(v.other, x.String())
		}
	}
}

func look(t *testing.T, line []byte) view {
	t.Helper()
	v := view{users: map[string]string{}, pics: map[string]string{}, full: map[string]string{}}
	var l rawsink.Line
	if err := json.Unmarshal(line, &l); err != nil {
		t.Fatal(err)
	}
	if l.Body != nil {
		d, _ := parse(l.Body)
		v.walk("", d)
	}
	if m := script.FindAllStringSubmatch(l.Text, -1); m != nil {
		for _, d := range m {
			x, ok := parse([]byte(d[1]))
			if !ok {
				t.Fatal("an embedded document no longer parses")
			}
			v.walk("", x)
		}
		v.other = append(v.other, script.ReplaceAllString(l.Text, ""))
	} else {
		for s := range strings.Lines(l.Text) {
			if x, ok := parse([]byte(s)); ok {
				v.walk("", x)
			} else {
				v.other = append(v.other, s)
			}
		}
	}
	v.walk("", mustAny(l.Vars))
	slices.Sort(v.content)
	return v
}

func erased(pks ...int64) func(int64) (string, bool) {
	return func(pk int64) (string, bool) { return repl, slices.Contains(pks, pk) }
}

// Every person of every recorded answer, erased in turn: their id, name,
// username and picture are gone; every post, text and other person stays.
func TestRecordedAnswers(t *testing.T) {
	files, _ := filepath.Glob("../../../testdata/ig/*/*/response.*")
	if len(files) < 10 {
		t.Fatalf("%d recorded answers", len(files))
	}
	people := 0
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		l := rawsink.Line{Query: "q", Class: "ok"}
		if json.Valid(b) {
			l.Body = b
		} else {
			l.Text = string(b)
		}
		line, _ := json.Marshal(l)
		before := look(t, line)
		if out, hits := (Who{ID: erased(1)}).Line(line); hits != nil || string(out) != string(line) {
			t.Fatalf("%s: changed for a stranger", f)
		}
		for u, id := range before.users {
			who := Who{ID: erased(), Names: map[string]string{strings.ToLower(u): repl}}
			if pk, _ := strconv.ParseInt(id, 10, 64); pk > 0 {
				who = Who{ID: erased(pk)}
				if people%2 == 0 {
					who = Who{IDs: map[string]string{id: repl}}
				}
			}
			out, hits := who.Line(line)
			if !slices.Equal(hits, []string{repl}) {
				t.Fatalf("%s: a person wasn't found (%v)", f, hits)
			}
			people++
			after := look(t, out)
			if !slices.Equal(after.content, before.content) {
				t.Fatalf("%s: posts or texts changed", f)
			}
			for _, s := range after.other {
				for _, gone := range []string{id, u, before.pics[u], before.full[u]} {
					if gone != "" && (s == gone || slices.Contains(digits.FindAllString(s, -1), gone) || slices.Contains(word.FindAllString(s, -1), gone)) {
						t.Fatalf("%s: something of the person is left in a field", f)
					}
				}
			}
			for o, oid := range before.users {
				if o != u && (after.users[o] != oid || after.pics[o] != before.pics[o] || after.full[o] != before.full[o]) {
					t.Fatalf("%s: another person changed", f)
				}
			}
			if again, hits := who.Line(out); hits != nil || string(again) != string(out) {
				t.Fatalf("%s: cleaned twice, it changed again", f)
			}
		}
	}
	if people < 30 {
		t.Fatalf("%d people checked", people)
	}
}

func TestLine(t *testing.T) {
	const page = `<!DOCTYPE html><html><head><title>Gone Person (@gone.one)</title></head><body><script type="application/json" data-x="1">%s</script><script>x("80000001")</script></body></html>`
	line := func(body, text string, vars map[string]any) []byte {
		b, _ := json.Marshal(rawsink.Line{Query: "q", Class: "ok", Body: json.RawMessage(body), Text: text, Vars: vars})
		return b
	}
	for name, c := range map[string]struct {
		body, text string
		vars       map[string]any
		names      []string
		want       string // the line's body, or text
		vart       string
		same, drop bool
	}{
		"a mention in a text stays":                 {body: `{"text":"hi @gone.one 80000001"}`, names: []string{"gone.one"}, same: true},
		"a count and a time that equal the id stay": {body: `{"taken_at":80000001,"like_count":80000001,"n":"80000001"}`, same: true},
		"ids and links": {body: `{"id":"5_80000001","user_id":80000001,"url":"https://x/gone.one/p/A/","user":{"pk":"80000001","username":"Gone.One","full_name":"Gone Person","is_verified":true}}`,
			want: `{"id":"5_` + repl + `","url":"https://x/` + repl + `/p/A/","user":{"full_name":null,"is_verified":null,"pk":"` + repl + `","username":null},"user_id":"` + repl + `"}`},
		"their other id is learned": {body: `{"a":{"pk":"80000001","id":"17841400000000001","username":"gone.one"},"b":{"user":{"id":"17841400000000001","username":"gone.one"},"text":"mine"}}`,
			want: `{"a":{"id":"` + repl + `","pk":"` + repl + `","username":null},"b":{"text":"mine","user":{"id":"` + repl + `","username":null}}}`},
		"posts inside the person stay": {body: `{"pk":"80000001","biography":"b","bio_links":[{"url":"u"}],"timeline":{"edges":[{"node":{"code":"A","user":{"pk":"80000001"}}}]}}`,
			want: `{"bio_links":null,"biography":null,"pk":"` + repl + `","timeline":{"edges":[{"node":{"code":"A","user":{"pk":"` + repl + `"}}}]}}`},
		"a username someone else has now": {body: `{"user":{"pk":"80000002","username":"gone.one","full_name":"New"}}`, names: []string{"gone.one"}, same: true},
		"JSON in a string": {body: `{"x":"{\"user\":{\"pk\":\"80000001\",\"username\":\"gone.one\"}}","y":"gone.one"}`,
			want: `{"x":"{\"user\":{\"pk\":\"` + repl + `\",\"username\":null}}","y":"` + repl + `"}`},
		"the caption Instagram writes": {body: `{"user":{"pk":"80000001","full_name":"Gone Person"},"accessibility_caption":"Photo by Gone Person on May 1."}`,
			want: `{"accessibility_caption":"Photo by ` + repl + ` on May 1.","user":{"full_name":null,"pk":"` + repl + `"}}`},
		"the variables": {body: `{"ok":true}`, vars: map[string]any{"id": "80000001", "username": "gone.one", "first": 12}, names: []string{"gone.one"},
			want: `{"ok":true}`, vart: `{"first":12,"id":"` + repl + `","username":"` + repl + `"}`},
		"lines of JSON": {text: "{\"user\":{\"pk\":\"80000001\"}}\n{\"user\":{\"pk\":\"80000002\"}}\n",
			want: "{\"user\":{\"pk\":\"" + repl + "\"}}\n{\"user\":{\"pk\":\"80000002\"}}"},
		"a page": {text: fmt.Sprintf(page, `{"user":{"pk":"80000001","username":"gone.one"},"text":"</b>"}`),
			want: "<!DOCTYPE html><html><head><title>erased</title></head><body>\n<script type=\"application/json\" data-x=\"1\">" +
				`{"text":"\u003c/b\u003e","user":{"pk":"` + repl + `","username":null}}` + "</script>\n</body></html>"},
		"a page that names them only outside": {text: fmt.Sprintf(page, `{"a":1}`),
			want: "<!DOCTYPE html><html><head><title>erased</title></head><body>\n<script type=\"application/json\" data-x=\"1\">{\"a\":1}</script>\n</body></html>"},
		"a page of another":     {text: "<html>login</html>", same: true},
		"a page without JSON":   {text: `<html><a href="/gone.one/">x</a></html>`, names: []string{"gone.one"}, drop: true},
		"a page with half JSON": {text: fmt.Sprintf(page, `{"user":{"pk":"80000001"`), drop: true},
	} {
		in := line(c.body, c.text, c.vars)
		who := Who{ID: erased(80000001), Names: map[string]string{}}
		for _, n := range c.names {
			who.Names[n] = repl
		}
		out, hits := who.Line(in)
		if c.same {
			if hits != nil || string(out) != string(in) {
				t.Errorf("%s: changed to %s", name, out)
			}
			continue
		}
		var l rawsink.Line
		if err := json.Unmarshal(out, &l); err != nil || !l.Erased || !slices.Equal(hits, []string{repl}) || l.Query != "q" || l.Class != "ok" {
			t.Errorf("%s: %s, %v, %v", name, out, hits, err)
			continue
		}
		var want any
		if got := string(l.Body) + l.Text; c.body != "" && json.Unmarshal([]byte(c.want), &want) == nil {
			w, _ := json.Marshal(want)
			g, _ := json.Marshal(mustDecode(l.Body))
			if string(w) != string(g) {
				t.Errorf("%s:\n got %s\nwant %s", name, g, w)
			}
		} else if got != c.want {
			t.Errorf("%s:\n got %s\nwant %s", name, got, c.want)
		}
		if v, _ := json.Marshal(l.Vars); c.vart != "" && string(v) != c.vart {
			t.Errorf("%s: vars %s", name, v)
		}
		if strings.Contains(string(out), "80000001") || strings.Contains(string(out), "one") {
			t.Errorf("%s: something is left: %s", name, out)
		}
	}
	// A line that can't be read: gone if it names them, kept if not.
	who := Who{ID: erased(80000001)}
	if out, hits := who.Line([]byte(`{"body":{"pk":"80000001"`)); len(hits) != 1 || strings.Contains(string(out), "80000001") {
		t.Errorf("a broken line: %s %v", out, hits)
	}
	if out, hits := who.Line([]byte(`{"body":{"pk":"80000002"`)); hits != nil || string(out) != `{"body":{"pk":"80000002"` {
		t.Errorf("another's broken line: %s %v", out, hits)
	}
}

func mustDecode(b []byte) any {
	v, _ := parse(b)
	return v
}
