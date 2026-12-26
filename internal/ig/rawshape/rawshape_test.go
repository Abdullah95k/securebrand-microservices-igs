package rawshape

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/tidwall/gjson"

	"github.com/abdullah95k/securebrand-microservices-igs/internal/crawl/rawsink"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/ig/parse"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/scrape/htmlx"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/scrape/walk"
)

const code = "SecretCode1"

// page is a post page with its route and the answer of its post query.
func page(title, route, view, result string) rawsink.Line {
	return rawsink.Line{Query: "post_page", Class: "schema_drift", Vars: map[string]any{"shortcode": code}, Text: `<!DOCTYPE html><html><head><title>` + title + `</title>
<meta property="og:title" content="Hidden Person on Instagram: words">` +
		`<script type="application/json" data-sjs>{"require":[["CometPlatformRootClient","init",[],[{"initialRouteInfo":{"route":{` +
		`"canonicalRouteName":"` + route + `","tracePolicy":"polaris.` + route + `","url":"/p/` + code + `/","params":{"shortcode":"` + code + `"},` +
		`"rootView":{"resource":{"__dr":"` + view + `"},"props":{"page_type":"kind_a","media_owner_username":"hidden.person","page_logging":{"name":"postPage","params":{"owner":"hidden.person"}},"enabled":true}},` +
		`"hashtags":["Hidden","person"]}}}]]]}</script>` +
		`<script>x="adp_PolarisPostRootQueryRelayPreloader_123"</script>` +
		`<script type="application/json" data-sjs>{"require":[["RelayPrefetchedStreamCache","next",[],["k",{"__bbox":{"result":` + result + `}}]]]}</script></head></html>`}
}

func TestOf(t *testing.T) {
	post := `{"data":{"xig_polaris_media":{"if_not_gated_logged_out":{"pk":"1","code":"` + code + `","taken_at":1766000000,"caption":{"text":"hidden words"}}}}}`
	read := Of(page("Hidden Person on Instagram: words", "PostRoute", "PolarisPostRoot.react", post))
	if read.Held != "" || read.Title != "another" || !read.NamesPost {
		t.Errorf("a readable page: %+v", read)
	}
	gone := Of(page("Page not found &#x2022; Instagram", "HttpErrorRoute", "PolarisErrorRoot.react",
		`{"data":{"viewer":{"user":null,"name":"Hidden Person"},"notice":"hidden words"},"errors":[{"message":"hidden words","code":1675002,"severity":"CRITICAL"}]}`))
	for _, c := range []struct{ name, got, want string }{
		{"held", gone.Held, parse.HeldNoPost},
		{"title", gone.Title, "Page not found • Instagram"},
		{"phrases", strings.Join(gone.Phrases, ","), "Page not found"},
		{"routes", strings.Join(gone.Routes, ","), "HttpErrorRoute,polaris.HttpErrorRoute"},
		{"views", strings.Join(gone.Views, ","), "PolarisErrorRoot.react"},
		{"pages", strings.Join(gone.Pages, ","), "page_type:kind_a,postPage"},
		{"props", strings.Join(gone.Props, ","), "enabled:bool,media_owner_username:text,page_logging:object,page_type:text,params.shortcode:text"},
		{"queries", strings.Join(gone.Queries, ","), "PolarisPostRootQuery"},
		{"data", strings.Join(gone.Data, ","), "notice:text,viewer.user:null,viewer:object"},
		{"errors", strings.Join(gone.Errors, ","), "error:1675002:CRITICAL"},
	} {
		if c.got != c.want {
			t.Errorf("%s: %q, want %q", c.name, c.got, c.want)
		}
	}

	var bad, good Set
	for range 3 {
		bad.Add(gone)
	}
	good.Add(read)
	bad.Top(1)
	if bad.Count != 3 || len(bad.Groups) != 1 || bad.Groups[0].Count != 3 || bad.Groups[0].KBMax == 0 {
		t.Errorf("the same shape is one group: %+v", bad)
	}
	only := bad.Compare(&good)
	if !slices.Contains(only, "route HttpErrorRoute") || !slices.Contains(only, "module PolarisErrorRoot.react") || slices.Contains(only, "page postPage") {
		t.Errorf("only the unreadable: %v", only)
	}
	if len(good.Compare(&Set{})) != 0 {
		t.Error("compared with nothing")
	}
	many := Set{Count: 1, names: map[string]int{"route A": 1}}
	for i := range 200 {
		many.names["module M"+strconv.Itoa(i)] = 1
	}
	if got := many.Compare(&good); len(got) != maxNames || got[0] != "route A" {
		t.Errorf("%d names, the first %q; want %d, the modules last", len(got), got[0], maxNames)
	}
	b, err := json.Marshal([]any{read, gone, bad, good, only, good.Compare(&bad)})
	if err != nil {
		t.Fatal(err)
	}
	for _, private := range []string{"idden", "person", code, "words", "123"} {
		if strings.Contains(string(b), private) {
			t.Errorf("the description holds %q: %s", private, b)
		}
	}
}

// Of a recorded page, only code names come out: no value of the post's
// fields does, but for the components it names ("….react").
func TestOfRecordedPages(t *testing.T) {
	files, _ := filepath.Glob("../../../testdata/ig/post_page/*/response.html")
	if len(files) == 0 {
		t.Fatal("no recorded pages")
	}
	for _, f := range files {
		body, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		var set Set
		set.Add(Of(rawsink.Line{Query: "post_page", Class: "ok", Text: string(body)}))
		b, _ := json.Marshal(set)
		if !strings.Contains(string(b), "xig_polaris_media:object") {
			t.Errorf("%s: no post field in %s", f, b)
		}
		names, _ := json.Marshal(set.Compare(&Set{Count: 1}))
		texts := 0
		var values func(gjson.Result)
		values = func(v gjson.Result) {
			if v.Type == gjson.String && len(v.Str) >= 5 && !strings.HasSuffix(v.Str, ".react") {
				if texts++; strings.Contains(string(b)+string(names), v.Str) {
					t.Errorf("%s: the description holds a value of the post: %q", f, v.Str)
				}
			}
			if v.IsObject() || v.IsArray() {
				v.ForEach(func(_, x gjson.Result) bool { values(x); return true })
			}
		}
		for _, blob := range htmlx.JSONBlobs(body) {
			for _, post := range walk.FindAll(blob, "xig_polaris_media") {
				values(post)
			}
		}
		if texts < 5 {
			t.Errorf("%s: only %d values looked for", f, texts)
		}
	}
}
