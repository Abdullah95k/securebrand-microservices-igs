package client

import (
	"bytes"
	"context"
	"net/http"
	"net/url"
	"os"
	"strings"
	"testing"

	igdetect "github.com/abdullah95k/securebrand-microservices-igs/internal/ig/detect"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/scrape/detect"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/scrape/session"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/scrape/transport"
)

type answer struct {
	status int
	body   []byte
}

func (a answer) Do(context.Context, *transport.Request) (*transport.Response, error) {
	return &transport.Response{Status: a.status, Header: http.Header{"Content-Type": {"text/html"}}, Body: a.body}, nil
}

func (answer) Cookie(*url.URL, string) string     { return "" }
func (answer) Cookies(*url.URL) map[string]string { return nil }
func (answer) SetCookie(*url.URL, string, string) {}
func (answer) Close()                             {}

// The words of a refusal count on a page without what its address asks for;
// on a page with it, they are someone's caption or comment.
func TestWordsOfARefusal(t *testing.T) {
	recorded, err := os.ReadFile("../../../testdata/ig/post_page/post_page_photo/response.html")
	if err != nil {
		t.Fatal(err)
	}
	const code = "DeVqTh_5WWR"
	post := bytes.Replace(recorded, []byte(`"text":"`), []byte(`"text":"Please wait a few minutes, a rate limit, temporarily blocked `), 1)
	if bytes.Equal(post, recorded) || !bytes.Contains(post, []byte(`"code":"`+code+`"`)) {
		t.Fatal("the recorded page has no caption or another code")
	}
	account := `<html><script type="application/json">{"result":{"data":{"xig_user_by_username":{"pk":"1","biography":"rate limit"}}}}</script></html>`
	for _, tc := range []struct {
		name, path string
		in         answer
		want       detect.Class
	}{
		{"a post that says it", "/p/" + code + "/", answer{200, post}, detect.OK},
		{"a reel that says it", "/reel/" + code + "/", answer{200, post}, detect.OK},
		{"a post under its account", "/someone/p/" + code + "/", answer{200, post}, detect.OK},
		{"another post in its place", "/p/other/", answer{200, post}, detect.RateLimited},
		{"an account that says it", "/someone/", answer{200, []byte(account)}, detect.OK},
		{"a place whose posts say it", "/explore/locations/1/", answer{200, post}, detect.OK},
		{"a block page", "/p/" + code + "/", answer{200, []byte(`<html><p>Please wait a few minutes before you try again.</p></html>`)}, detect.RateLimited},
		{"a block page for an account", "/someone/", answer{200, []byte(`<html><p>Please wait a few minutes before you try again.</p></html>`)}, detect.RateLimited},
		{"a block page drawn by script", "/p/" + code + "/", answer{200, []byte(`<html><script type="application/json">{"error":"rate limit","` + code + `":null}</script></html>`)}, detect.RateLimited},
		{"HTTP 429, whatever it holds", "/p/" + code + "/", answer{429, post}, detect.RateLimited},
		{"HTTP 401, whatever it holds", "/p/" + code + "/", answer{401, post}, detect.RateLimited},
	} {
		var reqs []*transport.Request
		id := testIdentity(t, &reqs, nil)
		id.Doer = tc.in
		pl, err := (&session.Loader{Rules: igdetect.Rules(), Hooks: Hooks()}).Load(context.Background(), id, strings.TrimSuffix(BaseURL, "/")+tc.path)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		// The recorded pages carry no tokens, so a good one still asks for
		// another bootstrap.
		got := pl.Class
		if got == detect.SoftError && pl.Reason == "no tokens in html" {
			got = detect.OK
		}
		if got != tc.want {
			t.Errorf("%s: %s (%s), want %s", tc.name, pl.Class, pl.Reason, tc.want)
		}
	}
}
