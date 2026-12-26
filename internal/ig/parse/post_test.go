package parse

import (
	"strings"
	"testing"
)

// A post page without its post says what it held instead. "No such post"
// (null) is not drift, unless an error came with it; a page of another
// shape is.
func TestPostPageHeld(t *testing.T) {
	const media = `{"pk":"1","code":"AAA","taken_at":1766000000}`
	for _, tc := range []struct{ name, result, held string }{
		{"found", `{"data":{"xig_polaris_media":{"if_not_gated_logged_out":` + media + `}}}`, ""},
		{"found beside a null", `{"data":{"xig_polaris_media":null,"other":` + media + `}}`, ""},
		{"no such post", `{"data":{"xig_polaris_media":null}}`, HeldEmpty},
		{"no such post, no errors", `{"data":{"xig_polaris_media":null},"errors":[]}`, HeldEmpty},
		{"the read failed", `{"data":{"xig_polaris_media":null},"errors":[{"message":"x"}]}`, HeldError},
		{"walled", `{"data":{"xig_polaris_media":{"id":"P","if_not_gated_logged_out":null}}}`, HeldGated},
		{"no post field", `{"data":{"xig_media_v2":{"id":"P"}}}`, HeldNoPost},
		{"null outside an answer", `{"variables":{"xig_polaris_media":null}}`, HeldNoPost},
		{"another post", `{"data":{"xig_polaris_media":{"if_not_gated_logged_out":{"pk":"2","code":"BBB","taken_at":1}}}}`, HeldOtherPost},
		{"no time", `{"data":{"xig_polaris_media":{"if_not_gated_logged_out":{"pk":"1","code":"AAA"}}}}`, HeldIncomplete},
	} {
		html := `<html><script type="application/json" data-sjs>{"require":[["x",[{"__bbox":{"result":` + tc.result + `}}]]]}</script></html>`
		res, rep := PostPage([]byte(html), "AAA", "https://www.instagram.com")
		if res.Held != tc.held || res.Gone != (tc.held == HeldEmpty) || res.Private || res.Gated != (tc.held == HeldGated) || rep.OK() != (tc.held == "") {
			t.Errorf("%s: held %q, gone %v, gated %v, ok %v; want held %q", tc.name, res.Held, res.Gone, res.Gated, rep.OK(), tc.held)
		}
	}
}

// A page served with another route than the post's: Instagram's error page
// is a post that is gone, unless it names a cause; a private account's page
// says so. Both together, or a route igs doesn't know, are drift.
func TestPostPageRoute(t *testing.T) {
	const (
		failed  = `{"route":{"canonicalRouteName":"comet.igweb.PolarisErrorRoute","tracePolicy":"polaris.httpErrorPage","rootView":{"props":{"page_type":"x","failure_reason":%,"restricted_age":%}}}}`
		private = `{"route":{"tracePolicy":"polaris.privatePostPage","params":{"shortcode":"AAA"},"rootView":{"props":{"username":"x"}}}}`
	)
	page := func(reason, age string) string {
		return strings.Replace(strings.Replace(failed, "%", reason, 1), "%", age, 1)
	}
	for _, tc := range []struct{ name, json, held string }{
		{"error page", page("null", "null"), HeldNotAvailable},
		{"error page with a reason", page(`"X"`, "null"), HeldErrorPage},
		{"error page with an age", page("null", "18"), HeldErrorPage},
		{"error page without its properties", `{"route":{"tracePolicy":"polaris.httpErrorPage"}}`, HeldErrorPage},
		{"private", private, HeldPrivate},
		{"both", `[` + private + `,` + page("null", "null") + `]`, HeldErrorPage},
		{"another route", `{"route":{"tracePolicy":"polaris.newPostPage","rootView":{"props":{"failure_reason":null}}}}`, HeldNoPost},
		{"the post's route, no post", `{"route":{"tracePolicy":"polaris.postPage"}}`, HeldNoPost},
		{"the read failed", `[` + page("null", "null") + `,{"data":{"xig_polaris_media":null},"errors":[{"message":"x"}]}]`, HeldError},
		{"the post, whatever the route", `[` + private + `,{"data":{"xig_polaris_media":{"if_not_gated_logged_out":{"pk":"1","code":"AAA","taken_at":1766000000}}}}]`, ""},
	} {
		html := `<html><script type="application/json" data-sjs>{"require":[["x",[{"__bbox":` + tc.json + `}]]]}</script></html>`
		res, rep := PostPage([]byte(html), "AAA", "https://www.instagram.com")
		if res.Held != tc.held || res.Gone != (tc.held == HeldNotAvailable) || res.Private != (tc.held == HeldPrivate) || res.Gated || rep.OK() != (tc.held == "") {
			t.Errorf("%s: held %q, gone %v, private %v, ok %v; want held %q", tc.name, res.Held, res.Gone, res.Private, rep.OK(), tc.held)
		}
	}
}
