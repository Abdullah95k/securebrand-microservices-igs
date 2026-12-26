package parse

import "testing"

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
		if res.Held != tc.held || res.Gone != (tc.held == HeldEmpty) || res.Gated != (tc.held == HeldGated) || rep.OK() != (tc.held == "") {
			t.Errorf("%s: held %q, gone %v, gated %v, ok %v; want held %q", tc.name, res.Held, res.Gone, res.Gated, rep.OK(), tc.held)
		}
	}
}
