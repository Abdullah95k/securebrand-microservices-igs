package parse

import (
	"strings"

	"github.com/abdullah95k/securebrand-microservices-igs/internal/scrape/htmlx"
	"github.com/abdullah95k/securebrand-microservices-igs/internal/scrape/walk"
)

// Shows reports whether a page holds what its address asks for: a post's
// page its post, any other page (an account's, a place's) an account or a
// post. Such a page wasn't refused, whatever the words in it say: they are
// people's own.
func Shows(path string, html []byte) bool {
	code, post := "", false
	parts := strings.Split(strings.Trim(path, "/"), "/")
	for i, p := range parts[:len(parts)-1] {
		if p == "p" || p == "reel" {
			code, post = parts[i+1], true
		}
	}
	for _, blob := range htmlx.JSONBlobs(html) {
		if mediaByCode(blob, code).Exists() || !post && walk.Find(blob, "xig_user_by_username").IsObject() {
			return true
		}
	}
	return false
}
