package parse

import (
	"testing"

	"github.com/tidwall/gjson"
)

// A list asked for by username says null for an account that is gone; every
// other answer without the list is one igs can't read.
func TestGridOfAGoneAccount(t *testing.T) {
	for name, tc := range map[string]struct {
		answer   string
		notFound bool
		ok       bool
	}{
		"no user":               {`{"data":{"xig_user_by_username":null}}`, true, true},
		"a user without a list": {`{"data":{"xig_user_by_username":{"pk":"1","id":"2"}}}`, false, false},
		"no node for an id":     {`{"data":{"node":null}}`, false, false},
		"nothing igs knows":     {`{"data":{}}`, false, false},
		"a user with no posts":  {`{"data":{"xig_user_by_username":{"id":"2","polaris_ordered_timeline_connection":{"edges":[],"page_info":{"has_next_page":false}}}}}`, false, true},
	} {
		res, rep := Grid([]gjson.Result{gjson.Parse(tc.answer)})
		if res.NotFound != tc.notFound || rep.OK() != tc.ok {
			t.Errorf("%s: not found %v, readable %v; want %v, %v", name, res.NotFound, rep.OK(), tc.notFound, tc.ok)
		}
	}
}
