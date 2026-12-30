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

// A list that says a post has no caption isn't one that says nothing of it.
func TestGridCaptionShown(t *testing.T) {
	const answer = `{"data":{"xig_user_by_username":{"id":"2","polaris_ordered_timeline_connection":{"edges":[
		{"node":{"pk":"3100000000000000001","code":"A","media_type":1,"caption":{"text":"words"},"user":{"pk":"1"}}},
		{"node":{"pk":"3100000000000000002","code":"B","media_type":1,"caption":null,"user":{"pk":"1"}}},
		{"node":{"pk":"3100000000000000003","code":"C","media_type":1,"user":{"pk":"1"}}}],"page_info":{"has_next_page":false}}}}}`
	res, _ := Grid([]gjson.Result{gjson.Parse(answer)})
	if len(res.Items) != 3 {
		t.Fatalf("%d posts, want 3", len(res.Items))
	}
	for i, want := range []struct {
		text  string
		shown bool
	}{{"words", true}, {"", true}, {"", false}} {
		if it := res.Items[i]; it.Caption != want.text || it.CaptionShown != want.shown {
			t.Errorf("%s: %q, shown %v; want %q, %v", it.Shortcode, it.Caption, it.CaptionShown, want.text, want.shown)
		}
	}
}
