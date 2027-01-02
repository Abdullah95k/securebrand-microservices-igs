package parse

import (
	"testing"

	"github.com/tidwall/gjson"
)

// An error for the list itself, or one that names no field beside an empty
// list, breaks it; an error for a field of one post doesn't.
func TestListBroken(t *testing.T) {
	const post = `{"node":{"pk":"3000000000000000001","code":"AAA","media_type":1}}`
	answer := func(edges, errs string) []gjson.Result {
		return []gjson.Result{gjson.Parse(`{"data":{"xig_user_by_username":{"id":"178","polaris_ordered_timeline_connection":{"edges":[` + edges +
			`],"page_info":{"has_next_page":false,"end_cursor":null}}}},"errors":[` + errs + `]}`)}
	}
	for _, tc := range []struct {
		name, edges, errs string
		want              bool
	}{
		{"no error", "", "", false},
		{"for its edges", "", `{"path":["xig_user_by_username","polaris_ordered_timeline_connection","edges"]}`, true},
		{"for its page_info", post, `{"path":["xig_user_by_username","polaris_ordered_timeline_connection","page_info"]}`, true},
		{"for the connection", "", `{"path":["xig_user_by_username","polaris_ordered_timeline_connection"]}`, true},
		{"for no field, empty", "", `{"message":"x"}`, true},
		{"for no field, with posts", post, `{"message":"x"}`, false},
		{"for a post's field", post, `{"path":["xig_user_by_username","polaris_ordered_timeline_connection","edges",0,"node","caption"]}`, false},
		{"for another field, empty", "", `{"path":["xig_user_by_username","biography"]}`, false},
	} {
		res, rep := Grid(answer(tc.edges, tc.errs))
		if res.Broken != tc.want || !rep.OK() || !res.Ends() {
			t.Errorf("%s: broken %v, want %v (%v)", tc.name, res.Broken, tc.want, rep.Missing)
		}
	}
	reels := []gjson.Result{gjson.Parse(`{"data":{"node":{"polaris_clips_connection":{"edges":[],"page_info":null}}},
		"errors":[{"path":["node","polaris_clips_connection","edges"]}]}`)}
	if res, _ := Reels(reels); !res.Broken || !res.Ends() {
		t.Errorf("reels: %+v", res)
	}
	comments := []gjson.Result{gjson.Parse(`{"data":{"xig_polaris_media":{"pk":"1","comments_connection":{"edges":[],"page_info":{"has_next_page":false,"end_cursor":null}}}},
		"errors":[{"path":["xig_polaris_media","comments_connection","edges"]}]}`)}
	if res, rep := Comments(comments, CommentContext{MediaPK: 1}); !res.Broken || !res.Ends() || !rep.OK() {
		t.Errorf("comments: %+v (%v)", res, rep.Missing)
	}
}
