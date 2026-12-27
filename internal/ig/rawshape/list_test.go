package rawshape

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/abdullah95k/securebrand-microservices-igs/internal/crawl/rawsink"
)

const secret = "SECRETVALUE"

func gridLine(edges, errs, exit string, restricted bool) rawsink.Line {
	return rawsink.Line{Query: "grid_first", Class: "ok", Exit: exit, Vars: map[string]any{"username": "Some_Name"},
		Body: json.RawMessage(fmt.Sprintf(`{"data":{"xig_user_by_username":{"id":"17841400000000001","username":"some_name",
			"biography":"%s","some_name":true,"is_restricted":%v,"follower_count":123456,"profile_pic_url":"https://x.example/%s",
			"polaris_ordered_timeline_connection":{"edges":[%s],"page_info":{"has_next_page":false,"end_cursor":null}}}},
			"errors":[%s],"extensions":{"is_final":true}}`, secret, restricted, secret, edges, errs))}
}

// What comes out are field names, yes/no answers, lengths and error codes;
// no value, not even one that stands where a field name or a path could.
func TestListsTellNoContent(t *testing.T) {
	post := `{"node":{"pk":"3000000000000000001","code":"` + secret + `","caption":{"text":"` + secret + `"}}}`
	var empty, others Lists
	for range 3 {
		empty.Add(1, ListOf(gridLine("", `{"message":"field_exception for `+secret+`","severity":"ERROR","code":1675030,
			"path":["xig_user_by_username","some_name",3,"edges"]}`, "isp#3", true), "some_name"))
	}
	empty.Add(2, ListOf(gridLine("", "", "isp#4", true), "some_name"))
	others.Add(3, ListOf(gridLine(post+","+post, "", "isp#3", false), "some_name"))
	diff := empty.Differences(&others)
	b, err := json.Marshal(map[string]any{"empty": empty, "others": others, "differences": diff})
	if err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{secret, "some_name", "Some_Name", "17841400000000001", "3000000000000000001", "123456", "https:"} {
		if strings.Contains(string(b), bad) {
			t.Errorf("%q came out: %s", bad, b)
		}
	}
	if empty.Answers != 4 || empty.Accounts != 2 || empty.WithPosts != 0 || others.WithPosts != 1 || others.PostsMax != 2 {
		t.Errorf("counts: %+v / %+v", empty, others)
	}
	const edges = "xig_user_by_username.polaris_ordered_timeline_connection.edges"
	if empty.ListLengths[edges] != [2]int{0, 0} || others.ListLengths[edges] != [2]int{2, 2} {
		t.Errorf("lengths: %v / %v", empty.ListLengths, others.ListLengths)
	}
	if n := empty.Errors[`code=1675030, severity=ERROR, says "field_exception", at xig_user_by_username.#.#.edges`]; n != 3 {
		t.Errorf("errors: %v", empty.Errors)
	}
	if empty.Exits["isp#3"] != 3 || empty.Exits["isp#4"] != 1 {
		t.Errorf("exits: %v", empty.Exits)
	}
	for _, want := range []Difference{{edges + ":no items", 100, 0}, {edges + ":items", 0, 100}, {"xig_user_by_username.is_restricted:true", 100, 0}} {
		if !slices.Contains(diff, want) {
			t.Errorf("no difference %+v in %+v", want, diff)
		}
	}
	if slices.ContainsFunc(diff, func(d Difference) bool { return strings.Contains(d.What, "biography") }) {
		t.Errorf("what both have is no difference: %+v", diff)
	}
}
