package parse

import "testing"

// The analysis makes these ids itself, from a post's number: the list's
// picture, and the one its page gives, "original" for a photo or a carousel
// and "thumbnail" for a reel or a video.
func TestMediaIDsOthersMake(t *testing.T) {
	for in, want := range map[[2]string]string{
		{"3000000000000000001", "list"}:      "73b4041f-1d56-5aef-b913-b5b9bf7de422",
		{"3000000000000000001", "original"}:  "5878252a-24de-5a53-a978-2ec6bc984a6b",
		{"3000000000000000001", "thumbnail"}: "1165ee73-6c09-5b85-9868-10a26fbaf091",
		{"3000000000000000001", "hd"}:        "4381192c-87fa-58dd-8fa7-dd9090d8a947",
	} {
		if got := MediaID(in[0], in[1]); got != want {
			t.Errorf("%s|%s: %s, want %s", in[0], in[1], got, want)
		}
	}
}
