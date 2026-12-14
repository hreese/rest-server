package storage

import (
	"path/filepath"
	"testing"
)

// names maps file names to the slash-separated location they must resolve
// to below the storage root; ".." must never escape the root.
var names = []struct {
	name string
	want string
}{
	{"foo/bar", "foo/bar"},
	{"foo/../bar", "bar"},
	{"../bar", "bar"},
	{"..", ""},
	{"../..", ""},
	{"repo/data", "repo/data"},
	{"repo/data/../..", ""},
	{"repo/data/../data/../../..", ""},
	{"/repo//config", "repo/config"},
	{"", ""},
}

func TestFilesystemPath(t *testing.T) {
	root := filepath.FromSlash("/srv/server")
	s := NewFilesystem(root, false)
	for _, test := range names {
		got := s.path(test.name)
		want := filepath.Join(root, filepath.FromSlash(test.want))
		if got != want {
			t.Errorf("path(%q) = %q, want %q", test.name, got, want)
		}
	}
}

func TestS3Key(t *testing.T) {
	for _, prefix := range []string{"", "pre/fix"} {
		s := &S3{prefix: prefix}
		for _, test := range names {
			want := test.want
			if prefix != "" {
				want = prefix
				if test.want != "" {
					want += "/" + test.want
				}
			}
			if got := s.key(test.name); got != want {
				t.Errorf("prefix %q: key(%q) = %q, want %q", prefix, test.name, got, want)
			}
		}
	}
}
