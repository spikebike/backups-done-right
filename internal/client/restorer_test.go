package client

import (
	"path/filepath"
	"strings"
	"testing"
)

func TestResolveRestorePath(t *testing.T) {
	outDir := filepath.Join(t.TempDir(), "restore-root")

	goodCases := []struct {
		rel  string
		base string
		want string
	}{
		{"/home/alice/docs/report.pdf", "/home/alice", filepath.Join(outDir, "docs", "report.pdf")},
		{"/home/alice/docs/report.pdf", "/home/alice/docs/report.pdf", filepath.Join(outDir, "report.pdf")},
		{"/etc/hosts", "", filepath.Join(outDir, "etc", "hosts")},
		{"subdir/file.txt", "", filepath.Join(outDir, "subdir", "file.txt")},
		{`C:\Users\Alice\notes.txt`, "", filepath.Join(outDir, "Users", "Alice", "notes.txt")},
	}

	for _, tc := range goodCases {
		got, err := ResolveRestorePath(outDir, tc.rel, tc.base)
		if err != nil {
			t.Fatalf("ResolveRestorePath(%q, %q) unexpected error: %v", tc.rel, tc.base, err)
		}
		if got != tc.want {
			t.Fatalf("ResolveRestorePath(%q, %q) = %q, want %q", tc.rel, tc.base, got, tc.want)
		}
	}

	badCases := []struct {
		rel  string
		base string
	}{
		{"../../etc/passwd", ""},
		{"/home/alice/../../../etc/passwd", "/home/alice"},
		{"subdir/../../escape.txt", ""},
		{`..\..\Windows\System32\evil.dll`, ""},
		{"foo\x00bar", ""},
		{"", ""},
		{".", ""},
		{"..", ""},
		{"/", ""},
	}

	for _, tc := range badCases {
		if got, err := ResolveRestorePath(outDir, tc.rel, tc.base); err == nil {
			t.Fatalf("ResolveRestorePath(%q, %q) succeeded with %q, expected traversal/invalid path rejection", tc.rel, tc.base, got)
		}
	}
}

func FuzzResolveRestorePath(f *testing.F) {
	f.Add("/home/user/file.txt", "/home/user")
	f.Add("../../etc/passwd", "")
	f.Add(`..\..\etc\shadow`, "")
	f.Add("/a/b/../../../c", "/a")
	f.Add("dir/./sub/../file", "")
	f.Add("C:\\Users\\..\\..\\pwn", "")
	f.Add("\x00/etc/passwd", "")

	outDir := filepath.Join(f.TempDir(), "out")
	absRoot, err := filepath.Abs(outDir)
	if err != nil {
		f.Fatal(err)
	}

	f.Fuzz(func(t *testing.T, rel, base string) {
		got, err := ResolveRestorePath(outDir, rel, base)
		if err != nil {
			return
		}
		absGot, err := filepath.Abs(got)
		if err != nil {
			t.Fatalf("filepath.Abs(%q): %v", got, err)
		}
		r, err := filepath.Rel(absRoot, absGot)
		if err != nil {
			t.Fatalf("filepath.Rel(%q, %q): %v", absRoot, absGot, err)
		}
		if r == "." || r == ".." || strings.HasPrefix(r, ".."+string(filepath.Separator)) || filepath.IsAbs(r) {
			t.Fatalf("ResolveRestorePath escaped root! rel=%q base=%q -> %q (rel=%q)", rel, base, absGot, r)
		}
	})
}
