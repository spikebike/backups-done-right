package main

import (
	"flag"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestParseSubcommandFlags(t *testing.T) {
	t.Run("trailing equals flag", func(t *testing.T) {
		fs := flag.NewFlagSet("updateclient", flag.ContinueOnError)
		fs.SetOutput(io.Discard)
		maxGB := fs.Uint64("max", 0, "max GB")

		pos, err := parseSubcommandFlags(fs, []string{"1", "trusted", "--max=2500"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if *maxGB != 2500 {
			t.Fatalf("expected maxGB=2500, got %d", *maxGB)
		}
		wantPos := []string{"1", "trusted"}
		if !reflect.DeepEqual(pos, wantPos) {
			t.Fatalf("expected positional %v, got %v", wantPos, pos)
		}
	})

	t.Run("trailing space-separated flag", func(t *testing.T) {
		fs := flag.NewFlagSet("updateclient", flag.ContinueOnError)
		fs.SetOutput(io.Discard)
		maxGB := fs.Uint64("max", 0, "max GB")

		pos, err := parseSubcommandFlags(fs, []string{"1", "trusted", "--max", "2500"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if *maxGB != 2500 {
			t.Fatalf("expected maxGB=2500, got %d", *maxGB)
		}
		wantPos := []string{"1", "trusted"}
		if !reflect.DeepEqual(pos, wantPos) {
			t.Fatalf("expected positional %v, got %v", wantPos, pos)
		}
	})

	t.Run("interspersed bool and value flags", func(t *testing.T) {
		fs := flag.NewFlagSet("ls", flag.ContinueOnError)
		fs.SetOutput(io.Discard)
		backupID := fs.Int64("b", 0, "backup id")
		all := fs.Bool("a", false, "include deleted")

		pos, err := parseSubcommandFlags(fs, []string{"-a", "/data/docs", "-b", "7"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !*all || *backupID != 7 {
			t.Fatalf("expected all=true backupID=7, got all=%v backupID=%d", *all, *backupID)
		}
		wantPos := []string{"/data/docs"}
		if !reflect.DeepEqual(pos, wantPos) {
			t.Fatalf("expected positional %v, got %v", wantPos, pos)
		}
	})

	t.Run("double dash stops flag parsing", func(t *testing.T) {
		fs := flag.NewFlagSet("restore", flag.ContinueOnError)
		fs.SetOutput(io.Discard)
		backupID := fs.Int64("b", 0, "backup id")

		pos, err := parseSubcommandFlags(fs, []string{"-b", "3", "--", "-weird-file", "--max=99"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if *backupID != 3 {
			t.Fatalf("expected backupID=3, got %d", *backupID)
		}
		wantPos := []string{"-weird-file", "--max=99"}
		if !reflect.DeepEqual(pos, wantPos) {
			t.Fatalf("expected positional %v, got %v", wantPos, pos)
		}
	})

	t.Run("unknown flag fails", func(t *testing.T) {
		fs := flag.NewFlagSet("updateclient", flag.ContinueOnError)
		fs.SetOutput(io.Discard)
		_ = fs.Uint64("max", 0, "max GB")

		if _, err := parseSubcommandFlags(fs, []string{"1", "trusted", "--bogus=5"}); err == nil {
			t.Fatal("expected error for unknown flag, got nil")
		}
	})
}

func TestExpandHomeAndResolveExcludes(t *testing.T) {
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		t.Skip("no user home dir available")
	}

	if got := expandHomePath("~"); got != home {
		t.Fatalf("expandHomePath(~) = %q, want %q", got, home)
	}
	if got := expandHomePath("~/models"); got != filepath.Join(home, "models") {
		t.Fatalf("expandHomePath(~/models) = %q, want %q", got, filepath.Join(home, "models"))
	}
	if got := expandHomePath("/abs/path"); got != "/abs/path" {
		t.Fatalf("expandHomePath(/abs/path) = %q, want /abs/path", got)
	}

	gotEx := resolveExcludesForRoot(home, []string{
		"~/models",
		".cache",
		"work/tmp/",
		filepath.Join(home, "models"), // duplicate should be deduplicated
		"/var/tmp/skip",
		"**/.cache",
		"**/Code Cache",
		"*.tmp",
		"projects/*/tmp",
	})
	wantEx := []string{
		filepath.Join(home, "models"),
		filepath.Join(home, ".cache"),
		filepath.Join(home, "work", "tmp"),
		"/var/tmp/skip",
		"**/.cache",
		"**/Code Cache",
		"*.tmp",
		filepath.Join(home, "projects", "*", "tmp"),
	}
	if !reflect.DeepEqual(gotEx, wantEx) {
		t.Fatalf("resolveExcludesForRoot = %v, want %v", gotEx, wantEx)
	}

	gotGlobal := resolveGlobalExcludes([]string{
		"~/models",
		"**/.cache",
		"*.swp",
		"**/.cache",
	})
	wantGlobal := []string{
		filepath.Join(home, "models"),
		"**/.cache",
		"*.swp",
	}
	if !reflect.DeepEqual(gotGlobal, wantGlobal) {
		t.Fatalf("resolveGlobalExcludes = %v, want %v", gotGlobal, wantGlobal)
	}

	// Repeatable --exclude flag parsing
	fs := flag.NewFlagSet("backup", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	var excludes stringSliceFlag
	fs.Var(&excludes, "exclude", "exclude path")
	pos, err := parseSubcommandFlags(fs, []string{"~", "--exclude", "~/models", "--exclude=.cache"})
	if err != nil {
		t.Fatalf("parseSubcommandFlags: %v", err)
	}
	if !reflect.DeepEqual(pos, []string{"~"}) {
		t.Fatalf("pos = %v, want [~]", pos)
	}
	if !reflect.DeepEqual([]string(excludes), []string{"~/models", ".cache"}) {
		t.Fatalf("excludes = %v, want [~/models .cache]", excludes)
	}
}
