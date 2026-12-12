package main

import (
	"flag"
	"io"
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
