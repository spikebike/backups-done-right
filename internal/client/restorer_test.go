package client

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	clientdb "p2p-backup/internal/db"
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

func TestListBackedUpFiles(t *testing.T) {
	ctx := context.Background()
	database, err := clientdb.InitClientDB(filepath.Join(t.TempDir(), "client.db"))
	if err != nil {
		t.Fatalf("InitClientDB: %v", err)
	}
	defer database.Close()

	// Seed 2 backups, 2 directories, 3 files (one updated in backup #2, one deleted in backup #2)
	_, err = database.Exec(`
		INSERT INTO backups (id, start_time, status) VALUES
		  (1, '2026-12-01 10:00:00', 'completed'),
		  (2, '2026-12-02 10:00:00', 'completed');
		INSERT INTO directories (id, full_path, first_seen, last_seen) VALUES
		  (1, '/home/alice/docs',   '2026-12-01 10:00:00', '2026-12-02 10:00:00'),
		  (2, '/home/alice/photos', '2026-12-02 10:00:00', '2026-12-02 10:00:00');
		INSERT INTO files (id, dir_id, filename, deleted) VALUES
		  (1, 1, 'notes.txt', 0),
		  (2, 1, 'old.txt', 1),
		  (3, 2, 'cat.jpg', 0);
		INSERT INTO file_versions (id, file_id, backup_id, mtime, size, hash_plain) VALUES
		  (1, 1, 1, 1700000100, 100, 'h1'),
		  (2, 1, 2, 1700000200, 250, 'h2'),
		  (3, 2, 1, 1700000100, 50,  'h3'),
		  (4, 3, 2, 1700000200, 999, 'h4');
	`)
	if err != nil {
		t.Fatalf("seed db: %v", err)
	}

	// 1. Latest active files (excludes deleted old.txt)
	latest, err := ListBackedUpFiles(database, ctx, "", 0, false)
	if err != nil {
		t.Fatalf("ListBackedUpFiles latest: %v", err)
	}
	if len(latest) != 2 {
		t.Fatalf("expected 2 active files, got %d: %+v", len(latest), latest)
	}
	if latest[0].FullPath != "/home/alice/docs/notes.txt" || latest[0].Size != 250 || latest[0].VersionCount != 2 || latest[0].BackupID != 2 {
		t.Fatalf("unexpected notes.txt entry: %+v", latest[0])
	}
	if latest[1].FullPath != "/home/alice/photos/cat.jpg" || latest[1].Size != 999 || latest[1].VersionCount != 1 {
		t.Fatalf("unexpected cat.jpg entry: %+v", latest[1])
	}

	// 2. Include deleted (-a)
	withDel, err := ListBackedUpFiles(database, ctx, "", 0, true)
	if err != nil {
		t.Fatalf("ListBackedUpFiles includeDeleted: %v", err)
	}
	if len(withDel) != 3 {
		t.Fatalf("expected 3 files with includeDeleted=true, got %d", len(withDel))
	}

	// 3. Point-in-time Backup #1 (-b 1): notes.txt at v1 (size 100), old.txt present, cat.jpg absent
	b1, err := ListBackedUpFiles(database, ctx, "", 1, false)
	if err != nil {
		t.Fatalf("ListBackedUpFiles backup 1: %v", err)
	}
	if len(b1) != 2 {
		t.Fatalf("expected 2 files as of backup #1, got %d: %+v", len(b1), b1)
	}
	if b1[0].FullPath != "/home/alice/docs/notes.txt" || b1[0].Size != 100 || b1[0].VersionCount != 1 || b1[0].BackupID != 1 {
		t.Fatalf("unexpected backup #1 notes.txt entry: %+v", b1[0])
	}
	if b1[1].FullPath != "/home/alice/docs/old.txt" {
		t.Fatalf("expected old.txt in backup #1, got %+v", b1[1])
	}

	// 4. Path prefix filter
	filtered, err := ListBackedUpFiles(database, ctx, "/home/alice/photos", 0, false)
	if err != nil {
		t.Fatalf("ListBackedUpFiles prefix: %v", err)
	}
	if len(filtered) != 1 || filtered[0].FullPath != "/home/alice/photos/cat.jpg" {
		t.Fatalf("unexpected prefix result: %+v", filtered)
	}
}

func TestFindRestorablePathsExactBoundaryAndBackupID(t *testing.T) {
	ctx := context.Background()
	database, err := clientdb.InitClientDB(":memory:")
	if err != nil {
		t.Fatalf("InitClientDB: %v", err)
	}
	defer database.Close()

	_, err = database.Exec(`
		INSERT INTO backups (id, start_time, status) VALUES
		  (1, '2026-12-01 10:00:00', 'completed'),
		  (2, '2026-12-02 10:00:00', 'completed');
		INSERT INTO directories (id, full_path, first_seen, last_seen) VALUES
		  (1, '/data/photos',          '2026-12-01 10:00:00', '2026-12-02 10:00:00'),
		  (2, '/data/photos/2026',     '2026-12-01 10:00:00', '2026-12-02 10:00:00'),
		  (3, '/data/photos_old',      '2026-12-01 10:00:00', '2026-12-02 10:00:00'),
		  (4, '/mnt/data/photos',      '2026-12-01 10:00:00', '2026-12-02 10:00:00');
		INSERT INTO files (id, dir_id, filename, deleted) VALUES
		  (1, 1, 'a.jpg', 0),
		  (2, 2, 'b.jpg', 0),
		  (3, 2, 'later.jpg', 0),
		  (4, 3, 'sibling.jpg', 0),
		  (5, 4, 'other_mount.jpg', 0);
		INSERT INTO file_versions (id, file_id, backup_id, mtime, size, hash_plain) VALUES
		  (1, 1, 1, 100, 10, 'h1'),
		  (2, 2, 1, 100, 10, 'h2'),
		  (3, 3, 2, 200, 10, 'h3'),
		  (4, 4, 1, 100, 10, 'h4'),
		  (5, 5, 1, 100, 10, 'h5');
	`)
	if err != nil {
		t.Fatalf("seed db: %v", err)
	}

	// Latest restore of /data/photos must NOT include /data/photos_old or /mnt/data/photos.
	gotLatest, err := FindRestorablePaths(database, ctx, "/data/photos", 0)
	if err != nil {
		t.Fatalf("FindRestorablePaths latest: %v", err)
	}
	wantLatest := []string{"/data/photos/a.jpg", "/data/photos/2026/b.jpg", "/data/photos/2026/later.jpg"}
	if len(gotLatest) != len(wantLatest) {
		t.Fatalf("latest paths = %v, want %v", gotLatest, wantLatest)
	}
	for i := range wantLatest {
		if gotLatest[i] != wantLatest[i] {
			t.Fatalf("latest[%d] = %q, want %q", i, gotLatest[i], wantLatest[i])
		}
	}

	// Point-in-time restore (-b 1) must also exclude later.jpg (created only in backup #2).
	gotB1, err := FindRestorablePaths(database, ctx, "/data/photos", 1)
	if err != nil {
		t.Fatalf("FindRestorablePaths b1: %v", err)
	}
	wantB1 := []string{"/data/photos/a.jpg", "/data/photos/2026/b.jpg"}
	if len(gotB1) != len(wantB1) || gotB1[0] != wantB1[0] || gotB1[1] != wantB1[1] {
		t.Fatalf("backup #1 paths = %v, want %v", gotB1, wantB1)
	}

	// CheckRestorableFile respects exact dir path and targetBackupID.
	if cnt, _ := CheckRestorableFile(database, ctx, "/data/photos/2026", "later.jpg", 1); cnt != 0 {
		t.Fatalf("expected later.jpg not restorable at backup #1, got count=%d", cnt)
	}
	if cnt, _ := CheckRestorableFile(database, ctx, "/data/photos/2026", "later.jpg", 2); cnt != 1 {
		t.Fatalf("expected later.jpg restorable at backup #2, got count=%d", cnt)
	}
	if cnt, _ := CheckRestorableFile(database, ctx, "/data/photos", "other_mount.jpg", 0); cnt != 0 {
		t.Fatalf("expected exact dir check not to match /mnt/data/photos, got count=%d", cnt)
	}
}
