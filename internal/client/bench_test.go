package client

import (
	"bytes"
	"strings"
	"testing"
	"time"
)

func TestRunCryptoBench(t *testing.T) {
	var buf bytes.Buffer
	results, err := RunCryptoBench(CryptoBenchOptions{
		ThreadCounts: []int{1, 2},
		Duration:     50 * time.Millisecond,
		BlockSizeKB:  64,
		PoolMB:       1,
		Compress:     true,
		DataPattern:  "compressible",
		Breakdown:    true,
		Out:          &buf,
	})
	if err != nil {
		t.Fatalf("RunCryptoBench failed: %v", err)
	}
	if len(results) != 2 {
		t.Fatalf("expected 2 results, got %d", len(results))
	}
	for _, r := range results {
		if r.Blocks == 0 || r.RawBytes == 0 || r.OutBytes == 0 {
			t.Fatalf("expected non-zero blocks/bytes for %d thread(s), got %+v", r.Threads, r)
		}
	}
	out := buf.String()
	if !strings.Contains(out, "Per-Stage Breakdown") || !strings.Contains(out, "4. XChaCha20-Poly1305 Seal only") || !strings.Contains(out, "5. Encrypted BLAKE3") {
		t.Fatalf("expected breakdown table in output, got:\n%s", out)
	}
}

func TestParseThreadCounts(t *testing.T) {
	got, err := ParseThreadCounts("1, 4, 8")
	if err != nil || len(got) != 3 || got[0] != 1 || got[1] != 4 || got[2] != 8 {
		t.Fatalf("unexpected ParseThreadCounts result: %v, err=%v", got, err)
	}
	if _, err := ParseThreadCounts("0"); err == nil {
		t.Fatal("expected error for 0 threads")
	}
	if _, err := ParseThreadCounts("abc"); err == nil {
		t.Fatal("expected error for non-integer")
	}
}
