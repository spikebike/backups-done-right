package server

import (
	"context"
	"path/filepath"
	"testing"
)

func TestClientAuthorizationFailClosedAllowedClientsAndZeroQuota(t *testing.T) {
	ctx := context.Background()
	db, err := InitDB(filepath.Join(t.TempDir(), "auth.db"))
	if err != nil {
		t.Fatalf("InitDB: %v", err)
	}
	defer db.Close()

	const (
		adminKey   = "3076301006072a8648ce3d020106052b8104002203620004adminkey0000000000000001"
		allowedKey = "3076301006072a8648ce3d020106052b8104002203620004allowedkey00000000000001"
		randoKey   = "3076301006072a8648ce3d020106052b8104002203620004randokey0000000000000001"
		cappedKey  = "3076301006072a8648ce3d020106052b8104002203620004cappedkey000000000000001"
	)

	// 1. Fail-closed when AdminPublicKey is empty: nobody can run admin RPCs!
	noAdminEngine := &Engine{DB: db, AdminPublicKey: ""}
	if err := noAdminEngine.AddClient(ctx, randoKey, randoKey, "trusted", 0); err == nil {
		t.Fatalf("expected AddClient to fail-closed when AdminPublicKey is empty")
	}
	if err := noAdminEngine.UpdateClient(ctx, randoKey, 1, "trusted", 0); err == nil {
		t.Fatalf("expected UpdateClient to fail-closed when AdminPublicKey is empty")
	}

	// 2. With AdminPublicKey configured: non-admin still rejected; admin succeeds.
	e := &Engine{DB: db, AdminPublicKey: adminKey}
	if err := e.AddClient(ctx, randoKey, randoKey, "trusted", 0); err == nil {
		t.Fatalf("expected non-admin AddClient to be rejected")
	}
	if err := e.AddClient(ctx, adminKey, cappedKey, "trusted", 1024); err != nil {
		t.Fatalf("expected admin AddClient to succeed: %v", err)
	}

	// 3. SyncAllowedClients trusts listed keys with unlimited quota (0).
	if err := e.SyncAllowedClients(ctx, []string{allowedKey}); err != nil {
		t.Fatalf("SyncAllowedClients: %v", err)
	}
	if err := e.AuthorizeAndCheckQuota(ctx, allowedKey, 500*1024*1024); err != nil {
		t.Fatalf("expected allowed client with quota=0 (unlimited) to pass AuthorizeAndCheckQuota: %v", err)
	}
	// Admin client also auto-registers as trusted with quota=0 (unlimited).
	if err := e.AuthorizeAndCheckQuota(ctx, adminKey, 500*1024*1024); err != nil {
		t.Fatalf("expected admin client to pass AuthorizeAndCheckQuota: %v", err)
	}

	// 4. Unlisted client auto-registers as 'pending' and is blocked from both uploads and reads.
	if err := e.AuthorizeAndCheckQuota(ctx, randoKey, 1); err == nil {
		t.Fatalf("expected unlisted pending client to be blocked from uploads")
	}
	if err := e.authorizeClientRead(ctx, randoKey); err == nil {
		t.Fatalf("expected unlisted pending client to be blocked from reads")
	}

	// 5. Explicitly capped client (1024 bytes): allowed <= 1024, rejected > 1024, but still allowed to read/restore.
	if err := e.AuthorizeAndCheckQuota(ctx, cappedKey, 512); err != nil {
		t.Fatalf("expected capped client under quota to pass: %v", err)
	}
	if err := e.AuthorizeAndCheckQuota(ctx, cappedKey, 2048); err == nil {
		t.Fatalf("expected capped client over quota to be rejected")
	}
	if err := e.authorizeClientRead(ctx, cappedKey); err != nil {
		t.Fatalf("expected capped trusted client to still be allowed to restore: %v", err)
	}
}
