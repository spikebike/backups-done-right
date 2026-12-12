package crypto

import (
	"bytes"
	"testing"
)

func TestHierarchicalHostDerivation(t *testing.T) {
	groupA, err := GenerateMnemonic()
	if err != nil {
		t.Fatalf("gen groupA: %v", err)
	}
	groupB, err := GenerateMnemonic()
	if err != nil {
		t.Fatalf("gen groupB: %v", err)
	}

	web1, err := DeriveHostCredentials(groupA, "Web-01")
	if err != nil {
		t.Fatalf("DeriveHostCredentials web-01: %v", err)
	}
	web1Again, err := DeriveHostCredentials(groupA, "  web-01 ")
	if err != nil {
		t.Fatalf("DeriveHostCredentials web-01 again: %v", err)
	}
	db1, err := DeriveHostCredentials(groupA, "db-01")
	if err != nil {
		t.Fatalf("DeriveHostCredentials db-01: %v", err)
	}
	privateHost, err := DeriveHostCredentials(groupB, "web-01")
	if err != nil {
		t.Fatalf("DeriveHostCredentials groupB web-01: %v", err)
	}

	// Deterministic & normalized host ID.
	if web1.HostID != "web-01" || web1.HostKeyHex != web1Again.HostKeyHex || web1.Identity.PubKeyHex != web1Again.Identity.PubKeyHex {
		t.Fatalf("expected deterministic normalized derivation for web-01")
	}

	// DeriveIdentityFromHostKey must match DeriveHostCredentials exactly.
	fromHostKey, err := DeriveIdentityFromHostKey(web1.HostKeyHex)
	if err != nil {
		t.Fatalf("DeriveIdentityFromHostKey: %v", err)
	}
	if fromHostKey.PubKeyHex != web1.Identity.PubKeyHex ||
		fromHostKey.PQKeyFingerprint != web1.Identity.PQKeyFingerprint ||
		!bytes.Equal(fromHostKey.MasterKey, web1.Identity.MasterKey) {
		t.Fatalf("DeriveIdentityFromHostKey did not reproduce exact host identity")
	}

	// Distinct hosts under the same group must have distinct identities and MasterKeys,
	// so web-01 cannot impersonate db-01 or decrypt db-01's backup.db.
	if web1.Identity.PubKeyHex == db1.Identity.PubKeyHex {
		t.Fatal("web-01 and db-01 must have distinct P-384 public keys")
	}
	if web1.Identity.PQKeyFingerprint == db1.Identity.PQKeyFingerprint {
		t.Fatal("web-01 and db-01 must have distinct ML-DSA-87 fingerprints")
	}
	if bytes.Equal(web1.Identity.MasterKey, db1.Identity.MasterKey) {
		t.Fatal("web-01 and db-01 must have distinct private backup.db MasterKeys")
	}

	// Same group shares DataKey for cross-host dedup; different group has distinct DataKey.
	if !bytes.Equal(web1.DataKey, db1.DataKey) || web1.DedupKeyHex != db1.DedupKeyHex {
		t.Fatal("hosts in the same group must share the group DataKey for dedup")
	}
	if bytes.Equal(web1.DataKey, privateHost.DataKey) {
		t.Fatal("different group mnemonics must not share a DataKey")
	}
}
