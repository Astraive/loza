package main

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

const testBlobEncryptionKey = "regression-test-encryption-key"

func TestDecryptBlobRejectsUnprefixedDataWhenEncryptionEnabled(t *testing.T) {
	// An attacker who can modify stored blobs can downgrade an encrypted value
	// to arbitrary plaintext by stripping the (unauthenticated) "enc:" prefix.
	// With a key configured, decryptBlob must reject unprefixed data instead of
	// silently returning it as legitimate plaintext.
	plaintext := []byte(`{"event_id":"attacker-controlled","event":"downgraded"}`)
	got, err := decryptBlob(plaintext, testBlobEncryptionKey)
	if err == nil {
		t.Fatalf("decryptBlob accepted unprefixed plaintext with encryption enabled: got %q", got)
	}
	if got != nil {
		t.Fatalf("decryptBlob returned data on rejection: got %q", got)
	}
}

func TestDecryptBlobRoundTripWithEncryptionEnabled(t *testing.T) {
	plaintext := []byte(`{"event_id":"1","event":"ok"}`)
	sealed, err := encryptBlob(plaintext, testBlobEncryptionKey)
	if err != nil {
		t.Fatalf("encryptBlob: %v", err)
	}
	if !bytes.HasPrefix(sealed, []byte(encryptedBlobPrefix)) {
		t.Fatalf("expected %q prefix, got %q", encryptedBlobPrefix, sealed)
	}
	got, err := decryptBlob(sealed, testBlobEncryptionKey)
	if err != nil {
		t.Fatalf("decryptBlob: %v", err)
	}
	if !bytes.Equal(got, plaintext) {
		t.Fatalf("round trip mismatch: got %q, want %q", got, plaintext)
	}
}

func TestDecryptBlobPassesThroughPlaintextWhenEncryptionDisabled(t *testing.T) {
	plaintext := []byte(`{"event_id":"1","event":"plaintext"}`)
	got, err := decryptBlob(plaintext, "")
	if err != nil {
		t.Fatalf("decryptBlob with empty key: %v", err)
	}
	if !bytes.Equal(got, plaintext) {
		t.Fatalf("unexpected plaintext passthrough: got %q, want %q", got, plaintext)
	}
}

func TestLoadPersistedSchemaRegistryRejectsPlaintextWhenEncrypted(t *testing.T) {
	// A registry written without encryption must not be accepted when an
	// encryption key is configured (downgrade protection at the caller).
	path := filepath.Join(t.TempDir(), "registry.json")
	plaintext := []byte(`[{"SchemaVersion":"v1"}]`)
	if err := os.WriteFile(path, plaintext, 0o600); err != nil {
		t.Fatalf("write registry: %v", err)
	}
	if _, err := loadPersistedSchemaRegistry(path, testBlobEncryptionKey); err == nil {
		t.Fatal("loadPersistedSchemaRegistry accepted plaintext registry while encryption key configured")
	}
}

func TestStoredSpoolLineBytesMatchesEncryptBlob(t *testing.T) {
	sizes := []int{0, 1, 2, 3, 196574, 196575, 262144}
	for _, size := range sizes {
		plain := bytes.Repeat([]byte("a"), size)
		enc, err := encryptBlob(plain, testBlobEncryptionKey)
		if err != nil {
			t.Fatalf("encryptBlob(size=%d): %v", size, err)
		}
		wantEncrypted := int64(len(append(enc, '\n')))
		if got := storedSpoolLineBytes(int64(size), true); got != wantEncrypted {
			t.Fatalf("storedSpoolLineBytes(%d, true) = %d, want %d", size, got, wantEncrypted)
		}
		wantPlain := int64(size + 1)
		if got := storedSpoolLineBytes(int64(size), false); got != wantPlain {
			t.Fatalf("storedSpoolLineBytes(%d, false) = %d, want %d", size, got, wantPlain)
		}
	}
	if got := storedSpoolLineBytes(-5, false); got != 1 {
		t.Fatalf("storedSpoolLineBytes(-5, false) = %d, want 1", got)
	}
}
