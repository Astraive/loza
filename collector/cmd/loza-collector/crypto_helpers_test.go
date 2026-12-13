package main

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"sync"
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

func TestBlobCipherRoundTripAndConcurrentUse(t *testing.T) {
	c, err := newBlobCipher(testBlobEncryptionKey)
	if err != nil {
		t.Fatalf("newBlobCipher: %v", err)
	}

	const goroutines = 8
	const iterations = 50
	var wg sync.WaitGroup
	errCh := make(chan error, goroutines)
	for g := range goroutines {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range iterations {
				plain := []byte(fmt.Sprintf(`{"g":%d,"i":%d}`, id, i))
				sealed, err := c.encrypt(plain)
				if err != nil {
					errCh <- fmt.Errorf("encrypt: %w", err)
					return
				}
				if !bytes.HasPrefix(sealed, []byte(encryptedBlobPrefix)) {
					errCh <- fmt.Errorf("missing prefix %q", encryptedBlobPrefix)
					return
				}
				got, err := c.decrypt(sealed)
				if err != nil {
					errCh <- fmt.Errorf("decrypt: %w", err)
					return
				}
				if !bytes.Equal(got, plain) {
					errCh <- fmt.Errorf("round trip mismatch: got %q, want %q", got, plain)
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func TestCollectorStateSpoolBlobCipherRefreshesOnConfigReload(t *testing.T) {
	state := &collectorState{}

	// Disabled when key is empty.
	c0, err := state.spoolBlobCipher()
	if err != nil {
		t.Fatalf("spoolBlobCipher (empty): %v", err)
	}
	if c0 != nil {
		t.Fatalf("expected nil cipher when encryption disabled, got %#v", c0)
	}

	// Enable with key-1: cached across repeated lookups.
	state.setConfig(collectorConfig{storageEncryptionKey: "key-1"})
	c1a, err := state.spoolBlobCipher()
	if err != nil {
		t.Fatalf("spoolBlobCipher (key-1): %v", err)
	}
	c1b, err := state.spoolBlobCipher()
	if err != nil {
		t.Fatalf("spoolBlobCipher (key-1 second): %v", err)
	}
	if c1a == nil || c1a != c1b {
		t.Fatalf("expected cached blobCipher pointer to be reused across calls")
	}

	// Reload with key-2: must swap to a fresh cipher handle.
	state.setConfig(collectorConfig{storageEncryptionKey: "key-2"})
	c2, err := state.spoolBlobCipher()
	if err != nil {
		t.Fatalf("spoolBlobCipher (key-2): %v", err)
	}
	if c2 == nil || c2 == c1a {
		t.Fatalf("expected new blobCipher pointer after key reload")
	}

	plain := []byte(`{"event_id":"reload-check"}`)
	sealed, err := c2.encrypt(plain)
	if err != nil {
		t.Fatalf("c2.encrypt: %v", err)
	}
	if _, err := c1a.decrypt(sealed); err == nil {
		t.Fatal("old cipher should not decrypt ciphertext sealed by reloaded key")
	}
	got, err := c2.decrypt(sealed)
	if err != nil || !bytes.Equal(got, plain) {
		t.Fatalf("c2.decrypt mismatch: got %q, err %v", got, err)
	}

	// Reload with empty key: clears cached cipher.
	state.setConfig(collectorConfig{storageEncryptionKey: ""})
	c3, err := state.spoolBlobCipher()
	if err != nil {
		t.Fatalf("spoolBlobCipher (cleared): %v", err)
	}
	if c3 != nil {
		t.Fatalf("expected nil cipher after disabling encryption, got %#v", c3)
	}
}
