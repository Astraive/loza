package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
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

func TestBlobCipherRoundTripCompatibilityAndConcurrency(t *testing.T) {
	if _, err := newBlobCipher(""); err == nil {
		t.Fatal("expected error for empty key")
	}
	bc, err := newBlobCipher(testBlobEncryptionKey)
	if err != nil {
		t.Fatalf("newBlobCipher: %v", err)
	}
	plain := []byte(`{"event_id":"evt-blob-1","service":"api","payload":"hello"}`)

	sealed1, err := bc.encrypt(plain)
	if err != nil {
		t.Fatalf("bc.encrypt: %v", err)
	}
	sealed2, err := bc.encrypt(plain)
	if err != nil {
		t.Fatalf("bc.encrypt #2: %v", err)
	}
	if bytes.Equal(sealed1, sealed2) {
		t.Fatal("expected fresh random nonces for each blobCipher.encrypt call")
	}
	if !bytes.HasPrefix(sealed1, []byte(encryptedBlobPrefix)) {
		t.Fatalf("expected %q prefix, got %q", encryptedBlobPrefix, sealed1)
	}

	// Cross-compatibility with package-level helpers.
	decHelper, err := decryptBlob(sealed1, testBlobEncryptionKey)
	if err != nil || !bytes.Equal(decHelper, plain) {
		t.Fatalf("decryptBlob of blobCipher output failed: got %q err=%v", decHelper, err)
	}
	legacyBlob, err := encryptBlob(plain, testBlobEncryptionKey)
	if err != nil {
		t.Fatalf("encryptBlob: %v", err)
	}
	decCipher, err := bc.decrypt(legacyBlob)
	if err != nil || !bytes.Equal(decCipher, plain) {
		t.Fatalf("blobCipher.decrypt of encryptBlob output failed: got %q err=%v", decCipher, err)
	}

	// encryptLine frames with trailing newline and decrypts cleanly.
	line, err := bc.encryptLine(plain)
	if err != nil {
		t.Fatalf("encryptLine: %v", err)
	}
	if len(line) == 0 || line[len(line)-1] != '\n' {
		t.Fatalf("expected trailing newline, got %q", line)
	}
	decLine, err := bc.decrypt(line)
	if err != nil || !bytes.Equal(decLine, plain) {
		t.Fatalf("blobCipher.decrypt(line) failed: got %q err=%v", decLine, err)
	}

	// Downgrade protection: unprefixed plaintext must fail.
	if _, err := bc.decrypt(plain); err == nil {
		t.Fatal("blobCipher.decrypt accepted unprefixed plaintext")
	}

	// Concurrency under -race.
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				enc, err := bc.encrypt(plain)
				if err != nil {
					t.Errorf("encrypt: %v", err)
					return
				}
				dec, err := bc.decrypt(enc)
				if err != nil {
					t.Errorf("decrypt: %v", err)
					return
				}
				if !bytes.Equal(dec, plain) {
					t.Errorf("mismatch: got %q, want %q", dec, plain)
					return
				}
			}
		}()
	}
	wg.Wait()
}

func TestBlobCipherAllocationsRegression(t *testing.T) {
	bc, err := newBlobCipher(testBlobEncryptionKey)
	if err != nil {
		t.Fatalf("newBlobCipher: %v", err)
	}
	plain := []byte(strings.Repeat("x", 512))
	sealed, err := bc.encrypt(plain)
	if err != nil {
		t.Fatalf("encrypt: %v", err)
	}
	encAllocs := testing.AllocsPerRun(100, func() {
		if _, err := bc.encrypt(plain); err != nil {
			t.Fatalf("encrypt: %v", err)
		}
	})
	if encAllocs > 4 {
		t.Fatalf("blobCipher.encrypt allocs/op = %.1f, want <= 4", encAllocs)
	}
	decAllocs := testing.AllocsPerRun(100, func() {
		if _, err := bc.decrypt(sealed); err != nil {
			t.Fatalf("decrypt: %v", err)
		}
	})
	if decAllocs > 3 {
		t.Fatalf("blobCipher.decrypt allocs/op = %.1f, want <= 3", decAllocs)
	}
}

var benchSpoolPayload = []byte(`{"event_id":"evt-01J9Z8Y7X6W5V4U3T2S1","timestamp":"2026-01-02T12:34:56.789Z","collector":"prod-us-east","environment":"production","service":"checkout-api","kind":"http.request","level":"info","trace_id":"4bf92f3577b34da6a3ce929d0e0e4736","span_id":"00f067aa0ba902b7","user_id":"usr_1234567890","attributes":{"http.method":"POST","http.route":"/v1/orders","http.status_code":201,"duration_ms":42.5,"region":"us-east-1","customer_tier":"enterprise","items_count":3,"currency":"USD","total_cents":19900,"request_id":"req-9876543210"}}`)

func BenchmarkEncryptBlobPerCall(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := encryptBlob(benchSpoolPayload, testBlobEncryptionKey); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkBlobCipherEncrypt(b *testing.B) {
	bc, err := newBlobCipher(testBlobEncryptionKey)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := bc.encrypt(benchSpoolPayload); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkDecryptBlobPerCall(b *testing.B) {
	sealed, err := encryptBlob(benchSpoolPayload, testBlobEncryptionKey)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := decryptBlob(sealed, testBlobEncryptionKey); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkBlobCipherDecrypt(b *testing.B) {
	bc, err := newBlobCipher(testBlobEncryptionKey)
	if err != nil {
		b.Fatal(err)
	}
	sealed, err := bc.encrypt(benchSpoolPayload)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := bc.decrypt(sealed); err != nil {
			b.Fatal(err)
		}
	}
}
