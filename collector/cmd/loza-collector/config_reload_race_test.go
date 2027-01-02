package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

// writeRaceReloadConfig rewrites the on-disk config used by reloadCollectorState,
// changing only the mutable schema-version policy. Transport/storage topology
// is intentionally left at defaults so a reload can pick up the new value.
func writeRaceReloadConfig(t *testing.T, path, version string) {
	t.Helper()
	contents := "version: \"1\"\n" +
		"collector:\n" +
		"  addr: \"127.0.0.1:0\"\n" +
		"schema_governance:\n" +
		"  mode: strict\n" +
		"  schema_version: \"" + version + "\"\n" +
		"  event_version: \"" + version + "\"\n"
	if err := os.WriteFile(path, []byte(contents), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
}

func versionFromHandler(t *testing.T, state *collectorState) string {
	t.Helper()
	rec := httptest.NewRecorder()
	state.handleVersion(rec, httptest.NewRequest(http.MethodGet, "/version", nil))
	var body struct {
		SchemaVersion string `json:"schema_version"`
		EventVersion  string `json:"event_version"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode version response %q: %v", rec.Body.String(), err)
	}
	if body.SchemaVersion != body.EventVersion {
		t.Fatalf("torn config observed: schema_version=%q event_version=%q", body.SchemaVersion, body.EventVersion)
	}
	return body.SchemaVersion
}

// TestReloadConfigConcurrentWithRequestHandlers reproduces the reported race:
// a SIGHUP reload swaps state.cfg while request handlers read it. The reader
// here is the real handleVersion handler, so on the unfixed code this test
// fails under -race with a write/read on collectorState.cfg. With the fix,
// both sides go through the mutex-guarded accessor.
func TestReloadConfigConcurrentWithRequestHandlers(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "loza.yaml")
	writeRaceReloadConfig(t, cfgPath, "v1")

	cfg, err := loadCollectorConfigFromArgs([]string{"-c", cfgPath})
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	state := &collectorState{cfg: cfg}

	const readers = 8
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < readers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				rec := httptest.NewRecorder()
				state.handleVersion(rec, httptest.NewRequest(http.MethodGet, "/version", nil))
			}
		}()
	}

	const reloads = 100
	for i := 0; i < reloads; i++ {
		version := "v1"
		if i%2 == 1 {
			version = "v2"
		}
		writeRaceReloadConfig(t, cfgPath, version)
		if err := reloadCollectorState(state); err != nil {
			close(stop)
			wg.Wait()
			t.Fatalf("reload %d: %v", i, err)
		}
	}

	// Publish a known final value, then stop the readers. Readers must observe
	// a complete, consistent config after the swap.
	writeRaceReloadConfig(t, cfgPath, "v3")
	if err := reloadCollectorState(state); err != nil {
		close(stop)
		wg.Wait()
		t.Fatalf("final reload: %v", err)
	}
	close(stop)
	wg.Wait()

	if got := versionFromHandler(t, state); got != "v3" {
		t.Fatalf("version after final reload = %q, want v3", got)
	}
	if got := state.config().schemaSchemaVersion; got != "v3" {
		t.Fatalf("config snapshot version = %q, want v3", got)
	}
}

// TestConfigSnapshotIsolation verifies that a reader holding a snapshot is
// unaffected by a later config swap, i.e. readers see an immutable value.
func TestConfigSnapshotIsolation(t *testing.T) {
	state := &collectorState{}
	state.setConfig(collectorConfig{schemaSchemaVersion: "v1", schemaEventVersion: "e1"})

	before := state.config()
	state.setConfig(collectorConfig{schemaSchemaVersion: "v2", schemaEventVersion: "e2"})

	if before.schemaSchemaVersion != "v1" || before.schemaEventVersion != "e1" {
		t.Fatalf("snapshot changed after swap: %+v", before)
	}
	after := state.config()
	if after.schemaSchemaVersion != "v2" || after.schemaEventVersion != "e2" {
		t.Fatalf("new snapshot not published: %+v", after)
	}
	if !strings.EqualFold(after.schemaSchemaVersion, "V2") {
		t.Fatalf("unexpected schema version %q", after.schemaSchemaVersion)
	}
}

func TestConfigCipherRotationConcurrentAndAtomic(t *testing.T) {
	state := &collectorState{}
	const key1 = "rotation-key-one-32-bytes-long!!"
	const key2 = "rotation-key-two-32-bytes-long!!"

	state.setConfig(collectorConfig{storageEncryptionKey: key1})
	snap1 := state.config()
	if snap1.blobCipher == nil || snap1.rawDecryptor == nil {
		t.Fatalf("expected pre-built ciphers on config snapshot")
	}

	plain := []byte(`{"event_id":"evt-rot-1","service":"api"}`)
	spoolLine1, err := snap1.encryptSpoolLine(plain)
	if err != nil {
		t.Fatalf("encryptSpoolLine(key1): %v", err)
	}
	if len(spoolLine1) == 0 || spoolLine1[len(spoolLine1)-1] != '\n' {
		t.Fatalf("expected newline-framed spool line, got %q", spoolLine1)
	}
	dec1, err := snap1.decryptBlob(spoolLine1)
	if err != nil {
		t.Fatalf("decryptBlob(key1): %v", err)
	}
	if string(dec1) != string(plain) {
		t.Fatalf("round-trip mismatch: got %q, want %q", dec1, plain)
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				cfg := state.config()
				if !encryptionEnabled(cfg.storageEncryptionKey) {
					if cfg.blobCipher != nil || cfg.rawDecryptor != nil {
						t.Errorf("expected nil ciphers when key is empty")
						return
					}
					continue
				}
				if cfg.blobCipher == nil || cfg.rawDecryptor == nil {
					t.Errorf("expected non-nil ciphers when key %q is configured", cfg.storageEncryptionKey)
					return
				}
				enc, err := cfg.encryptSpoolLine(plain)
				if err != nil {
					t.Errorf("encryptSpoolLine: %v", err)
					return
				}
				dec, err := cfg.decryptBlob(enc)
				if err != nil {
					t.Errorf("decryptBlob with same snapshot failed: %v", err)
					return
				}
				if string(dec) != string(plain) {
					t.Errorf("mismatch: got %q, want %q", dec, plain)
					return
				}
			}
		}()
	}

	for i := 0; i < 100; i++ {
		switch i % 3 {
		case 0:
			state.setConfig(collectorConfig{storageEncryptionKey: key1})
		case 1:
			state.setConfig(collectorConfig{storageEncryptionKey: key2})
		case 2:
			state.setConfig(collectorConfig{storageEncryptionKey: ""})
		}
	}
	state.setConfig(collectorConfig{storageEncryptionKey: key2})
	close(stop)
	wg.Wait()

	finalCfg := state.config()
	if finalCfg.blobCipher == nil || finalCfg.rawDecryptor == nil {
		t.Fatal("expected pre-built ciphers after final key2 rotation")
	}
	if _, err := finalCfg.decryptBlob(spoolLine1); err == nil {
		t.Fatal("expected key2 snapshot to reject blob encrypted with key1")
	}
}
