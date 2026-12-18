package processing

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// partialWriteFile simulates an O_APPEND file where the first Write persists
// only a prefix of the buffer and reports an error, while later Writes persist
// everything they are given. This models a short write caused by transient
// pressure (for example, a full disk) on a DLQ/quarantine file.
type partialWriteFile struct {
	mu        sync.Mutex
	writeLens []int
	data      []byte
}

func (f *partialWriteFile) Write(p []byte) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.writeLens = append(f.writeLens, len(p))
	if len(f.writeLens) == 1 {
		n := len(p) / 2
		f.data = append(f.data, p[:n]...)
		return n, errors.New("simulated short write")
	}
	f.data = append(f.data, p...)
	return len(p), nil
}

func (f *partialWriteFile) Close() error { return nil }

func TestWriteDLQPartialWriteDoesNotDuplicate(t *testing.T) {
	f := &partialWriteFile{}
	var successCount, failCount int64
	p := &Processor{
		cfg: Config{
			DLQEnabled:     true,
			OnDLQWrite:     func(n int64) { successCount += n },
			OnDLQWriteFail: func(n int64) { failCount += n },
		},
		dlqFile: f,
	}

	raw := []byte(`{"event":"partial-write"}`)
	if err := p.writeDLQ(raw, errors.New("delivery failed")); err != nil {
		t.Fatalf("writeDLQ failed: %v", err)
	}

	if len(f.writeLens) < 2 {
		t.Fatalf("expected a retry after the short write, got %d write calls", len(f.writeLens))
	}
	// The retry must write only the suffix that was not persisted by the
	// partial first write, never the whole buffer again.
	if want := f.writeLens[0] - f.writeLens[0]/2; f.writeLens[1] != want {
		t.Fatalf("retry wrote %d bytes, want only the %d-byte unwritten suffix", f.writeLens[1], want)
	}
	assertSingleValidRecord(t, f.data, raw)
	if successCount != 1 || failCount != 0 {
		t.Fatalf("unexpected DLQ callbacks: success=%d fail=%d", successCount, failCount)
	}
}

func TestWriteQuarantinePartialWriteDoesNotDuplicate(t *testing.T) {
	f := &partialWriteFile{}
	p := &Processor{quarantineFile: f}

	raw := []byte(`{"event":"quarantine"}`)
	if err := p.writeQuarantine(raw, errors.New("schema_validation_failed")); err != nil {
		t.Fatalf("writeQuarantine failed: %v", err)
	}

	if len(f.writeLens) < 2 {
		t.Fatalf("expected a retry after the short write, got %d write calls", len(f.writeLens))
	}
	if want := f.writeLens[0] - f.writeLens[0]/2; f.writeLens[1] != want {
		t.Fatalf("retry wrote %d bytes, want only the %d-byte unwritten suffix", f.writeLens[1], want)
	}
	assertSingleValidRecord(t, f.data, raw)
}

func TestRewriteDLQReportsFailedReopen(t *testing.T) {
	dlqPath := filepath.Join(t.TempDir(), "missing", "dlq.ndjson")
	f := &partialWriteFile{}
	var failCount int64
	p := &Processor{
		cfg: Config{
			DLQEnabled: true,
			DLQPath:    dlqPath,
			OnDLQWriteFail: func(n int64) {
				failCount += n
			},
		},
		dlqFile: f,
	}

	if err := p.RewriteDLQ(func() (bool, error) { return true, nil }); err == nil {
		t.Fatal("expected the post-rewrite open to fail")
	}
	if err := p.writeDLQ([]byte(`{"event":"after-reopen-failure"}`), errors.New("delivery failed")); err == nil {
		t.Fatal("expected writeDLQ to fail after reopen failure")
	}
	if failCount != 1 {
		t.Fatalf("DLQ write failure callbacks = %d, want 1", failCount)
	}
	if len(f.writeLens) != 0 {
		t.Fatalf("write reached the detached old descriptor after reopen failure: %v", f.writeLens)
	}
}

func TestWriteDLQConcurrentPartialWriteKeepsRecordsContiguous(t *testing.T) {
	f := &partialWriteFile{}
	callbacks := make(chan bool, 4)
	p := &Processor{
		cfg: Config{
			DLQEnabled:     true,
			OnDLQWrite:     func(int64) { callbacks <- true },
			OnDLQWriteFail: func(int64) { callbacks <- false },
		},
		dlqFile: f,
	}
	var interleaved bool
	var secondDone <-chan struct{}
	wait := func(time.Duration) {
		if p.dlqMu.TryLock() {
			p.dlqMu.Unlock()
			interleaved = true
			_ = p.writeDLQWithWait([]byte(`{"event":"second"}`), errors.New("failed"), time.Sleep)
			return
		}
		done := make(chan struct{})
		secondDone = done
		go func() {
			_ = p.writeDLQ([]byte(`{"event":"second"}`), errors.New("failed"))
			close(done)
		}()
	}
	if err := p.writeDLQWithWait([]byte(`{"event":"first"}`), errors.New("failed"), wait); err != nil {
		t.Fatalf("writeDLQWithWait failed: %v", err)
	}
	if secondDone != nil {
		<-secondDone
	}
	if interleaved {
		t.Fatal("second DLQ record reached the file between the first record's partial write and retry")
	}

	f.mu.Lock()
	data := append([]byte(nil), f.data...)
	f.mu.Unlock()
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected two JSONL records, got %d: %q", len(lines), string(data))
	}
	for i, want := range []string{`{"event":"first"}`, `{"event":"second"}`} {
		var entry map[string]any
		if err := json.Unmarshal([]byte(lines[i]), &entry); err != nil {
			t.Fatalf("record %d is corrupt: %v; content: %q", i, err, string(data))
		}
		if got := entry["raw"]; got != want {
			t.Fatalf("record %d raw event = %v, want %q", i, got, want)
		}
	}
	for i := 0; i < 2; i++ {
		select {
		case success := <-callbacks:
			if !success {
				t.Fatal("unexpected DLQ failure callback")
			}
		default:
			t.Fatal("expected two DLQ success callbacks")
		}
	}
	select {
	case success := <-callbacks:
		t.Fatalf("unexpected extra DLQ callback (success=%v)", success)
	default:
	}
}

func assertSingleValidRecord(t *testing.T, got []byte, raw []byte) {
	t.Helper()
	lines := strings.Split(strings.TrimSpace(string(got)), "\n")
	if len(lines) != 1 {
		t.Fatalf("expected exactly one JSONL record, got %d lines: %q", len(lines), string(got))
	}
	var entry map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &entry); err != nil {
		t.Fatalf("record is corrupt (partial prefix duplicated?): %v; content: %q", err, string(got))
	}
	if gotRaw, _ := entry["raw"].(string); gotRaw != string(raw) {
		t.Fatalf("raw event mismatch: got %q, want %q", gotRaw, string(raw))
	}
}

type syncingFile struct {
	mu      sync.Mutex
	data    []byte
	syncs   int
	syncErr error
}

func (f *syncingFile) Write(p []byte) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.data = append(f.data, p...)
	return len(p), nil
}

func (f *syncingFile) Sync() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.syncs++
	return f.syncErr
}

func (f *syncingFile) Close() error { return nil }

func TestWriteDLQReturnsErrDLQDisabledWhenDisabled(t *testing.T) {
	p := &Processor{
		cfg: Config{DLQEnabled: false},
	}
	if err := p.WriteDLQ([]byte(`{"event":"a"}`), errors.New("boom")); !errors.Is(err, ErrDLQDisabled) {
		t.Fatalf("WriteDLQ error = %v, want ErrDLQDisabled", err)
	}
}

func TestDurabilitySyncCallsSyncOnDLQAndQuarantine(t *testing.T) {
	dlqFile := &syncingFile{}
	qFile := &syncingFile{}
	p := &Processor{
		cfg: Config{
			DLQEnabled:     true,
			DurabilitySync: true,
		},
		dlqFile:        dlqFile,
		quarantineFile: qFile,
	}

	if err := p.WriteDLQ([]byte(`{"event":"dlq-sync"}`), errors.New("boom")); err != nil {
		t.Fatalf("WriteDLQ error = %v", err)
	}
	if dlqFile.syncs != 1 {
		t.Fatalf("DLQ syncs = %d, want 1", dlqFile.syncs)
	}

	if err := p.writeQuarantine([]byte(`{"event":"q-sync"}`), errors.New("bad schema")); err != nil {
		t.Fatalf("writeQuarantine error = %v", err)
	}
	if qFile.syncs != 1 {
		t.Fatalf("quarantine syncs = %d, want 1", qFile.syncs)
	}

	// Sync error must propagate so callers do not treat the write as durable.
	dlqFile.syncErr = errors.New("fsync failed")
	if err := p.WriteDLQ([]byte(`{"event":"dlq-sync-fail"}`), errors.New("boom")); err == nil {
		t.Fatal("expected DLQ sync error to propagate")
	}
	qFile.syncErr = errors.New("quarantine fsync failed")
	if err := p.writeQuarantine([]byte(`{"event":"q-sync-fail"}`), errors.New("bad schema")); err == nil {
		t.Fatal("expected quarantine sync error to propagate")
	}
}

func TestProcessSetsDurabilityResultFieldsAndSkipsDLQOnCanceledContext(t *testing.T) {
	dlqFile := &syncingFile{}
	p := &Processor{
		cfg: Config{
			DeliveryPolicy:      "require_primary",
			RetryEnabled:        true,
			RetryMaxAttempts:    2,
			RetryInitialBackoff: time.Millisecond,
			RetryMaxBackoff:     time.Millisecond,
			DLQEnabled:          true,
			DLQOnPrimaryFail:    true,
			DurabilitySync:      true,
		},
		primarySink: &alwaysFailSink{err: errors.New("primary failed")},
		dlqFile:     dlqFile,
	}

	// Normal failure writes and syncs DLQ and sets DLQWritten=true.
	res := p.Process(context.Background(), []byte(`{"event":"normal-fail"}`))
	if res.Err == nil || !res.DLQWritten || res.DLQErr != nil {
		t.Fatalf("unexpected result on durable DLQ write: %+v", res)
	}
	if dlqFile.syncs != 1 {
		t.Fatalf("DLQ syncs = %d, want 1", dlqFile.syncs)
	}

	// Canceled context must skip DLQ write so shutdown leaves the record in spool.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	resCanceled := p.Process(ctx, []byte(`{"event":"canceled-fail"}`))
	if resCanceled.Err == nil {
		t.Fatal("expected error on canceled context")
	}
	if resCanceled.DLQWritten {
		t.Fatalf("expected DLQWritten=false on canceled context, got %+v", resCanceled)
	}
	if dlqFile.syncs != 1 {
		t.Fatalf("DLQ syncs increased to %d on canceled context, want 1", dlqFile.syncs)
	}
}
