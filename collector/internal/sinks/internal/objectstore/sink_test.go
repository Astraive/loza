package objectstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/astraive/loza/collector/internal/sinks/internal/atrest"
	"github.com/astraive/loza/collector/internal/sinks/internal/bufferedsink"
)

type syncLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestNewValidation(t *testing.T) {
	noopPut := func(context.Context, string, []byte) error { return nil }

	tests := []struct {
		name    string
		cfg     Config
		wantErr string
	}{
		{
			name:    "missing bucket uses sink name prefix",
			cfg:     Config{Name: "gcs", PutObject: noopPut},
			wantErr: "gcs: Bucket is required",
		},
		{
			name:    "missing bucket uses default name when blank",
			cfg:     Config{PutObject: noopPut},
			wantErr: "objectstore: Bucket is required",
		},
		{
			name:    "missing putObject",
			cfg:     Config{Name: "s3", Bucket: "bucket"},
			wantErr: "s3: PutObject is required",
		},
		{
			name: "empty schema column",
			cfg: Config{
				Name:      "gcs",
				Bucket:    "bucket",
				Schema:    map[string]string{"   ": "event_id"},
				PutObject: noopPut,
			},
			wantErr: "gcs: schema column cannot be empty",
		},
		{
			name: "empty schema path",
			cfg: Config{
				Name:      "s3",
				Bucket:    "bucket",
				Schema:    map[string]string{"id": "  "},
				PutObject: noopPut,
			},
			wantErr: `s3: empty schema path for column "id"`,
		},
		{
			name: "invalid schema path",
			cfg: Config{
				Name:      "s3",
				Bucket:    "bucket",
				Schema:    map[string]string{"id": "event..id"},
				PutObject: noopPut,
			},
			wantErr: `s3: invalid schema path for column "id"`,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := New(tc.cfg)
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("New() error = %v, want substring %q", err, tc.wantErr)
			}
		})
	}
}

func TestDefaultObjectKeyAndName(t *testing.T) {
	s, err := New(Config{
		Bucket:        "bucket",
		Prefix:        "archive/raw",
		FlushInterval: time.Hour,
		PutObject:     func(context.Context, string, []byte) error { return nil },
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = s.Close(context.Background()) })

	if got := s.Name(); got != "objectstore" {
		t.Fatalf("Name() = %q, want %q", got, "objectstore")
	}

	key := s.ObjectKey()
	re := regexp.MustCompile(`^archive/raw/dataset=events/date=\d{4}-\d{2}-\d{2}/hour=\d{2}/part-\d+\.ndjson$`)
	if !re.MatchString(key) {
		t.Fatalf("unexpected default object key: %s", key)
	}
}

func TestFormatNDJSONRecordAndJoinRecords(t *testing.T) {
	if got := string(formatNDJSONRecord([]byte(`{"a":1}`))); got != "{\"a\":1}\n" {
		t.Fatalf("formatNDJSONRecord without newline = %q", got)
	}
	if got := string(formatNDJSONRecord([]byte("{\"a\":1}\n"))); got != "{\"a\":1}\n" {
		t.Fatalf("formatNDJSONRecord with newline = %q", got)
	}
	if got := string(formatNDJSONRecord(nil)); got != "\n" {
		t.Fatalf("formatNDJSONRecord(nil) = %q, want %q", got, "\n")
	}

	if got := joinRecords(nil); got != nil {
		t.Fatalf("joinRecords(nil) = %q, want nil", got)
	}
	if got := joinRecords([][]byte{nil, {}}); got != nil {
		t.Fatalf("joinRecords(empty) = %q, want nil", got)
	}
	joined := joinRecords([][]byte{[]byte("a\n"), []byte("b\n")})
	if string(joined) != "a\nb\n" {
		t.Fatalf("joinRecords = %q, want %q", joined, "a\nb\n")
	}
}

func TestSchemaProjectionOnWriteEventAndWriteBatch(t *testing.T) {
	var uploaded []string
	s, err := New(Config{
		Name:   "test",
		Bucket: "bucket",
		Schema: map[string]string{
			"id":     "event_id",
			"status": "status_code",
		},
		BatchSize:     10,
		FlushInterval: time.Hour,
		ObjectKeyFn:   func() string { return "events.ndjson" },
		PutObject: func(_ context.Context, _ string, payload []byte) error {
			uploaded = append(uploaded, string(payload))
			return nil
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = s.Close(context.Background()) })

	ctx := context.Background()
	if err := s.WriteEvent(ctx, []byte(`{"event_id":"e1","status_code":200,"ignored":"x"}`), nil); err != nil {
		t.Fatalf("WriteEvent: %v", err)
	}
	if err := s.WriteBatch(ctx, [][]byte{
		[]byte(`{"event_id":"e2","status_code":201,"ignored":"y"}`),
		[]byte(`{"event_id":"e3","status_code":202,"ignored":"z"}`),
	}); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}
	if s.BufferedCount() != 3 {
		t.Fatalf("BufferedCount() = %d, want 3", s.BufferedCount())
	}

	got := s.BufferedPayload()
	for _, want := range []string{`"id":"e1"`, `"status":200`, `"id":"e2"`, `"status":201`, `"id":"e3"`, `"status":202`} {
		if !strings.Contains(got, want) {
			t.Fatalf("BufferedPayload missing %s: %s", want, got)
		}
	}
	if strings.Contains(got, "ignored") {
		t.Fatalf("BufferedPayload leaked ignored field: %s", got)
	}

	if err := s.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if len(uploaded) != 1 || uploaded[0] != got {
		t.Fatalf("uploaded = %q, want single payload %q", uploaded, got)
	}
}

func TestWriteBatchEmptyAndMultiBatch(t *testing.T) {
	var mu sync.Mutex
	var uploads []string

	s, err := New(Config{
		Name:          "test",
		Bucket:        "bucket",
		BatchSize:     2,
		FlushInterval: time.Hour,
		ObjectKeyFn:   func() string { return "batch.ndjson" },
		PutObject: func(_ context.Context, _ string, payload []byte) error {
			mu.Lock()
			uploads = append(uploads, string(payload))
			mu.Unlock()
			return nil
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = s.Close(context.Background()) })

	ctx := context.Background()
	if err := s.WriteBatch(ctx, nil); err != nil {
		t.Fatalf("WriteBatch(nil): %v", err)
	}
	if s.BufferedCount() != 0 {
		t.Fatalf("BufferedCount() = %d, want 0", s.BufferedCount())
	}

	if err := s.WriteBatch(ctx, [][]byte{
		[]byte(`{"n":1}`),
		[]byte(`{"n":2}`),
		[]byte(`{"n":3}`),
	}); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}

	mu.Lock()
	gotUploads := append([]string(nil), uploads...)
	mu.Unlock()
	if len(gotUploads) != 1 {
		t.Fatalf("uploads = %d, want 1", len(gotUploads))
	}
	if gotUploads[0] != "{\"n\":1}\n{\"n\":2}\n" {
		t.Fatalf("first upload = %q", gotUploads[0])
	}
	if s.BufferedCount() != 1 || s.BufferedPayload() != "{\"n\":3}\n" {
		t.Fatalf("remaining buffer count=%d payload=%q", s.BufferedCount(), s.BufferedPayload())
	}
}

func TestUploadGeneratesFreshKeyAndReEncryptsOnRetry(t *testing.T) {
	const encKey = "test-secret-key-for-objectstore"
	var keySeq atomic.Int32
	var mu sync.Mutex
	var keys []string
	var payloads [][]byte
	var attempts atomic.Int32

	s, err := New(Config{
		Name:          "test",
		Bucket:        "bucket",
		BatchSize:     10,
		FlushInterval: time.Hour,
		EncryptKey:    encKey,
		CloseMode:     bufferedsink.CloseModeRetry,
		ObjectKeyFn: func() string {
			return fmt.Sprintf("part-%d.ndjson", keySeq.Add(1))
		},
		PutObject: func(_ context.Context, key string, payload []byte) error {
			mu.Lock()
			keys = append(keys, key)
			payloads = append(payloads, append([]byte(nil), payload...))
			mu.Unlock()
			if attempts.Add(1) == 1 {
				return errors.New("transient upload error")
			}
			return nil
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = s.Close(context.Background()) })

	ctx := context.Background()
	if err := s.WriteEvent(ctx, []byte(`{"id":"secret-event"}`), nil); err != nil {
		t.Fatalf("WriteEvent: %v", err)
	}

	if err := s.Flush(ctx); err == nil {
		t.Fatal("expected first Flush to fail")
	}
	if err := s.Flush(ctx); err != nil {
		t.Fatalf("second Flush: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(keys) != 2 {
		t.Fatalf("attempts = %d, want 2", len(keys))
	}
	if keys[0] != "part-1.ndjson" || keys[1] != "part-2.ndjson" {
		t.Fatalf("keys = %v, want [part-1.ndjson part-2.ndjson]", keys)
	}
	if bytes.Equal(payloads[0], payloads[1]) {
		t.Fatal("expected each retry attempt to produce distinct ciphertext (fresh nonce)")
	}
	for i, ciphertext := range payloads {
		if !strings.HasPrefix(string(ciphertext), atrest.ContextPrefix) {
			t.Fatalf("attempt %d payload not encrypted: %q", i+1, ciphertext)
		}
		plain, err := atrest.DecryptBytes(ciphertext, encKey)
		if err != nil {
			t.Fatalf("attempt %d DecryptBytes: %v", i+1, err)
		}
		if string(plain) != "{\"id\":\"secret-event\"}\n" {
			t.Fatalf("attempt %d decrypted = %q, want %q", i+1, plain, "{\"id\":\"secret-event\"}\n")
		}
	}
}

func TestReportFlushError(t *testing.T) {
	t.Run("ignores nil", func(t *testing.T) {
		called := false
		s := &Sink{
			name:         "gcs",
			errorHandler: func(error) { called = true },
		}
		s.reportFlushError(nil)
		if called {
			t.Fatal("errorHandler called for nil error")
		}
	})

	t.Run("invokes error handler", func(t *testing.T) {
		wantErr := errors.New("boom")
		var got error
		s := &Sink{
			name:         "s3",
			errorHandler: func(err error) { got = err },
		}
		s.reportFlushError(wantErr)
		if !errors.Is(got, wantErr) {
			t.Fatalf("handler got %v, want %v", got, wantErr)
		}
	})

	t.Run("logs with sink name prefix when handler is nil", func(t *testing.T) {
		buf := &syncLogBuffer{}
		prev := log.Writer()
		log.SetOutput(buf)
		t.Cleanup(func() { log.SetOutput(prev) })

		s := &Sink{name: "s3"}
		s.reportFlushError(errors.New("disk full"))
		if got := buf.String(); !strings.Contains(got, "s3: background flush error: disk full") {
			t.Fatalf("unexpected log output: %q", got)
		}
	})
}
