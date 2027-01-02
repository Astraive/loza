package gcs

import (
	"context"
	"regexp"
	"strings"
	"testing"
	"time"

	"cloud.google.com/go/storage"
	collectorevent "github.com/astraive/loza/collector/internal/event"
)

func TestWriteEventAppliesSchemaProjection(t *testing.T) {
	gotSink, err := New(Config{
		Client: &storage.Client{},
		Bucket: "bucket",
		Schema: map[string]string{
			"id":     "event_id",
			"status": "status_code",
		},
		BatchSize:     10,
		FlushInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("new sink failed: %v", err)
	}
	s := gotSink.(*sink)
	s.putObjectFn = func(context.Context, []byte) error { return nil }
	t.Cleanup(func() { _ = s.Close(context.Background()) })

	err = s.WriteEvent(context.Background(), []byte(`{"event_id":"e1","status_code":200,"ignored":"x"}`), nil)
	if err != nil {
		t.Fatalf("write event failed: %v", err)
	}

	got := s.bufferedPayload()
	if !strings.Contains(got, `"id":"e1"`) || !strings.Contains(got, `"status":200`) {
		t.Fatalf("projected payload missing fields: %s", got)
	}
	if strings.Contains(got, "ignored") {
		t.Fatalf("payload still contains ignored field: %s", got)
	}
}

func TestNewRejectsInvalidSchemaPath(t *testing.T) {
	_, err := New(Config{
		Client: &storage.Client{},
		Bucket: "bucket",
		Schema: map[string]string{
			"id": "event..id",
		},
	})
	if err == nil || !strings.Contains(err.Error(), "invalid schema path") {
		t.Fatalf("expected invalid schema path error, got: %v", err)
	}
}

func TestNewDefaultObjectKeyUsesArchiveConvention(t *testing.T) {
	gotSink, err := New(Config{
		Client: &storage.Client{},
		Bucket: "bucket",
		Prefix: "archive/raw",
	})
	if err != nil {
		t.Fatalf("new sink failed: %v", err)
	}
	s := gotSink.(*sink)
	t.Cleanup(func() { _ = s.Close(context.Background()) })

	key := s.base.ObjectKey()
	re := regexp.MustCompile(`^archive/raw/dataset=events/date=\d{4}-\d{2}-\d{2}/hour=\d{2}/part-\d+\.ndjson$`)
	if !re.MatchString(key) {
		t.Fatalf("unexpected key format: %s", key)
	}
}

func TestSinkDoesNotImplementBatchSink(t *testing.T) {
	gotSink, err := New(Config{
		Client:        &storage.Client{},
		Bucket:        "bucket",
		FlushInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("new sink failed: %v", err)
	}
	t.Cleanup(func() { _ = gotSink.Close(context.Background()) })

	if _, ok := gotSink.(collectorevent.BatchSink); ok {
		t.Fatal("gcs sink must not implement collectorevent.BatchSink")
	}
}
