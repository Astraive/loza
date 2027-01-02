package s3

import (
	"context"
	"regexp"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/s3"
)

func TestWriteEventAppliesSchemaProjection(t *testing.T) {
	s := newMockSink(t, &scriptedHTTPClient{}, 10)
	s.cfg.Schema = map[string]string{
		"id":     "event_id",
		"status": "status_code",
	}
	s.columns = []string{"id", "status"}

	err := s.WriteEvent(context.Background(), []byte(`{"event_id":"e1","status_code":200,"ignored":"x"}`), nil)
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
		Client: &s3.Client{},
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
		Client: &s3.Client{},
		Bucket: "bucket",
		Prefix: "archive/raw",
	})
	if err != nil {
		t.Fatalf("new sink failed: %v", err)
	}
	s := gotSink.(*sink)
	t.Cleanup(func() { _ = s.Close(context.Background()) })

	key := s.cfg.ObjectKeyFn()
	re := regexp.MustCompile(`^archive/raw/dataset=events/date=\d{4}-\d{2}-\d{2}/hour=\d{2}/part-\d+\.ndjson$`)
	if !re.MatchString(key) {
		t.Fatalf("unexpected key format: %s", key)
	}
}

func TestNewPrebuildsCipherWhenEncryptKeyConfigured(t *testing.T) {
	gotSink, err := New(Config{
		Client:     &s3.Client{},
		Bucket:     "bucket",
		EncryptKey: "s3-test-encryption-key",
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	s := gotSink.(*sink)
	t.Cleanup(func() { _ = s.Close(context.Background()) })
	if s.cipher == nil {
		t.Fatal("expected s3.New to pre-build and retain *atrest.Cipher")
	}
	enc, err := s.cipher.EncryptBytes([]byte(`{"event_id":"evt-s3"}`))
	if err != nil {
		t.Fatalf("EncryptBytes: %v", err)
	}
	if !strings.HasPrefix(string(enc), "enc:v2:") {
		t.Fatalf("expected enc:v2: ciphertext, got %q", enc)
	}
}
