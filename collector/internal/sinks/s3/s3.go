package s3

import (
	"bytes"
	"context"
	"fmt"
	"time"

	collectorevent "github.com/astraive/loza/collector/internal/event"
	"github.com/astraive/loza/collector/internal/sinks/internal/bufferedsink"
	"github.com/astraive/loza/collector/internal/sinks/internal/objectstore"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// Config controls S3 sink behavior.
type Config struct {
	Client      *s3.Client
	Bucket      string
	Prefix      string
	ObjectKeyFn func() string
	// Schema projects output payload keys from encoded events.
	Schema        map[string]string
	BatchSize     int
	FlushInterval time.Duration
	// FlushTimeout bounds each ticker-driven flush so a stalled S3 call cannot
	// pin the flush loop (and, transitively, Close) indefinitely. Optional;
	// defaults to 30s when unset.
	FlushTimeout time.Duration
	EncryptKey   string

	// ErrorHandler, when set, receives errors from background (ticker-driven)
	// flushes, which have no caller to return an error to. It is invoked from
	// the sink's background goroutine, so it should return promptly and must
	// not call back into the sink. When nil, such errors are logged instead.
	ErrorHandler func(error)
}

type sink struct {
	client *s3.Client
	bucket string
	base   *objectstore.Sink
}

var _ collectorevent.BatchSink = (*sink)(nil)

// New creates an S3 sink.
func New(cfg Config) (collectorevent.Sink, error) {
	if cfg.Client == nil {
		return nil, fmt.Errorf("s3: Client is required")
	}
	s := &sink{
		client: cfg.Client,
		bucket: cfg.Bucket,
	}
	base, err := objectstore.New(objectstore.Config{
		Name:              "s3",
		Bucket:            cfg.Bucket,
		Prefix:            cfg.Prefix,
		ObjectKeyFn:       cfg.ObjectKeyFn,
		Schema:            cfg.Schema,
		BatchSize:         cfg.BatchSize,
		FlushInterval:     cfg.FlushInterval,
		FlushTimeout:      cfg.FlushTimeout,
		EncryptKey:        cfg.EncryptKey,
		ErrorHandler:      cfg.ErrorHandler,
		CloseMode:         bufferedsink.CloseModeOnceRestore,
		ConcurrentUploads: true,
		PutObject:         s.putObject,
	})
	if err != nil {
		return nil, err
	}
	s.base = base
	return s, nil
}

func (s *sink) Name() string { return s.base.Name() }

func (s *sink) WriteEvent(ctx context.Context, encoded []byte, ev *collectorevent.Event) error {
	return s.base.WriteEvent(ctx, encoded, ev)
}

func (s *sink) WriteBatch(ctx context.Context, events [][]byte) error {
	return s.base.WriteBatch(ctx, events)
}

func (s *sink) Flush(ctx context.Context) error { return s.base.Flush(ctx) }

func (s *sink) Close(ctx context.Context) error { return s.base.Close(ctx) }

func (s *sink) bufferedCount() int { return s.base.BufferedCount() }

func (s *sink) bufferedPayload() string { return s.base.BufferedPayload() }

func (s *sink) putObject(ctx context.Context, key string, payload []byte) error {
	_, err := s.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket:      &s.bucket,
		Key:         &key,
		Body:        bytes.NewReader(payload),
		ContentType: strPtr("application/x-ndjson"),
	})
	return err
}

func strPtr(v string) *string { return &v }
