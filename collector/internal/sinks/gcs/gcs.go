package gcs

import (
	"context"
	"errors"
	"fmt"
	"time"

	"cloud.google.com/go/storage"
	collectorevent "github.com/astraive/loza/collector/internal/event"
	"github.com/astraive/loza/collector/internal/sinks/internal/bufferedsink"
	"github.com/astraive/loza/collector/internal/sinks/internal/objectstore"
)

// Config controls GCS sink behavior.
type Config struct {
	Client      *storage.Client
	Bucket      string
	Prefix      string
	ObjectKeyFn func() string
	// Schema projects output payload keys from encoded events.
	Schema        map[string]string
	BatchSize     int
	FlushInterval time.Duration
	// FlushTimeout bounds each ticker-driven flush so a stalled GCS call cannot
	// pin the flush loop indefinitely. Optional; defaults to 30s when unset.
	FlushTimeout time.Duration
	EncryptKey   string

	// ErrorHandler, when set, receives errors from background (ticker-driven)
	// flushes, which have no caller to return an error to. It is invoked from
	// the sink's background goroutine, so it should return promptly and must
	// not call back into the sink. When nil, such errors are logged instead.
	ErrorHandler func(error)
}

type sink struct {
	client *storage.Client
	bucket string
	base   *objectstore.Sink
	// putObjectFn is an optional upload hook for tests to inject failures;
	// production sinks leave it nil and use (*sink).putObject.
	putObjectFn func(context.Context, []byte) error
}

// New creates a GCS sink.
func New(cfg Config) (collectorevent.Sink, error) {
	if cfg.Client == nil {
		return nil, fmt.Errorf("gcs: Client is required")
	}
	s := &sink{
		client: cfg.Client,
		bucket: cfg.Bucket,
	}
	base, err := objectstore.New(objectstore.Config{
		Name:              "gcs",
		Bucket:            cfg.Bucket,
		Prefix:            cfg.Prefix,
		ObjectKeyFn:       cfg.ObjectKeyFn,
		Schema:            cfg.Schema,
		BatchSize:         cfg.BatchSize,
		FlushInterval:     cfg.FlushInterval,
		FlushTimeout:      cfg.FlushTimeout,
		EncryptKey:        cfg.EncryptKey,
		ErrorHandler:      cfg.ErrorHandler,
		CloseMode:         bufferedsink.CloseModeRetry,
		ConcurrentUploads: false,
		PutObject: func(ctx context.Context, key string, payload []byte) error {
			if s.putObjectFn != nil {
				return s.putObjectFn(ctx, payload)
			}
			return s.putObject(ctx, key, payload)
		},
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

func (s *sink) Flush(ctx context.Context) error { return s.base.Flush(ctx) }

func (s *sink) Close(ctx context.Context) error { return s.base.Close(ctx) }

func (s *sink) bufferedCount() int { return s.base.BufferedCount() }

func (s *sink) bufferedPayload() string { return s.base.BufferedPayload() }

func (s *sink) putObject(ctx context.Context, key string, payload []byte) error {
	w := s.client.Bucket(s.bucket).Object(key).NewWriter(ctx)
	w.ContentType = "application/x-ndjson"
	if _, err := w.Write(payload); err != nil {
		return joinWriteCloseError(key, err, w.Close())
	}
	if err := w.Close(); err != nil {
		return fmt.Errorf("gcs: close writer for object %q: %w", key, err)
	}
	return nil
}

func joinWriteCloseError(key string, writeErr, closeErr error) error {
	if writeErr == nil {
		return closeErr
	}
	wrappedWrite := fmt.Errorf("gcs: write object %q: %w", key, writeErr)
	if closeErr == nil {
		return wrappedWrite
	}
	return errors.Join(
		wrappedWrite,
		fmt.Errorf("gcs: close writer for object %q after write failure: %w", key, closeErr),
	)
}
