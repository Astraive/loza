package gcs

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strings"
	"time"

	"cloud.google.com/go/storage"
	collectorevent "github.com/astraive/loza/collector/internal/event"
	"github.com/astraive/loza/collector/internal/sinks/internal/atrest"
	"github.com/astraive/loza/collector/internal/sinks/internal/bufferedsink"
	"github.com/astraive/loza/collector/internal/sinks/internal/projection"
	storagepath "github.com/astraive/loza/collector/internal/storage"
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
	cfg       Config
	columns   []string
	projector *projection.Projector
	coord     *bufferedsink.Coordinator[[]byte]
	// putObjectFn is the upload primitive. It is a field so tests can inject
	// failures; production sinks always use (*sink).putObject.
	putObjectFn func(context.Context, []byte) error
}

var _ collectorevent.BatchSink = (*sink)(nil)

// New creates a GCS sink.
func New(cfg Config) (collectorevent.Sink, error) {
	if cfg.Client == nil {
		return nil, fmt.Errorf("gcs: Client is required")
	}
	if cfg.Bucket == "" {
		return nil, fmt.Errorf("gcs: Bucket is required")
	}
	if cfg.ObjectKeyFn == nil {
		prefix := cfg.Prefix
		cfg.ObjectKeyFn = func() string {
			return storagepath.NDJSONArchiveKey(prefix, time.Now().UTC())
		}
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 100
	}
	if cfg.FlushInterval <= 0 {
		cfg.FlushInterval = 5 * time.Second
	}
	if cfg.FlushTimeout <= 0 {
		cfg.FlushTimeout = 30 * time.Second
	}
	s := &sink{
		cfg: cfg,
	}
	s.putObjectFn = s.putObject
	if len(cfg.Schema) > 0 {
		s.cfg.Schema = make(map[string]string, len(cfg.Schema))
		for col, path := range cfg.Schema {
			col = strings.TrimSpace(col)
			if col == "" {
				return nil, fmt.Errorf("gcs: schema column cannot be empty")
			}
			path = strings.TrimSpace(path)
			if path == "" {
				return nil, fmt.Errorf("gcs: empty schema path for column %q", col)
			}
			if err := projection.ValidatePath(path); err != nil {
				return nil, fmt.Errorf("gcs: invalid schema path for column %q: %w", col, err)
			}
			s.cfg.Schema[col] = path
		}
		proj, err := projection.NewProjector(s.cfg.Schema)
		if err != nil {
			return nil, fmt.Errorf("gcs: compile schema projector: %w", err)
		}
		s.projector = proj
		s.columns = proj.Columns()
	}
	coord, err := bufferedsink.New(bufferedsink.Config[[]byte]{
		Name:              "gcs",
		BatchSize:         cfg.BatchSize,
		FlushInterval:     cfg.FlushInterval,
		FlushTimeout:      cfg.FlushTimeout,
		CloseMode:         bufferedsink.CloseModeRetry,
		ConcurrentUploads: true,
		Upload: func(ctx context.Context, batch [][]byte) error {
			return s.putObjectFn(ctx, joinRecords(batch))
		},
		OnFlushError: s.reportFlushError,
	})
	if err != nil {
		return nil, err
	}
	s.coord = coord
	return s, nil
}

func (s *sink) Name() string { return "gcs" }

func (s *sink) WriteEvent(ctx context.Context, encoded []byte, _ *collectorevent.Event) error {
	if s.projector != nil {
		var err error
		encoded, err = s.projector.ProjectEncoded(encoded)
		if err != nil {
			return err
		}
	} else if len(s.columns) > 0 {
		var err error
		encoded, err = projection.ProjectEncoded(encoded, s.cfg.Schema, s.columns)
		if err != nil {
			return err
		}
	}
	return s.coord.Add(ctx, formatNDJSONRecord(encoded))
}

func (s *sink) WriteBatch(ctx context.Context, events [][]byte) error {
	if len(events) == 0 {
		return nil
	}
	records := make([][]byte, len(events))
	for i, encoded := range events {
		if s.projector != nil {
			var err error
			encoded, err = s.projector.ProjectEncoded(encoded)
			if err != nil {
				return err
			}
		} else if len(s.columns) > 0 {
			var err error
			encoded, err = projection.ProjectEncoded(encoded, s.cfg.Schema, s.columns)
			if err != nil {
				return err
			}
		}
		records[i] = formatNDJSONRecord(encoded)
	}
	return s.coord.AddBatch(ctx, records)
}

func (s *sink) Flush(ctx context.Context) error { return s.coord.Flush(ctx) }

func (s *sink) Close(ctx context.Context) error { return s.coord.Close(ctx) }

// reportFlushError makes a background flush failure observable. Without this,
// a persistent putObject failure (for example an auth or quota error) is
// silently discarded by the ticker path and only accumulates in the buffer.
func (s *sink) reportFlushError(err error) {
	if err == nil {
		return
	}
	if s.cfg.ErrorHandler != nil {
		s.cfg.ErrorHandler(err)
		return
	}
	log.Printf("gcs: background flush error: %v", err)
}

func (s *sink) bufferedCount() int {
	return s.coord.Len()
}

func (s *sink) bufferedPayload() string {
	return string(joinRecords(s.coord.Snapshot()))
}

func formatNDJSONRecord(encoded []byte) []byte {
	needNewline := len(encoded) == 0 || encoded[len(encoded)-1] != '\n'
	extra := 0
	if needNewline {
		extra = 1
	}
	rec := make([]byte, len(encoded)+extra)
	copy(rec, encoded)
	if needNewline {
		rec[len(encoded)] = '\n'
	}
	return rec
}

func joinRecords(batch [][]byte) []byte {
	total := 0
	for _, rec := range batch {
		total += len(rec)
	}
	if total == 0 {
		return nil
	}
	out := make([]byte, 0, total)
	for _, rec := range batch {
		out = append(out, rec...)
	}
	return out
}

func (s *sink) putObject(ctx context.Context, payload []byte) error {
	key := s.cfg.ObjectKeyFn()
	if strings.TrimSpace(s.cfg.EncryptKey) != "" {
		var err error
		payload, err = atrest.EncryptBytes(payload, s.cfg.EncryptKey)
		if err != nil {
			return err
		}
	}
	w := s.cfg.Client.Bucket(s.cfg.Bucket).Object(key).NewWriter(ctx)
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
