package objectstore

import (
	"context"
	"fmt"
	"log"
	"strings"
	"time"

	collectorevent "github.com/astraive/loza/collector/internal/event"
	"github.com/astraive/loza/collector/internal/sinks/internal/atrest"
	"github.com/astraive/loza/collector/internal/sinks/internal/bufferedsink"
	"github.com/astraive/loza/collector/internal/sinks/internal/projection"
	storagepath "github.com/astraive/loza/collector/internal/storage"
)

// Config controls shared object-store sink behavior.
type Config struct {
	// Name identifies the sink in error messages and logs (e.g. "gcs", "s3").
	Name        string
	Bucket      string
	Prefix      string
	ObjectKeyFn func() string
	// Schema projects output payload keys from encoded events.
	Schema        map[string]string
	BatchSize     int
	FlushInterval time.Duration
	// FlushTimeout bounds each ticker-driven flush. Defaults to 30s when unset.
	FlushTimeout time.Duration
	EncryptKey   string

	// ErrorHandler, when set, receives errors from background (ticker-driven)
	// flushes. When nil, such errors are logged instead.
	ErrorHandler func(error)

	// CloseMode selects the buffered coordinator's Close retry/caching contract.
	CloseMode bufferedsink.CloseMode
	// ConcurrentUploads controls whether uploads run concurrently outside the
	// coordinator's upload mutex.
	ConcurrentUploads bool
	// PutObject uploads a prepared (and optionally encrypted) payload to the
	// backend under key. Required.
	PutObject func(ctx context.Context, key string, payload []byte) error
}

// Sink implements shared NDJSON batching, schema projection, at-rest
// encryption, and upload coordination for object-store sinks.
type Sink struct {
	name         string
	objectKeyFn  func() string
	encryptKey   string
	errorHandler func(error)
	putObject    func(ctx context.Context, key string, payload []byte) error
	projector    *projection.Projector
	coord        *bufferedsink.Coordinator[[]byte]
}

var _ collectorevent.BatchSink = (*Sink)(nil)

// New creates a shared object-store sink.
func New(cfg Config) (*Sink, error) {
	name := strings.TrimSpace(cfg.Name)
	if name == "" {
		name = "objectstore"
	}
	if cfg.Bucket == "" {
		return nil, fmt.Errorf("%s: Bucket is required", name)
	}
	if cfg.PutObject == nil {
		return nil, fmt.Errorf("%s: PutObject is required", name)
	}

	objectKeyFn := cfg.ObjectKeyFn
	if objectKeyFn == nil {
		prefix := cfg.Prefix
		objectKeyFn = func() string {
			return storagepath.NDJSONArchiveKey(prefix, time.Now().UTC())
		}
	}
	batchSize := cfg.BatchSize
	if batchSize <= 0 {
		batchSize = 100
	}
	flushInterval := cfg.FlushInterval
	if flushInterval <= 0 {
		flushInterval = 5 * time.Second
	}
	flushTimeout := cfg.FlushTimeout
	if flushTimeout <= 0 {
		flushTimeout = 30 * time.Second
	}

	var proj *projection.Projector
	if len(cfg.Schema) > 0 {
		schema := make(map[string]string, len(cfg.Schema))
		for col, path := range cfg.Schema {
			col = strings.TrimSpace(col)
			if col == "" {
				return nil, fmt.Errorf("%s: schema column cannot be empty", name)
			}
			path = strings.TrimSpace(path)
			if path == "" {
				return nil, fmt.Errorf("%s: empty schema path for column %q", name, col)
			}
			if err := projection.ValidatePath(path); err != nil {
				return nil, fmt.Errorf("%s: invalid schema path for column %q: %w", name, col, err)
			}
			schema[col] = path
		}
		var err error
		proj, err = projection.NewProjector(schema)
		if err != nil {
			return nil, fmt.Errorf("%s: compile schema projector: %w", name, err)
		}
	}

	s := &Sink{
		name:         name,
		objectKeyFn:  objectKeyFn,
		encryptKey:   cfg.EncryptKey,
		errorHandler: cfg.ErrorHandler,
		putObject:    cfg.PutObject,
		projector:    proj,
	}

	coord, err := bufferedsink.New(bufferedsink.Config[[]byte]{
		Name:              name,
		BatchSize:         batchSize,
		FlushInterval:     flushInterval,
		FlushTimeout:      flushTimeout,
		CloseMode:         cfg.CloseMode,
		ConcurrentUploads: cfg.ConcurrentUploads,
		Upload: func(ctx context.Context, batch [][]byte) error {
			return s.upload(ctx, joinRecords(batch))
		},
		OnFlushError: s.reportFlushError,
	})
	if err != nil {
		return nil, err
	}
	s.coord = coord
	return s, nil
}

// Name returns the configured sink name.
func (s *Sink) Name() string { return s.name }

// ObjectKey generates an object key using the configured or default ObjectKeyFn.
func (s *Sink) ObjectKey() string { return s.objectKeyFn() }

// WriteEvent projects (when configured), formats as NDJSON, and buffers an event.
func (s *Sink) WriteEvent(ctx context.Context, encoded []byte, _ *collectorevent.Event) error {
	if s.projector != nil {
		var err error
		encoded, err = s.projector.ProjectEncoded(encoded)
		if err != nil {
			return err
		}
	}
	return s.coord.Add(ctx, formatNDJSONRecord(encoded))
}

// WriteBatch projects (when configured), formats as NDJSON, and buffers a batch of events.
func (s *Sink) WriteBatch(ctx context.Context, events [][]byte) error {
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
		}
		records[i] = formatNDJSONRecord(encoded)
	}
	return s.coord.AddBatch(ctx, records)
}

// Flush drains and uploads any buffered records.
func (s *Sink) Flush(ctx context.Context) error { return s.coord.Flush(ctx) }

// Close stops the background flush loop and executes the configured CloseMode final flush.
func (s *Sink) Close(ctx context.Context) error { return s.coord.Close(ctx) }

// BufferedCount returns the number of currently buffered records.
func (s *Sink) BufferedCount() int { return s.coord.Len() }

// BufferedPayload returns the concatenated NDJSON payload currently buffered.
func (s *Sink) BufferedPayload() string { return string(joinRecords(s.coord.Snapshot())) }

func (s *Sink) upload(ctx context.Context, payload []byte) error {
	key := s.objectKeyFn()
	if strings.TrimSpace(s.encryptKey) != "" {
		var err error
		payload, err = atrest.EncryptBytes(payload, s.encryptKey)
		if err != nil {
			return err
		}
	}
	return s.putObject(ctx, key, payload)
}

// reportFlushError makes a background flush failure observable. Without this,
// a persistent upload failure (for example an auth or quota error) is silently
// discarded by the ticker path and only accumulates in the buffer.
func (s *Sink) reportFlushError(err error) {
	if err == nil {
		return
	}
	if s.errorHandler != nil {
		s.errorHandler(err)
		return
	}
	log.Printf("%s: background flush error: %v", s.name, err)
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
