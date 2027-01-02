package httpbatch

import (
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/astraive/loza/sdks/go"
	"github.com/astraive/loza/sdks/go/src/core"
)

// Config controls HTTP batch sink behavior.
type Config struct {
	URL           string
	Method        string
	Headers       map[string]string
	Service       string
	BatchSize     int
	FlushInterval time.Duration
	// MaxBufferSize caps the number of retained events. Default: 8192.
	MaxBufferSize int
	// OverflowPolicy controls behavior when the buffer is full.
	// Supported values: "drop-oldest" (default), "drop-newest", "block", "error".
	OverflowPolicy string
	// BlockTimeout controls how long the "block" overflow policy waits for
	// buffer capacity before shedding the event. Default: 1000ms.
	BlockTimeout time.Duration
	// Gzip enables gzip compression. Compression is enabled by default unless
	// DisableCompression is true or EnableCompression is explicitly false.
	Gzip               bool
	EnableCompression  *bool
	DisableCompression bool
	// NDJSON switches wire format from the canonical JSON ingest envelope to
	// newline-delimited JSON (application/x-ndjson). Default: false.
	NDJSON         bool
	MaxRetries     int
	DisableRetries bool
	BaseDelay      time.Duration
	MaxBackoff     time.Duration
	Timeout        time.Duration
	Client         *http.Client
	Transport      *core.HTTPTransport
	OnError        func(error)
	// OnDrop is notified once for every event discarded by the overflow policy.
	OnDrop func(reason string)
}

// New creates an HTTP batch sink backed by core.HTTPBatchSink using canonical
// transport defaults (5s flush interval, gzip enabled, JSON envelope, 8192
// buffer capacity, and default retry transport) while preserving explicit
// caller overrides.
func New(cfg Config) (loza.Sink, error) {
	if strings.TrimSpace(cfg.URL) == "" {
		return nil, fmt.Errorf("httpbatch: URL is required")
	}
	return core.HTTPBatchSink(core.HTTPBatchSinkConfig{
		Endpoint:           cfg.URL,
		Method:             cfg.Method,
		Headers:            cfg.Headers,
		Service:            cfg.Service,
		BatchSize:          cfg.BatchSize,
		FlushInterval:      cfg.FlushInterval,
		MaxBufferSize:      cfg.MaxBufferSize,
		OverflowPolicy:     cfg.OverflowPolicy,
		BlockTimeout:       cfg.BlockTimeout,
		Gzip:               cfg.Gzip,
		EnableCompression:  cfg.EnableCompression,
		DisableCompression: cfg.DisableCompression,
		NDJSON:             cfg.NDJSON,
		MaxRetries:         cfg.MaxRetries,
		DisableRetries:     cfg.DisableRetries,
		BaseDelay:          cfg.BaseDelay,
		MaxBackoff:         cfg.MaxBackoff,
		Timeout:            cfg.Timeout,
		Client:             cfg.Client,
		Transport:          cfg.Transport,
		OnError:            cfg.OnError,
		OnDrop:             cfg.OnDrop,
	})
}
