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
	BatchSize     int
	FlushInterval time.Duration
	// MaxBufferSize caps the number of retained events. When the buffer is
	// full, the oldest events are dropped so a failing collector cannot make
	// the buffer grow without bound. Default: 10000.
	MaxBufferSize int
	Gzip          bool
	Client        *http.Client
	OnError       func(error)
	// OnDrop is notified once for every event discarded by the overflow policy.
	OnDrop func(reason string)
}

// New creates an HTTP batch sink backed by core.HTTPBatchSink.
func New(cfg Config) (loza.Sink, error) {
	if strings.TrimSpace(cfg.URL) == "" {
		return nil, fmt.Errorf("httpbatch: URL is required")
	}
	flushInterval := cfg.FlushInterval
	if flushInterval <= 0 {
		flushInterval = time.Second
	}
	gzipEnabled := cfg.Gzip
	return core.HTTPBatchSink(core.HTTPBatchSinkConfig{
		Endpoint:          cfg.URL,
		Method:            cfg.Method,
		Headers:           cfg.Headers,
		BatchSize:         cfg.BatchSize,
		FlushInterval:     flushInterval,
		MaxBufferSize:     cfg.MaxBufferSize,
		Gzip:              gzipEnabled,
		EnableCompression: &gzipEnabled,
		NDJSON:            true,
		Client:            cfg.Client,
		OnError:           cfg.OnError,
		OnDrop:            cfg.OnDrop,
	})
}
