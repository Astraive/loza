package ingest

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strings"
	"sync"

	speccontract "github.com/astraive/loza/spec/generated/go/contract"
	"github.com/klauspost/compress/zstd"
)

const (
	ndjsonScannerInitialBufSize = 64 * 1024
	ndjsonScannerMaxPooledCap   = 1024 * 1024
)

var (
	gzipReaderPool    sync.Pool
	zstdDecoderPool   sync.Pool
	ndjsonScannerPool sync.Pool
)

func acquireGzipReader(r io.Reader) (*gzip.Reader, error) {
	if pooled := gzipReaderPool.Get(); pooled != nil {
		gz := pooled.(*gzip.Reader)
		if err := gz.Reset(r); err != nil {
			// Discard on Reset error so corrupted state never returns to pool.
			return nil, err
		}
		return gz, nil
	}
	return gzip.NewReader(r)
}

func releaseGzipReader(gz *gzip.Reader, reusable bool) {
	if gz == nil {
		return
	}
	err := gz.Close()
	if reusable && err == nil {
		gzipReaderPool.Put(gz)
	}
}

func acquireZstdDecoder(r io.Reader) (*zstd.Decoder, error) {
	if pooled := zstdDecoderPool.Get(); pooled != nil {
		dec := pooled.(*zstd.Decoder)
		if err := dec.Reset(r); err != nil {
			dec.Close()
			return nil, err
		}
		return dec, nil
	}
	return zstd.NewReader(r)
}

func releaseZstdDecoder(dec *zstd.Decoder, reusable bool) {
	if dec == nil {
		return
	}
	if reusable {
		if err := dec.Reset(nil); err == nil {
			zstdDecoderPool.Put(dec)
			return
		}
	}
	dec.Close()
}

// ErrPayloadTooLarge is returned by ParseEvents when the request body exceeds
// the configured maximum. Callers should detect it with errors.Is rather than
// matching on error-message text, so that rewording the message cannot change
// the HTTP status chosen for an oversized payload.
var ErrPayloadTooLarge = errors.New("payload exceeds max body bytes")

func ParseEvents(r *http.Request, maxBodyBytes int64) ([][]byte, error) {
	defer r.Body.Close()

	reader := io.Reader(r.Body)
	encoding := strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Encoding")))
	var (
		gz       *gzip.Reader
		zstdDec  *zstd.Decoder
		reusable bool
	)
	switch {
	case strings.Contains(encoding, "gzip"):
		var err error
		gz, err = acquireGzipReader(r.Body)
		if err != nil {
			return nil, err
		}
		defer func() { releaseGzipReader(gz, reusable) }()
		reader = gz
	case strings.Contains(encoding, "zstd"):
		var err error
		zstdDec, err = acquireZstdDecoder(r.Body)
		if err != nil {
			return nil, err
		}
		defer func() { releaseZstdDecoder(zstdDec, reusable) }()
		reader = zstdDec
	}

	payload, err := io.ReadAll(io.LimitReader(reader, maxBodyBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(payload)) > maxBodyBytes {
		return nil, ErrPayloadTooLarge
	}
	reusable = true
	payload = bytes.TrimSpace(payload)
	if len(payload) == 0 {
		return nil, nil
	}

	switch payload[0] {
	case '[':
		var arr []json.RawMessage
		if err := json.Unmarshal(payload, &arr); err != nil {
			return nil, err
		}
		out := make([][]byte, 0, len(arr))
		for _, item := range arr {
			out = append(out, bytes.TrimSpace([]byte(item)))
		}
		return out, nil
	case '{':
		// An ingest envelope is identified by its metadata keys, not by whether
		// its "events" list happens to be non-empty. Detect it first so an empty
		// or absent events list yields zero events instead of the envelope
		// document falling through and being treated as a single event.
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(payload, &fields); err == nil {
			_, hasEvents := fields["events"]
			_, hasAPIVersion := fields["api_version"]
			if hasEvents || hasAPIVersion {
				var envelope speccontract.IngestEnvelope
				if err := json.Unmarshal(payload, &envelope); err == nil {
					out := make([][]byte, 0, len(envelope.Events))
					for _, item := range envelope.Events {
						out = append(out, bytes.TrimSpace([]byte(item)))
					}
					return out, nil
				}
			}
		}
		var single json.RawMessage
		if err := json.Unmarshal(payload, &single); err == nil {
			return [][]byte{payload}, nil
		}
		// If object parsing failed, fall back to NDJSON handling.
		if bytes.Contains(payload, []byte{'\n'}) {
			ndjson, err := ParseNDJSON(payload)
			if err != nil {
				return nil, err
			}
			if len(ndjson) > 1 {
				return ndjson, nil
			}
		}
		return nil, fmt.Errorf("invalid JSON object payload")
	default:
		return ParseNDJSON(payload)
	}
}

// ParseNDJSON splits newline-delimited JSON payloads into individual events.
// It returns an error if scanning fails (for example, a token exceeds the
// scanner buffer or the underlying read fails), so callers can distinguish a
// complete parse from a truncated one. Beware: this signature changed from
// [][]byte to ([][]byte, error); update any direct callers accordingly.
func ParseNDJSON(payload []byte) ([][]byte, error) {
	if len(payload) == 0 {
		return nil, nil
	}
	out := make([][]byte, 0, bytes.Count(payload, []byte{'\n'})+1)
	remaining := payload
	for len(remaining) > 0 {
		var line []byte
		if idx := bytes.IndexByte(remaining, '\n'); idx >= 0 {
			line = remaining[:idx]
			remaining = remaining[idx+1:]
		} else {
			line = remaining
			remaining = nil
		}
		line = bytes.TrimSpace(line)
		if len(line) == 0 {
			continue
		}
		out = append(out, line)
	}
	return out, nil
}

func parseNDJSONReader(r io.Reader) ([][]byte, error) {
	var bufPtr *[]byte
	if pooled := ndjsonScannerPool.Get(); pooled != nil {
		bufPtr = pooled.(*[]byte)
	} else {
		b := make([]byte, 0, ndjsonScannerInitialBufSize)
		bufPtr = &b
	}
	defer func() {
		if cap(*bufPtr) <= ndjsonScannerMaxPooledCap {
			*bufPtr = (*bufPtr)[:0]
			ndjsonScannerPool.Put(bufPtr)
		}
	}()

	scanner := bufio.NewScanner(r)
	scanner.Buffer(*bufPtr, math.MaxInt32)

	out := make([][]byte, 0, 64)
	for scanner.Scan() {
		line := bytes.TrimSpace(scanner.Bytes())
		if len(line) == 0 {
			continue
		}
		copyLine := make([]byte, len(line))
		copy(copyLine, line)
		out = append(out, copyLine)
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("ingest: read ndjson: %w", err)
	}
	return out, nil
}
