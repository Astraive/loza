package otlpconv

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash"
	"math"
	"slices"
	"strconv"
	"unicode/utf8"

	commonv1 "go.opentelemetry.io/proto/otlp/common/v1"
)

const hexDigits = "0123456789abcdef"

// canonicalWriter streams canonical JSON bytes that match encoding/json.Marshal
// byte-for-byte for all finite values while encoding non-finite floats (NaN,
// +Inf, -Inf) deterministically without error or proto.Clone fallback.
//
// When h is non-nil, buffered bytes are flushed directly into h instead of
// accumulating a full JSON payload on the heap.
type canonicalWriter struct {
	h           hash.Hash
	buf         []byte
	keysScratch []string
}

func newCanonicalHasher() *canonicalWriter {
	return &canonicalWriter{
		h:           sha256.New(),
		buf:         make([]byte, 0, 1024),
		keysScratch: make([]string, 0, 32),
	}
}

func newCanonicalBuffer(initCap int) *canonicalWriter {
	return &canonicalWriter{
		buf:         make([]byte, 0, initCap),
		keysScratch: make([]string, 0, 16),
	}
}

func (w *canonicalWriter) resetHash() {
	w.h.Reset()
	w.buf = w.buf[:0]
	w.keysScratch = w.keysScratch[:0]
}

func (w *canonicalWriter) resetBuf() {
	w.buf = w.buf[:0]
	w.keysScratch = w.keysScratch[:0]
}

func (w *canonicalWriter) maybeFlush() {
	if w.h != nil && len(w.buf) >= 1024 {
		_, _ = w.h.Write(w.buf)
		w.buf = w.buf[:0]
	}
}

func (w *canonicalWriter) sum256() [sha256.Size]byte {
	if len(w.buf) > 0 {
		_, _ = w.h.Write(w.buf)
		w.buf = w.buf[:0]
	}
	var sum [sha256.Size]byte
	w.h.Sum(sum[:0])
	return sum
}

func (w *canonicalWriter) writeByte(c byte) {
	w.buf = append(w.buf, c)
}

func (w *canonicalWriter) writeRaw(s string) {
	w.buf = append(w.buf, s...)
}

func (w *canonicalWriter) writeRawBytes(b []byte) {
	if w.h != nil && len(w.buf)+len(b) >= 1024 {
		if len(w.buf) > 0 {
			_, _ = w.h.Write(w.buf)
			w.buf = w.buf[:0]
		}
		_, _ = w.h.Write(b)
		return
	}
	w.buf = append(w.buf, b...)
}

func (w *canonicalWriter) writeUint64(v uint64) {
	w.buf = strconv.AppendUint(w.buf, v, 10)
}

func (w *canonicalWriter) writeInt64(v int64) {
	w.buf = strconv.AppendInt(w.buf, v, 10)
}

func (w *canonicalWriter) writeBool(v bool) {
	if v {
		w.buf = append(w.buf, "true"...)
	} else {
		w.buf = append(w.buf, "false"...)
	}
}

func (w *canonicalWriter) writeFloat(f float64, bitSize int) {
	switch {
	case math.IsNaN(f):
		// Unquoted non-JSON token cannot collide with any valid JSON string or number.
		w.buf = append(w.buf, "NaN"...)
		return
	case math.IsInf(f, 1):
		w.buf = append(w.buf, "+Inf"...)
		return
	case math.IsInf(f, -1):
		w.buf = append(w.buf, "-Inf"...)
		return
	}
	abs := math.Abs(f)
	fmtByte := byte('f')
	if abs != 0 && (abs < 1e-6 || abs >= 1e21) {
		fmtByte = 'e'
	}
	w.buf = strconv.AppendFloat(w.buf, f, fmtByte, -1, bitSize)
	if fmtByte == 'e' {
		// Match encoding/json's e-09 -> e-9 exponent cleanup.
		n := len(w.buf)
		if n >= 4 && w.buf[n-4] == 'e' && w.buf[n-3] == '-' && w.buf[n-2] == '0' {
			w.buf[n-2] = w.buf[n-1]
			w.buf = w.buf[:n-1]
		}
	}
}

func (w *canonicalWriter) writeString(s string) {
	w.buf = append(w.buf, '"')
	start := 0
	for i := 0; i < len(s); {
		if b := s[i]; b < utf8.RuneSelf {
			if b >= 0x20 && b != '\\' && b != '"' && b != '<' && b != '>' && b != '&' {
				i++
				continue
			}
			if start < i {
				w.buf = append(w.buf, s[start:i]...)
			}
			switch b {
			case '\\', '"':
				w.buf = append(w.buf, '\\', b)
			case '\b':
				w.buf = append(w.buf, '\\', 'b')
			case '\f':
				w.buf = append(w.buf, '\\', 'f')
			case '\n':
				w.buf = append(w.buf, '\\', 'n')
			case '\r':
				w.buf = append(w.buf, '\\', 'r')
			case '\t':
				w.buf = append(w.buf, '\\', 't')
			default:
				w.buf = append(w.buf, '\\', 'u', '0', '0', hexDigits[b>>4], hexDigits[b&0xF])
			}
			i++
			start = i
			continue
		}
		c, size := utf8.DecodeRuneInString(s[i:])
		if c == utf8.RuneError && size == 1 {
			if start < i {
				w.buf = append(w.buf, s[start:i]...)
			}
			w.buf = append(w.buf, `\ufffd`...)
			i += size
			start = i
			continue
		}
		if c == '\u2028' || c == '\u2029' {
			if start < i {
				w.buf = append(w.buf, s[start:i]...)
			}
			w.buf = append(w.buf, '\\', 'u', '2', '0', '2', hexDigits[c&0xF])
			i += size
			start = i
			continue
		}
		i += size
	}
	if start < len(s) {
		w.buf = append(w.buf, s[start:]...)
	}
	w.buf = append(w.buf, '"')
	w.maybeFlush()
}

func (w *canonicalWriter) writeBytes(b []byte) {
	if b == nil {
		w.buf = append(w.buf, "null"...)
		return
	}
	w.buf = append(w.buf, '"')
	if len(b) > 0 {
		encLen := base64.StdEncoding.EncodedLen(len(b))
		start := len(w.buf)
		if cap(w.buf)-start < encLen {
			grown := make([]byte, start+encLen)
			copy(grown, w.buf)
			w.buf = grown
		} else {
			w.buf = w.buf[:start+encLen]
		}
		base64.StdEncoding.Encode(w.buf[start:start+encLen], b)
	}
	w.buf = append(w.buf, '"')
	w.maybeFlush()
}

func (w *canonicalWriter) writeMap(m map[string]any) error {
	if m == nil {
		w.buf = append(w.buf, "null"...)
		return nil
	}
	if len(m) == 0 {
		w.buf = append(w.buf, "{}"...)
		return nil
	}
	base := len(w.keysScratch)
	for k := range m {
		w.keysScratch = append(w.keysScratch, k)
	}
	keys := w.keysScratch[base:]
	slices.Sort(keys)

	w.buf = append(w.buf, '{')
	for i := range keys {
		if i > 0 {
			w.buf = append(w.buf, ',')
		}
		k := keys[i]
		w.writeString(k)
		w.buf = append(w.buf, ':')
		if err := w.writeValue(m[k]); err != nil {
			w.keysScratch = w.keysScratch[:base]
			return err
		}
	}
	w.buf = append(w.buf, '}')
	w.keysScratch = w.keysScratch[:base]
	w.maybeFlush()
	return nil
}

func (w *canonicalWriter) writeValue(v any) error {
	switch typed := v.(type) {
	case nil:
		w.buf = append(w.buf, "null"...)
	case string:
		w.writeString(typed)
	case bool:
		w.writeBool(typed)
	case int:
		w.writeInt64(int64(typed))
	case int32:
		w.writeInt64(int64(typed))
	case int64:
		w.writeInt64(typed)
	case uint:
		w.writeUint64(uint64(typed))
	case uint32:
		w.writeUint64(uint64(typed))
	case uint64:
		w.writeUint64(typed)
	case float64:
		w.writeFloat(typed, 64)
	case float32:
		w.writeFloat(float64(typed), 32)
	case []byte:
		w.writeBytes(typed)
	case map[string]any:
		return w.writeMap(typed)
	case []any:
		if typed == nil {
			w.buf = append(w.buf, "null"...)
			return nil
		}
		w.buf = append(w.buf, '[')
		for i, item := range typed {
			if i > 0 {
				w.buf = append(w.buf, ',')
			}
			if err := w.writeValue(item); err != nil {
				return err
			}
		}
		w.buf = append(w.buf, ']')
		w.maybeFlush()
	case []uint64:
		if typed == nil {
			w.buf = append(w.buf, "null"...)
			return nil
		}
		w.buf = append(w.buf, '[')
		for i, item := range typed {
			if i > 0 {
				w.buf = append(w.buf, ',')
			}
			w.writeUint64(item)
		}
		w.buf = append(w.buf, ']')
		w.maybeFlush()
	case []map[string]any:
		if typed == nil {
			w.buf = append(w.buf, "null"...)
			return nil
		}
		w.buf = append(w.buf, '[')
		for i, item := range typed {
			if i > 0 {
				w.buf = append(w.buf, ',')
			}
			if err := w.writeMap(item); err != nil {
				return err
			}
		}
		w.buf = append(w.buf, ']')
		w.maybeFlush()
	default:
		raw, err := json.Marshal(v)
		if err != nil {
			return fmt.Errorf("encode canonical value %T: %w", v, err)
		}
		w.writeRawBytes(raw)
	}
	return nil
}

// encodeResourceFingerprintPrefix pre-encodes the invariant resource fragment
// (,"ra":<resourceAttrs>,"rd":<resourceDropped>) once per resource.
func encodeResourceFingerprintPrefix(buf *canonicalWriter, resourceAttrs map[string]any, resourceDropped uint32) ([]byte, error) {
	buf.resetBuf()
	buf.writeRaw(`,"ra":`)
	if err := buf.writeMap(resourceAttrs); err != nil {
		return nil, err
	}
	buf.writeRaw(`,"rd":`)
	buf.writeUint64(uint64(resourceDropped))
	out := make([]byte, len(buf.buf))
	copy(out, buf.buf)
	return out, nil
}

// encodeScopeFingerprintSuffix pre-encodes the invariant trailing fingerprint
// fragment shared across all items in a scope:
// ,"ra":...,"rd":...,"sn":...,"sv":...,"sa":...,"sd":...,"ru":...,"su":...}
func encodeScopeFingerprintSuffix(
	buf *canonicalWriter,
	resourcePrefix []byte,
	resourceSchemaURL string,
	scope *commonv1.InstrumentationScope,
	scopeAttrs map[string]any,
	scopeSchemaURL string,
) ([]byte, error) {
	buf.resetBuf()
	buf.writeRawBytes(resourcePrefix)
	buf.writeRaw(`,"sn":`)
	buf.writeString(scope.GetName())
	buf.writeRaw(`,"sv":`)
	buf.writeString(scope.GetVersion())
	buf.writeRaw(`,"sa":`)
	if err := buf.writeMap(scopeAttrs); err != nil {
		return nil, err
	}
	buf.writeRaw(`,"sd":`)
	buf.writeUint64(uint64(scope.GetDroppedAttributesCount()))
	buf.writeRaw(`,"ru":`)
	buf.writeString(resourceSchemaURL)
	buf.writeRaw(`,"su":`)
	buf.writeString(scopeSchemaURL)
	buf.writeByte('}')
	out := make([]byte, len(buf.buf))
	copy(out, buf.buf)
	return out, nil
}

// formatEventID formats "<prefix><timestamp>_<32-hex-chars>" using a stack
// buffer so only the final string is allocated.
func formatEventID(prefix string, timestamp uint64, sum [sha256.Size]byte) string {
	var out [96]byte
	b := append(out[:0], prefix...)
	b = strconv.AppendUint(b, timestamp, 10)
	b = append(b, '_')
	n := len(b)
	hex.Encode(out[n:n+32], sum[:16])
	return string(out[:n+32])
}
