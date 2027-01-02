package jsonenc

import "time"

// Writer is a low-level append-only JSON byte writer.
// It tracks object/array nesting to insert commas automatically.
type Writer struct {
	buf      []byte
	firstBuf [8]bool
	overflow []bool // overflow stack for nesting depth > len(firstBuf)
	depth    int    // current nesting depth
}

// New returns a Writer that appends to buf.
func New(buf []byte) *Writer {
	return &Writer{buf: buf}
}

// NewWriter returns a stack-allocatable Writer value that appends to buf.
func NewWriter(buf []byte) Writer {
	return Writer{buf: buf}
}

// Bytes returns the accumulated buffer.
func (w *Writer) Bytes() []byte { return w.buf }

// Reset resets the writer to an empty state, reusing the underlying buffer.
func (w *Writer) Reset() {
	w.buf = w.buf[:0]
	w.depth = 0
	w.overflow = w.overflow[:0]
}

// ── Object / array delimiters ─────────────────────────────────────────────────

func (w *Writer) pushFirst() {
	if w.depth < len(w.firstBuf) {
		w.firstBuf[w.depth] = true
	} else {
		idx := w.depth - len(w.firstBuf)
		if idx < len(w.overflow) {
			w.overflow[idx] = true
		} else {
			w.overflow = append(w.overflow, true)
		}
	}
	w.depth++
}

func (w *Writer) popFirst() {
	if w.depth > 0 {
		w.depth--
	}
}

// BeginObject writes '{'.
func (w *Writer) BeginObject() {
	w.buf = append(w.buf, '{')
	w.pushFirst()
}

// EndObject writes '}'.
func (w *Writer) EndObject() {
	w.buf = append(w.buf, '}')
	w.popFirst()
}

// BeginArray writes '['.
func (w *Writer) BeginArray() {
	w.buf = append(w.buf, '[')
	w.pushFirst()
}

// EndArray writes ']'.
func (w *Writer) EndArray() {
	w.buf = append(w.buf, ']')
	w.popFirst()
}

// sep inserts a ',' separator between elements.
func (w *Writer) sep() {
	if w.depth == 0 {
		return
	}
	top := w.depth - 1
	if top < len(w.firstBuf) {
		if w.firstBuf[top] {
			w.firstBuf[top] = false
		} else {
			w.buf = append(w.buf, ',')
		}
		return
	}
	idx := top - len(w.firstBuf)
	if w.overflow[idx] {
		w.overflow[idx] = false
	} else {
		w.buf = append(w.buf, ',')
	}
}

// Sep inserts the separator before the next element at the current object or
// array level. Call it before writing each element, including the first: the
// first call flips the level to "not first" without emitting a byte, and each
// later call emits a comma. This keeps the first stack in sync for composite
// elements (BeginObject/BeginArray), which do not insert separators themselves
// because they are also used as field values whose separator AppendKey already
// handled. Callers must not hand-inject commas instead of using Sep.
func (w *Writer) Sep() { w.sep() }

// ── Key / value helpers ───────────────────────────────────────────────────────

// AppendKey writes a comma-separated JSON key followed by ':'.
func (w *Writer) AppendKey(key string) {
	w.sep()
	w.buf = AppendEscapedString(w.buf, key)
	w.buf = append(w.buf, ':')
}

// AppendStringField writes key:"value".
func (w *Writer) AppendStringField(key, val string) {
	w.AppendKey(key)
	w.buf = AppendEscapedString(w.buf, val)
}

// AppendTimeField writes key:"<formatted time>" using time.Time.AppendFormat
// directly into the underlying buffer without allocating a string.
func (w *Writer) AppendTimeField(key string, t time.Time, layout string) {
	w.AppendKey(key)
	w.buf = append(w.buf, '"')
	w.buf = t.AppendFormat(w.buf, layout)
	w.buf = append(w.buf, '"')
}

// AppendInt64Field writes key:number (int64).
func (w *Writer) AppendInt64Field(key string, val int64) {
	w.AppendKey(key)
	w.buf = AppendInt64(w.buf, val)
}

// AppendUint64Field writes key:number (uint64).
func (w *Writer) AppendUint64Field(key string, val uint64) {
	w.AppendKey(key)
	w.buf = AppendUint64(w.buf, val)
}

// AppendFloat64Field writes key:number (float64).
func (w *Writer) AppendFloat64Field(key string, val float64) {
	w.AppendKey(key)
	w.buf = AppendFloat64(w.buf, val)
}

// AppendBoolField writes key:true|false.
func (w *Writer) AppendBoolField(key string, val bool) {
	w.AppendKey(key)
	if val {
		w.buf = append(w.buf, "true"...)
	} else {
		w.buf = append(w.buf, "false"...)
	}
}

// AppendNullField writes key:null.
func (w *Writer) AppendNullField(key string) {
	w.AppendKey(key)
	w.buf = append(w.buf, "null"...)
}

// AppendRaw appends rawJSON bytes directly (no key, no separator).
func (w *Writer) AppendRaw(rawJSON []byte) {
	w.buf = append(w.buf, rawJSON...)
}

// AppendString writes a bare JSON-escaped string (with quotes, no key).
func (w *Writer) AppendString(s string) {
	w.sep()
	w.buf = AppendEscapedString(w.buf, s)
}

// Newline appends a newline byte (for NDJSON).
func (w *Writer) Newline() {
	w.buf = append(w.buf, '\n')
}
