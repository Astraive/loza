package projection

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"sort"
	"strconv"
	"unsafe"
)

const (
	maxNestingDepth = 10000
	stackSlotLimit  = 16
)

type valueKind uint8

const (
	kindMissing valueKind = iota
	kindNull
	kindTrue
	kindFalse
	kindSimpleString  // printable ASCII without \, <, >, &
	kindComplexString // has escapes, <, >, &, or non-ASCII bytes
	kindSimpleInt     // optional '-' (not -0), 1..15 digits, exact in float64 & JSON
	kindNumber        // general JSON number
	kindCompound      // JSON object or array
)

type capturedValue struct {
	start int
	end   int
	kind  valueKind
}

type keyChild struct {
	key  string
	node *trieNode
}

type indexChild struct {
	index int
	node  *trieNode
}

type trieNode struct {
	// Open-addressed hash table for O(1) zero-alloc key lookup.
	keyTable    []keyChild
	keyMask     uint32
	lenMask     uint64
	hasKeys     bool
	keyChildren []keyChild // used only during construction

	indexChildren []indexChild
	leafCols      []int
	subtreeCols   []int
}

func hashKeyBytes(b []byte) uint32 {
	n := len(b)
	if n == 0 {
		return 0
	}
	h := uint32(n) * 2654435761
	h ^= uint32(b[0]) << 5
	h ^= uint32(b[n-1]) << 13
	h ^= uint32(b[n>>1]) << 21
	return h ^ (h >> 16)
}

func hashKeyString(s string) uint32 {
	n := len(s)
	if n == 0 {
		return 0
	}
	h := uint32(n) * 2654435761
	h ^= uint32(s[0]) << 5
	h ^= uint32(s[n-1]) << 13
	h ^= uint32(s[n>>1]) << 21
	return h ^ (h >> 16)
}

func (n *trieNode) hasKeyChildren() bool {
	return n.hasKeys
}

func (n *trieNode) lookupKeyBytes(raw []byte) *trieNode {
	rlen := len(raw)
	if rlen < 64 && (n.lenMask&(uint64(1)<<uint(rlen))) == 0 {
		return nil
	}
	table := n.keyTable
	mask := n.keyMask
	idx := hashKeyBytes(raw) & mask
	for {
		entry := table[idx]
		if entry.node == nil {
			return nil
		}
		if len(entry.key) == rlen && entry.key == string(raw) {
			return entry.node
		}
		idx = (idx + 1) & mask
	}
}

func (n *trieNode) lookupKey(raw []byte, hasEscape bool) *trieNode {
	if !hasEscape {
		return n.lookupKeyBytes(raw)
	}
	var stackBuf [64]byte
	unescaped, ok := unescapeJSONKey(raw, stackBuf[:0])
	if !ok {
		quoted := make([]byte, len(raw)+2)
		quoted[0] = '"'
		copy(quoted[1:], raw)
		quoted[len(quoted)-1] = '"'
		var s string
		if err := json.Unmarshal(quoted, &s); err != nil {
			return nil
		}
		return n.lookupKeyBytes([]byte(s))
	}
	return n.lookupKeyBytes(unescaped)
}

func unescapeJSONKey(raw []byte, dst []byte) ([]byte, bool) {
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if c != '\\' {
			if c >= 0x80 {
				return nil, false
			}
			dst = append(dst, c)
			continue
		}
		i++
		if i >= len(raw) {
			return nil, false
		}
		switch raw[i] {
		case '"', '\\', '/':
			dst = append(dst, raw[i])
		case 'b':
			dst = append(dst, '\b')
		case 'f':
			dst = append(dst, '\f')
		case 'n':
			dst = append(dst, '\n')
		case 'r':
			dst = append(dst, '\r')
		case 't':
			dst = append(dst, '\t')
		case 'u':
			return nil, false
		default:
			return nil, false
		}
	}
	return dst, true
}

func buildTrie(columns []string, paths []string, strict bool) (*trieNode, error) {
	root := &trieNode{}
	for colIdx := range columns {
		segments, err := parsePath(paths[colIdx])
		if err != nil {
			if strict {
				return nil, fmt.Errorf("invalid path for column %q: %w", columns[colIdx], err)
			}
			continue
		}
		cur := root
		for _, seg := range segments {
			if seg.isIndex {
				cur = cur.getOrAddIndexChild(seg.index)
			} else {
				cur = cur.getOrAddKeyChild(seg.key)
			}
		}
		cur.leafCols = append(cur.leafCols, colIdx)
	}
	finalizeTrie(root)
	return root, nil
}

func (n *trieNode) getOrAddKeyChild(key string) *trieNode {
	for i := range n.keyChildren {
		if n.keyChildren[i].key == key {
			return n.keyChildren[i].node
		}
	}
	child := &trieNode{}
	n.keyChildren = append(n.keyChildren, keyChild{key: key, node: child})
	return child
}

func (n *trieNode) getOrAddIndexChild(idx int) *trieNode {
	for i := range n.indexChildren {
		if n.indexChildren[i].index == idx {
			return n.indexChildren[i].node
		}
	}
	child := &trieNode{}
	n.indexChildren = append(n.indexChildren, indexChild{index: idx, node: child})
	return child
}

func finalizeTrie(n *trieNode) []int {
	if len(n.keyChildren) > 0 {
		n.hasKeys = true
		size := 4
		for size < len(n.keyChildren)*2 {
			size <<= 1
		}
		table := make([]keyChild, size)
		mask := uint32(size - 1)
		var lenMask uint64
		for _, kc := range n.keyChildren {
			if len(kc.key) < 64 {
				lenMask |= uint64(1) << uint(len(kc.key))
			} else {
				// Any key >= 64 disables fast lenMask rejection for >= 64 (already guarded by rlen < 64).
			}
			idx := hashKeyString(kc.key) & mask
			for table[idx].node != nil {
				idx = (idx + 1) & mask
			}
			table[idx] = kc
		}
		n.keyTable = table
		n.keyMask = mask
		n.lenMask = lenMask
	}

	if len(n.indexChildren) > 1 {
		sort.Slice(n.indexChildren, func(i, j int) bool {
			return n.indexChildren[i].index < n.indexChildren[j].index
		})
	}

	cols := make([]int, 0, len(n.leafCols))
	cols = append(cols, n.leafCols...)
	for _, kc := range n.keyChildren {
		cols = append(cols, finalizeTrie(kc.node)...)
	}
	for _, ic := range n.indexChildren {
		cols = append(cols, finalizeTrie(ic.node)...)
	}
	n.subtreeCols = cols
	n.keyChildren = nil // free temporary slice
	return cols
}

type jsonScanner struct {
	data  []byte
	pos   int
	depth int
	slots []capturedValue
}

func (s *jsonScanner) skipWS() {
	data := s.data
	pos := s.pos
	n := len(data)
	for pos < n {
		c := data[pos]
		if c > ' ' {
			s.pos = pos
			return
		}
		if c == ' ' || c == '\t' || c == '\n' || c == '\r' {
			pos++
			continue
		}
		s.pos = pos
		return
	}
	s.pos = pos
}

func (s *jsonScanner) scanRoot(root *trieNode) error {
	if s.pos < len(s.data) && s.data[s.pos] <= ' ' {
		s.skipWS()
	}
	if s.pos >= len(s.data) {
		return nil
	}
	switch s.data[s.pos] {
	case 'n':
		if err := s.scanNull(); err != nil {
			return err
		}
		if s.pos < len(s.data) && s.data[s.pos] <= ' ' {
			s.skipWS()
		}
		if s.pos != len(s.data) {
			return fmt.Errorf("invalid character %q after top-level value", s.data[s.pos])
		}
		return nil
	case '{':
		if err := s.scanObject(root); err != nil {
			return err
		}
		if s.pos < len(s.data) && s.data[s.pos] <= ' ' {
			s.skipWS()
		}
		if s.pos != len(s.data) {
			return fmt.Errorf("invalid character %q after top-level value", s.data[s.pos])
		}
		return nil
	default:
		return fmt.Errorf("json: cannot unmarshal non-object top-level value starting with %q", s.data[s.pos])
	}
}

func (s *jsonScanner) scanObject(node *trieNode) error {
	data := s.data
	n := len(data)
	s.pos++ // consume '{'
	s.depth++
	if s.depth > maxNestingDepth {
		return errors.New("json: exceeded max depth")
	}
	if s.pos < n && data[s.pos] <= ' ' {
		s.skipWS()
	}
	if s.pos >= n {
		return errors.New("unexpected end of JSON input")
	}
	if data[s.pos] == '}' {
		s.pos++
		s.depth--
		return nil
	}

	for {
		if s.pos >= n || data[s.pos] != '"' {
			return errors.New("json: expected string key in object")
		}
		keyStart := s.pos + 1
		hasEscape, err := s.skipString()
		if err != nil {
			return err
		}
		keyEnd := s.pos - 1

		if s.pos < n && data[s.pos] <= ' ' {
			s.skipWS()
		}
		if s.pos >= n || data[s.pos] != ':' {
			return errors.New("json: expected ':' after object key")
		}
		s.pos++ // consume ':'
		if s.pos < n && data[s.pos] <= ' ' {
			s.skipWS()
		}
		if s.pos >= n {
			return errors.New("unexpected end of JSON input")
		}

		child := node.lookupKey(data[keyStart:keyEnd], hasEscape)
		if child == nil {
			if err := s.skipValue(); err != nil {
				return err
			}
		} else {
			if len(child.subtreeCols) > len(child.leafCols) {
				for _, col := range child.subtreeCols {
					s.slots[col].kind = kindMissing
				}
			}
			if err := s.scanValue(child); err != nil {
				return err
			}
		}

		if s.pos < n && data[s.pos] <= ' ' {
			s.skipWS()
		}
		if s.pos >= n {
			return errors.New("unexpected end of JSON input")
		}
		c := data[s.pos]
		if c == ',' {
			s.pos++
			if s.pos < n && data[s.pos] <= ' ' {
				s.skipWS()
			}
			continue
		}
		if c == '}' {
			s.pos++
			s.depth--
			return nil
		}
		return fmt.Errorf("invalid character %q after object key:value pair", c)
	}
}

func (s *jsonScanner) scanArray(node *trieNode) error {
	data := s.data
	n := len(data)
	s.pos++ // consume '['
	s.depth++
	if s.depth > maxNestingDepth {
		return errors.New("json: exceeded max depth")
	}
	if s.pos < n && data[s.pos] <= ' ' {
		s.skipWS()
	}
	if s.pos >= n {
		return errors.New("unexpected end of JSON input")
	}
	if data[s.pos] == ']' {
		s.pos++
		s.depth--
		return nil
	}

	idx := 0
	ci := 0
	indexChildren := node.indexChildren
	for {
		if ci < len(indexChildren) && indexChildren[ci].index == idx {
			child := indexChildren[ci].node
			ci++
			if err := s.scanValue(child); err != nil {
				return err
			}
		} else {
			if err := s.skipValue(); err != nil {
				return err
			}
		}
		idx++

		if s.pos < n && data[s.pos] <= ' ' {
			s.skipWS()
		}
		if s.pos >= n {
			return errors.New("unexpected end of JSON input")
		}
		c := data[s.pos]
		if c == ',' {
			s.pos++
			if s.pos < n && data[s.pos] <= ' ' {
				s.skipWS()
			}
			continue
		}
		if c == ']' {
			s.pos++
			s.depth--
			return nil
		}
		return fmt.Errorf("invalid character %q after array element", c)
	}
}

func (s *jsonScanner) scanValue(node *trieNode) error {
	if s.pos >= len(s.data) {
		return errors.New("unexpected end of JSON input")
	}
	valStart := s.pos
	switch s.data[s.pos] {
	case '{':
		if node.hasKeys {
			if err := s.scanObject(node); err != nil {
				return err
			}
		} else {
			if err := s.skipObject(); err != nil {
				return err
			}
		}
		if len(node.leafCols) > 0 {
			s.record(node.leafCols, valStart, s.pos, kindCompound)
		}
		return nil
	case '[':
		if len(node.indexChildren) > 0 {
			if err := s.scanArray(node); err != nil {
				return err
			}
		} else {
			if err := s.skipArray(); err != nil {
				return err
			}
		}
		if len(node.leafCols) > 0 {
			s.record(node.leafCols, valStart, s.pos, kindCompound)
		}
		return nil
	case '"':
		if len(node.leafCols) == 0 {
			_, err := s.skipString()
			return err
		}
		hasEscape, hasSpecial, err := s.scanString()
		if err != nil {
			return err
		}
		kind := kindSimpleString
		if hasEscape || hasSpecial {
			kind = kindComplexString
		}
		s.record(node.leafCols, valStart, s.pos, kind)
		return nil
	case 't':
		if err := s.scanTrue(); err != nil {
			return err
		}
		if len(node.leafCols) > 0 {
			s.record(node.leafCols, valStart, s.pos, kindTrue)
		}
		return nil
	case 'f':
		if err := s.scanFalse(); err != nil {
			return err
		}
		if len(node.leafCols) > 0 {
			s.record(node.leafCols, valStart, s.pos, kindFalse)
		}
		return nil
	case 'n':
		if err := s.scanNull(); err != nil {
			return err
		}
		if len(node.leafCols) > 0 {
			s.record(node.leafCols, valStart, s.pos, kindNull)
		}
		return nil
	case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		simpleInt, err := s.scanNumber()
		if err != nil {
			return err
		}
		if len(node.leafCols) > 0 {
			kind := kindNumber
			if simpleInt {
				kind = kindSimpleInt
			}
			s.record(node.leafCols, valStart, s.pos, kind)
		}
		return nil
	default:
		return fmt.Errorf("invalid character %q looking for beginning of value", s.data[s.pos])
	}
}

func (s *jsonScanner) record(cols []int, start, end int, kind valueKind) {
	cv := capturedValue{start: start, end: end, kind: kind}
	for _, col := range cols {
		s.slots[col] = cv
	}
}

func (s *jsonScanner) skipValue() error {
	if s.pos >= len(s.data) {
		return errors.New("unexpected end of JSON input")
	}
	switch s.data[s.pos] {
	case '{':
		return s.skipObject()
	case '[':
		return s.skipArray()
	case '"':
		_, err := s.skipString()
		return err
	case 't':
		return s.scanTrue()
	case 'f':
		return s.scanFalse()
	case 'n':
		return s.scanNull()
	case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		_, err := s.scanNumber()
		return err
	default:
		return fmt.Errorf("invalid character %q looking for beginning of value", s.data[s.pos])
	}
}

func (s *jsonScanner) skipObject() error {
	data := s.data
	n := len(data)
	s.pos++ // consume '{'
	s.depth++
	if s.depth > maxNestingDepth {
		return errors.New("json: exceeded max depth")
	}
	if s.pos < n && data[s.pos] <= ' ' {
		s.skipWS()
	}
	if s.pos >= n {
		return errors.New("unexpected end of JSON input")
	}
	if data[s.pos] == '}' {
		s.pos++
		s.depth--
		return nil
	}
	for {
		if s.pos >= n || data[s.pos] != '"' {
			return errors.New("json: expected string key in object")
		}
		if _, err := s.skipString(); err != nil {
			return err
		}
		if s.pos < n && data[s.pos] <= ' ' {
			s.skipWS()
		}
		if s.pos >= n || data[s.pos] != ':' {
			return errors.New("json: expected ':' after object key")
		}
		s.pos++
		if s.pos < n && data[s.pos] <= ' ' {
			s.skipWS()
		}
		if err := s.skipValue(); err != nil {
			return err
		}
		if s.pos < n && data[s.pos] <= ' ' {
			s.skipWS()
		}
		if s.pos >= n {
			return errors.New("unexpected end of JSON input")
		}
		c := data[s.pos]
		if c == ',' {
			s.pos++
			if s.pos < n && data[s.pos] <= ' ' {
				s.skipWS()
			}
			continue
		}
		if c == '}' {
			s.pos++
			s.depth--
			return nil
		}
		return fmt.Errorf("invalid character %q after object key:value pair", c)
	}
}

func (s *jsonScanner) skipArray() error {
	data := s.data
	n := len(data)
	s.pos++ // consume '['
	s.depth++
	if s.depth > maxNestingDepth {
		return errors.New("json: exceeded max depth")
	}
	if s.pos < n && data[s.pos] <= ' ' {
		s.skipWS()
	}
	if s.pos >= n {
		return errors.New("unexpected end of JSON input")
	}
	if data[s.pos] == ']' {
		s.pos++
		s.depth--
		return nil
	}
	for {
		if err := s.skipValue(); err != nil {
			return err
		}
		if s.pos < n && data[s.pos] <= ' ' {
			s.skipWS()
		}
		if s.pos >= n {
			return errors.New("unexpected end of JSON input")
		}
		c := data[s.pos]
		if c == ',' {
			s.pos++
			if s.pos < n && data[s.pos] <= ' ' {
				s.skipWS()
			}
			continue
		}
		if c == ']' {
			s.pos++
			s.depth--
			return nil
		}
		return fmt.Errorf("invalid character %q after array element", c)
	}
}

// skipString scans a JSON string using SWAR 8-byte chunks, validating escapes and control characters.
func (s *jsonScanner) skipString() (bool, error) {
	data := s.data
	pos := s.pos + 1 // skip opening '"'
	n := len(data)
	for pos+8 <= n {
		w := binary.LittleEndian.Uint64(data[pos:])
		x := w ^ 0x2222222222222222
		y := w ^ 0x5c5c5c5c5c5c5c5c
		m := (((w - 0x2020202020202020) & ^w) | ((x - 0x0101010101010101) & ^x) | ((y - 0x0101010101010101) & ^y)) & 0x8080808080808080
		if m != 0 {
			pos += bits.TrailingZeros64(m) >> 3
			if data[pos] == '"' {
				s.pos = pos + 1
				return false, nil
			}
			return s.skipStringSlow(pos)
		}
		pos += 8
	}
	return s.skipStringSlow(pos)
}

func (s *jsonScanner) skipStringSlow(pos int) (hasEscape bool, err error) {
	data := s.data
	n := len(data)
	for pos < n {
		c := data[pos]
		if c == '"' {
			s.pos = pos + 1
			return hasEscape, nil
		}
		if c == '\\' {
			hasEscape = true
			pos++
			if pos >= n {
				return false, errors.New("unexpected end of JSON input in string escape")
			}
			switch data[pos] {
			case '"', '\\', '/', 'b', 'f', 'n', 'r', 't':
				pos++
			case 'u':
				if pos+4 >= n {
					return false, errors.New("unexpected end of JSON input in \\u escape")
				}
				if !isHex(data[pos+1]) || !isHex(data[pos+2]) || !isHex(data[pos+3]) || !isHex(data[pos+4]) {
					return false, errors.New("invalid \\u escape in JSON string")
				}
				pos += 5
			default:
				return false, fmt.Errorf("invalid escape character %q in JSON string", data[pos])
			}
			continue
		}
		if c < 0x20 {
			return false, fmt.Errorf("invalid control character 0x%02x in JSON string", c)
		}
		pos++
	}
	return false, errors.New("unexpected end of JSON input in string")
}

// scanString scans a projected JSON string using SWAR 8-byte chunks, also flagging
// HTML-special bytes (<, >, &) and non-ASCII bytes (>= 0x80).
func (s *jsonScanner) scanString() (bool, bool, error) {
	data := s.data
	pos := s.pos + 1 // skip opening '"'
	n := len(data)
	for pos+8 <= n {
		w := binary.LittleEndian.Uint64(data[pos:])
		x := w ^ 0x2222222222222222   // '"'
		y := w ^ 0x5c5c5c5c5c5c5c5c   // '\\'
		lt := w ^ 0x3c3c3c3c3c3c3c3c  // '<'
		gt := w ^ 0x3e3e3e3e3e3e3e3e  // '>'
		amp := w ^ 0x2626262626262626 // '&'
		m := (w |
			((w - 0x2020202020202020) & ^w) |
			((x - 0x0101010101010101) & ^x) |
			((y - 0x0101010101010101) & ^y) |
			((lt - 0x0101010101010101) & ^lt) |
			((gt - 0x0101010101010101) & ^gt) |
			((amp - 0x0101010101010101) & ^amp)) & 0x8080808080808080
		if m != 0 {
			pos += bits.TrailingZeros64(m) >> 3
			if data[pos] == '"' {
				s.pos = pos + 1
				return false, false, nil
			}
			return s.scanStringSlow(pos)
		}
		pos += 8
	}
	return s.scanStringSlow(pos)
}

func (s *jsonScanner) scanStringSlow(pos int) (hasEscape bool, hasSpecial bool, err error) {
	data := s.data
	n := len(data)
	for pos < n {
		c := data[pos]
		if c == '"' {
			s.pos = pos + 1
			return hasEscape, hasSpecial, nil
		}
		if c == '\\' {
			hasEscape = true
			pos++
			if pos >= n {
				return false, false, errors.New("unexpected end of JSON input in string escape")
			}
			switch data[pos] {
			case '"', '\\', '/', 'b', 'f', 'n', 'r', 't':
				pos++
			case 'u':
				if pos+4 >= n {
					return false, false, errors.New("unexpected end of JSON input in \\u escape")
				}
				if !isHex(data[pos+1]) || !isHex(data[pos+2]) || !isHex(data[pos+3]) || !isHex(data[pos+4]) {
					return false, false, errors.New("invalid \\u escape in JSON string")
				}
				pos += 5
			default:
				return false, false, fmt.Errorf("invalid escape character %q in JSON string", data[pos])
			}
			continue
		}
		if c < 0x20 {
			return false, false, fmt.Errorf("invalid control character 0x%02x in JSON string", c)
		}
		if c == '<' || c == '>' || c == '&' || c >= 0x80 {
			hasSpecial = true
		}
		pos++
	}
	return false, false, errors.New("unexpected end of JSON input in string")
}

func isHex(c byte) bool {
	return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
}

func (s *jsonScanner) scanTrue() error {
	if s.pos+4 <= len(s.data) && s.data[s.pos+1] == 'r' && s.data[s.pos+2] == 'u' && s.data[s.pos+3] == 'e' {
		s.pos += 4
		return nil
	}
	return errors.New("invalid literal in JSON")
}

func (s *jsonScanner) scanFalse() error {
	if s.pos+5 <= len(s.data) && s.data[s.pos+1] == 'a' && s.data[s.pos+2] == 'l' && s.data[s.pos+3] == 's' && s.data[s.pos+4] == 'e' {
		s.pos += 5
		return nil
	}
	return errors.New("invalid literal in JSON")
}

func (s *jsonScanner) scanNull() error {
	if s.pos+4 <= len(s.data) && s.data[s.pos+1] == 'u' && s.data[s.pos+2] == 'l' && s.data[s.pos+3] == 'l' {
		s.pos += 4
		return nil
	}
	return errors.New("invalid literal in JSON")
}

func (s *jsonScanner) scanNumber() (simpleInt bool, err error) {
	data := s.data
	pos := s.pos
	n := len(data)
	neg := false
	if data[pos] == '-' {
		neg = true
		pos++
		if pos >= n {
			return false, errors.New("unexpected end of JSON input in number")
		}
	}

	digitsStart := pos
	simple := true
	if data[pos] == '0' {
		pos++
		if neg {
			simple = false
		}
		if pos < n && data[pos] >= '0' && data[pos] <= '9' {
			return false, errors.New("invalid leading zero in JSON number")
		}
	} else if data[pos] >= '1' && data[pos] <= '9' {
		pos++
		for pos < n && data[pos] >= '0' && data[pos] <= '9' {
			pos++
		}
	} else {
		return false, fmt.Errorf("invalid character %q in JSON number", data[pos])
	}

	if pos-digitsStart > 15 {
		simple = false
	}

	if pos < n && data[pos] == '.' {
		simple = false
		pos++
		if pos >= n || data[pos] < '0' || data[pos] > '9' {
			return false, errors.New("invalid fractional part in JSON number")
		}
		for pos < n && data[pos] >= '0' && data[pos] <= '9' {
			pos++
		}
	}

	if pos < n && (data[pos] == 'e' || data[pos] == 'E') {
		simple = false
		pos++
		if pos < n && (data[pos] == '+' || data[pos] == '-') {
			pos++
		}
		if pos >= n || data[pos] < '0' || data[pos] > '9' {
			return false, errors.New("invalid exponent in JSON number")
		}
		for pos < n && data[pos] >= '0' && data[pos] <= '9' {
			pos++
		}
	}

	s.pos = pos
	return simple, nil
}

func parseSimpleIntAsFloat64(raw []byte) float64 {
	i := 0
	neg := false
	if raw[0] == '-' {
		neg = true
		i = 1
	}
	var v int64
	for ; i < len(raw); i++ {
		v = v*10 + int64(raw[i]-'0')
	}
	if neg {
		v = -v
	}
	return float64(v)
}

func decodeValues(data []byte, slots []capturedValue) ([]any, error) {
	out := make([]any, len(slots))

	// Pack all simple string payloads into a single backing buffer to minimize allocations.
	totalStrBytes := 0
	for i := range slots {
		if slots[i].kind == kindSimpleString {
			totalStrBytes += slots[i].end - slots[i].start - 2
		}
	}

	var strAll string
	if totalStrBytes > 0 {
		buf := make([]byte, totalStrBytes)
		off := 0
		for i := range slots {
			if slots[i].kind == kindSimpleString {
				src := data[slots[i].start+1 : slots[i].end-1]
				copy(buf[off:], src)
				off += len(src)
			}
		}
		strAll = unsafe.String(&buf[0], len(buf))
	}

	strOff := 0
	for i := range slots {
		slot := slots[i]
		switch slot.kind {
		case kindMissing, kindNull:
			// out[i] is already nil.
		case kindTrue:
			out[i] = true
		case kindFalse:
			out[i] = false
		case kindSimpleString:
			n := slot.end - slot.start - 2
			out[i] = strAll[strOff : strOff+n]
			strOff += n
		case kindComplexString:
			var s string
			if err := json.Unmarshal(data[slot.start:slot.end], &s); err != nil {
				return nil, err
			}
			out[i] = s
		case kindSimpleInt:
			out[i] = parseSimpleIntAsFloat64(data[slot.start:slot.end])
		case kindNumber:
			raw := data[slot.start:slot.end]
			f, err := strconv.ParseFloat(unsafe.String(&raw[0], len(raw)), 64)
			if err != nil || math.IsInf(f, 0) || math.IsNaN(f) {
				return nil, fmt.Errorf("json: invalid number %q", raw)
			}
			out[i] = f
		case kindCompound:
			var v any
			if err := json.Unmarshal(data[slot.start:slot.end], &v); err != nil {
				return nil, err
			}
			out[i] = normalizeValue(v)
		}
	}
	return out, nil
}

func encodeValues(data []byte, encodedKeys [][]byte, slots []capturedValue) ([]byte, error) {
	est := 3 // "{}\n"
	matched := 0
	for i := range slots {
		if slots[i].kind != kindMissing {
			matched++
			est += len(encodedKeys[i]) + (slots[i].end - slots[i].start) + 1
		}
	}
	if matched == 0 {
		return []byte("{}\n"), nil
	}

	buf := make([]byte, 0, est)
	buf = append(buf, '{')
	first := true
	for i := range slots {
		slot := slots[i]
		if slot.kind == kindMissing {
			continue
		}
		if !first {
			buf = append(buf, ',')
		}
		first = false
		buf = append(buf, encodedKeys[i]...)

		switch slot.kind {
		case kindNull:
			buf = append(buf, "null"...)
		case kindTrue:
			buf = append(buf, "true"...)
		case kindFalse:
			buf = append(buf, "false"...)
		case kindSimpleString, kindSimpleInt:
			buf = append(buf, data[slot.start:slot.end]...)
		case kindComplexString:
			var s string
			if err := json.Unmarshal(data[slot.start:slot.end], &s); err != nil {
				return nil, err
			}
			b, err := json.Marshal(s)
			if err != nil {
				return nil, err
			}
			buf = append(buf, b...)
		case kindNumber:
			raw := data[slot.start:slot.end]
			f, err := strconv.ParseFloat(unsafe.String(&raw[0], len(raw)), 64)
			if err != nil || math.IsInf(f, 0) || math.IsNaN(f) {
				return nil, fmt.Errorf("json: invalid number %q", raw)
			}
			buf = appendJSONFloat(buf, f)
		case kindCompound:
			var v any
			if err := json.Unmarshal(data[slot.start:slot.end], &v); err != nil {
				return nil, err
			}
			b, err := json.Marshal(v)
			if err != nil {
				return nil, err
			}
			buf = append(buf, b...)
		}
	}
	buf = append(buf, '}', '\n')
	return buf, nil
}

// appendJSONFloat formats a finite float64 identically to encoding/json.
func appendJSONFloat(dst []byte, f float64) []byte {
	abs := math.Abs(f)
	fmtByte := byte('f')
	if abs != 0 && (abs < 1e-6 || abs >= 1e21) {
		fmtByte = 'e'
	}
	b := strconv.AppendFloat(dst, f, fmtByte, -1, 64)
	if fmtByte == 'e' {
		n := len(b)
		if n >= 4 && b[n-4] == 'e' && b[n-3] == '-' && b[n-2] == '0' {
			b[n-2] = b[n-1]
			b = b[:n-1]
		}
	}
	return b
}
