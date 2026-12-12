package projection

import (
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"unicode/utf16"
	"unicode/utf8"
)

const (
	maxNestingDepth     = 10000
	linearKeyThreshold  = 8
	stackSpanCapacity   = 32
	stackUnescapeBufLen = 128
)

var (
	errUnexpectedEOF      = errors.New("projection: unexpected end of JSON input")
	errExpectedObjectRoot = errors.New("projection: JSON root must be an object")
	errTrailingData       = errors.New("projection: unexpected trailing data after JSON root")
	errMaxDepthExceeded   = errors.New("projection: exceeded max nesting depth")
)

var stringSpecial = [256]bool{
	0x00: true, 0x01: true, 0x02: true, 0x03: true, 0x04: true, 0x05: true, 0x06: true, 0x07: true,
	0x08: true, 0x09: true, 0x0a: true, 0x0b: true, 0x0c: true, 0x0d: true, 0x0e: true, 0x0f: true,
	0x10: true, 0x11: true, 0x12: true, 0x13: true, 0x14: true, 0x15: true, 0x16: true, 0x17: true,
	0x18: true, 0x19: true, 0x1a: true, 0x1b: true, 0x1c: true, 0x1d: true, 0x1e: true, 0x1f: true,
	'"':  true,
	'\\': true,
}

type trieKeyEdge struct {
	key   string
	child *trieNode
}

type trieIndexEdge struct {
	index int
	child *trieNode
}

type trieNode struct {
	targets     []int
	keyEdges    []trieKeyEdge
	keyMap      map[string]*trieNode
	keyLenMask  uint64
	indexEdges  []trieIndexEdge
	subtreeCols []int
	subtreeMask uint64
}

func (n *trieNode) lookupKey(key []byte) *trieNode {
	klen := len(key)
	if klen < 64 && (n.keyLenMask&(1<<uint(klen))) == 0 {
		return nil
	}
	if n.keyMap != nil {
		return n.keyMap[string(key)]
	}
	for i := range n.keyEdges {
		ek := n.keyEdges[i].key
		if len(ek) == klen && (klen == 0 || ek[0] == key[0]) && string(key) == ek {
			return n.keyEdges[i].child
		}
	}
	return nil
}

// Projector holds a precompiled path trie for extracting columns from raw JSON
// events in a single streaming pass. It is immutable and safe for concurrent use.
type Projector struct {
	columns     []string
	encodedKeys [][]byte
	root        *trieNode
	useBitmask  bool
}

// Compile compiles schema paths for the given column list into a reusable Projector.
func Compile(schema map[string]string, columns []string) (*Projector, error) {
	cols := make([]string, len(columns))
	copy(cols, columns)

	encodedKeys := make([][]byte, len(cols))
	root := &trieNode{}

	for colIdx, col := range cols {
		keyJSON, err := json.Marshal(col)
		if err != nil {
			return nil, fmt.Errorf("projection: encode column %q: %w", col, err)
		}
		encodedKeys[colIdx] = append(keyJSON, ':')

		path, ok := schema[col]
		if !ok {
			return nil, fmt.Errorf("projection: missing schema path for column %q", col)
		}
		segments, err := parsePath(path)
		if err != nil {
			return nil, fmt.Errorf("projection: invalid schema path for column %q: %w", col, err)
		}

		cur := root
		for _, seg := range segments {
			if seg.isIndex {
				cur = cur.getOrAddIndex(seg.index)
			} else {
				cur = cur.getOrAddKey(seg.key)
			}
		}
		cur.targets = append(cur.targets, colIdx)
	}

	useBitmask := len(cols) <= 64
	finalizeTrie(root, useBitmask)

	return &Projector{
		columns:     cols,
		encodedKeys: encodedKeys,
		root:        root,
		useBitmask:  useBitmask,
	}, nil
}

func (n *trieNode) getOrAddKey(key string) *trieNode {
	for i := range n.keyEdges {
		if n.keyEdges[i].key == key {
			return n.keyEdges[i].child
		}
	}
	child := &trieNode{}
	n.keyEdges = append(n.keyEdges, trieKeyEdge{key: key, child: child})
	return child
}

func (n *trieNode) getOrAddIndex(index int) *trieNode {
	for i := range n.indexEdges {
		if n.indexEdges[i].index == index {
			return n.indexEdges[i].child
		}
	}
	child := &trieNode{}
	n.indexEdges = append(n.indexEdges, trieIndexEdge{index: index, child: child})
	return child
}

func finalizeTrie(n *trieNode, useBitmask bool) []int {
	var lenMask uint64
	for _, e := range n.keyEdges {
		if len(e.key) < 64 {
			lenMask |= 1 << uint(len(e.key))
		}
	}
	n.keyLenMask = lenMask
	if len(n.keyEdges) > linearKeyThreshold {
		n.keyMap = make(map[string]*trieNode, len(n.keyEdges))
		for _, e := range n.keyEdges {
			n.keyMap[e.key] = e.child
		}
	}
	if len(n.indexEdges) > 1 {
		sort.Slice(n.indexEdges, func(i, j int) bool {
			return n.indexEdges[i].index < n.indexEdges[j].index
		})
	}

	cols := make([]int, 0, len(n.targets))
	cols = append(cols, n.targets...)
	for _, e := range n.keyEdges {
		cols = append(cols, finalizeTrie(e.child, useBitmask)...)
	}
	for _, e := range n.indexEdges {
		cols = append(cols, finalizeTrie(e.child, useBitmask)...)
	}
	n.subtreeCols = cols
	if useBitmask {
		var mask uint64
		for _, c := range cols {
			mask |= 1 << uint(c)
		}
		n.subtreeMask = mask
	}
	return cols
}

type rawSpan struct {
	start int
	end   int
	kind  byte // '{', '[', '"', or 0 for scalar literal/number
}

type jsonScanner struct {
	data        []byte
	pos         int
	useBitmask  bool
	writtenMask uint64

	// Value extraction mode (ProjectValues) vs raw span extraction mode (ProjectEncoded).
	extractValues bool
	values        []any
	spans         []rawSpan
}

// ProjectValues extracts column values from encoded JSON using the compiled trie.
func (p *Projector) ProjectValues(encoded []byte) ([]any, error) {
	out := make([]any, len(p.columns))
	s := jsonScanner{
		data:          encoded,
		useBitmask:    p.useBitmask,
		extractValues: true,
		values:        out,
	}
	s.skipWS()
	if s.pos == len(s.data) {
		return out, nil
	}
	if s.data[s.pos] != '{' {
		return nil, errExpectedObjectRoot
	}
	if err := s.scanObject(p.root, 0); err != nil {
		return nil, err
	}
	s.skipWS()
	if s.pos != len(s.data) {
		return nil, errTrailingData
	}
	return out, nil
}

// ProjectEncoded projects encoded JSON into a newline-terminated JSON object
// containing only the compiled columns.
func (p *Projector) ProjectEncoded(encoded []byte) ([]byte, error) {
	var stackSpans [stackSpanCapacity]rawSpan
	var spans []rawSpan
	if len(p.columns) <= stackSpanCapacity {
		spans = stackSpans[:len(p.columns)]
	} else {
		spans = make([]rawSpan, len(p.columns))
	}

	s := jsonScanner{
		data:          encoded,
		useBitmask:    p.useBitmask,
		extractValues: false,
		spans:         spans,
	}
	s.skipWS()
	if s.pos == len(s.data) {
		return []byte("{}\n"), nil
	}
	if s.data[s.pos] != '{' {
		return nil, errExpectedObjectRoot
	}
	if err := s.scanObject(p.root, 0); err != nil {
		return nil, err
	}
	s.skipWS()
	if s.pos != len(s.data) {
		return nil, errTrailingData
	}

	// Estimate output size to perform a single allocation.
	est := 3 // "{}\n"
	for i := range spans {
		if spans[i].end > 0 {
			est += len(p.encodedKeys[i]) + (spans[i].end - spans[i].start) + 1
		}
	}
	out := make([]byte, 0, est)
	out = append(out, '{')
	wrote := false
	for i := range spans {
		sp := spans[i]
		if sp.end == 0 {
			continue
		}
		if wrote {
			out = append(out, ',')
		}
		out = append(out, p.encodedKeys[i]...)
		raw := encoded[sp.start:sp.end]
		if sp.kind == '{' || sp.kind == '[' {
			out = appendCompactJSON(out, raw)
		} else {
			out = append(out, raw...)
		}
		wrote = true
	}
	out = append(out, '}', '\n')
	return out, nil
}

func (s *jsonScanner) skipWS() {
	data := s.data
	i := s.pos
	n := len(data)
	if i < n && data[i] > ' ' {
		return
	}
	for i < n {
		c := data[i]
		if c == ' ' || c == '\t' || c == '\r' || c == '\n' {
			i++
			continue
		}
		break
	}
	s.pos = i
}

func (s *jsonScanner) clearSubtree(node *trieNode) {
	if s.useBitmask {
		if s.writtenMask&node.subtreeMask == 0 {
			return
		}
		s.writtenMask &^= node.subtreeMask
	}
	if s.extractValues {
		for _, col := range node.subtreeCols {
			s.values[col] = nil
		}
	} else {
		for _, col := range node.subtreeCols {
			s.spans[col] = rawSpan{}
		}
	}
}

func (s *jsonScanner) setTargetValue(targets []int, val any) {
	for _, col := range targets {
		s.values[col] = val
		if s.useBitmask {
			s.writtenMask |= 1 << uint(col)
		}
	}
}

func (s *jsonScanner) setTargetSpan(targets []int, sp rawSpan) {
	for _, col := range targets {
		s.spans[col] = sp
		if s.useBitmask {
			s.writtenMask |= 1 << uint(col)
		}
	}
}

func (s *jsonScanner) scanObject(node *trieNode, depth int) error {
	if depth > maxNestingDepth {
		return errMaxDepthExceeded
	}
	// Caller verified s.data[s.pos] == '{'.
	s.pos++
	s.skipWS()
	if s.pos >= len(s.data) {
		return errUnexpectedEOF
	}
	if s.data[s.pos] == '}' {
		s.pos++
		return nil
	}

	hasKeyChildren := len(node.keyEdges) > 0

	for {
		if s.pos >= len(s.data) {
			return errUnexpectedEOF
		}
		if s.data[s.pos] != '"' {
			return fmt.Errorf("projection: expected object key string at offset %d", s.pos)
		}
		keyStart, keyEnd, hasEscape, err := s.scanStringBounds()
		if err != nil {
			return err
		}

		var child *trieNode
		if hasKeyChildren {
			rawKey := s.data[keyStart:keyEnd]
			if !hasEscape {
				child = node.lookupKey(rawKey)
			} else {
				var uErr error
				child, uErr = lookupEscapedKey(node, rawKey)
				if uErr != nil {
					return uErr
				}
			}
		}

		s.skipWS()
		if s.pos >= len(s.data) {
			return errUnexpectedEOF
		}
		if s.data[s.pos] != ':' {
			return fmt.Errorf("projection: expected ':' after object key at offset %d", s.pos)
		}
		s.pos++
		s.skipWS()
		if s.pos >= len(s.data) {
			return errUnexpectedEOF
		}

		if child != nil {
			s.clearSubtree(child)
			if err := s.scanMatchedValue(child, depth+1); err != nil {
				return err
			}
		} else {
			if err := s.skipValue(depth + 1); err != nil {
				return err
			}
		}

		s.skipWS()
		if s.pos >= len(s.data) {
			return errUnexpectedEOF
		}
		c := s.data[s.pos]
		if c == ',' {
			s.pos++
			s.skipWS()
			continue
		}
		if c == '}' {
			s.pos++
			return nil
		}
		return fmt.Errorf("projection: expected ',' or '}' in object at offset %d", s.pos)
	}
}

func (s *jsonScanner) scanArray(node *trieNode, depth int) error {
	if depth > maxNestingDepth {
		return errMaxDepthExceeded
	}
	// Caller verified s.data[s.pos] == '['.
	s.pos++
	s.skipWS()
	if s.pos >= len(s.data) {
		return errUnexpectedEOF
	}
	if s.data[s.pos] == ']' {
		s.pos++
		return nil
	}

	edges := node.indexEdges
	edgePos := 0
	idx := 0

	for {
		var child *trieNode
		if edgePos < len(edges) && edges[edgePos].index == idx {
			child = edges[edgePos].child
			edgePos++
		}

		if child != nil {
			if err := s.scanMatchedValue(child, depth+1); err != nil {
				return err
			}
		} else {
			if err := s.skipValue(depth + 1); err != nil {
				return err
			}
		}

		idx++
		s.skipWS()
		if s.pos >= len(s.data) {
			return errUnexpectedEOF
		}
		c := s.data[s.pos]
		if c == ',' {
			s.pos++
			s.skipWS()
			continue
		}
		if c == ']' {
			s.pos++
			return nil
		}
		return fmt.Errorf("projection: expected ',' or ']' in array at offset %d", s.pos)
	}
}

func (s *jsonScanner) scanMatchedValue(node *trieNode, depth int) error {
	if s.pos >= len(s.data) {
		return errUnexpectedEOF
	}
	c := s.data[s.pos]
	hasTargets := len(node.targets) > 0

	switch c {
	case '{':
		valStart := s.pos
		if len(node.keyEdges) > 0 {
			if err := s.scanObject(node, depth); err != nil {
				return err
			}
		} else {
			if err := s.skipObject(depth); err != nil {
				return err
			}
		}
		if hasTargets {
			valEnd := s.pos
			if s.extractValues {
				s.setTargetValue(node.targets, compactJSONString(s.data[valStart:valEnd]))
			} else {
				s.setTargetSpan(node.targets, rawSpan{start: valStart, end: valEnd, kind: '{'})
			}
		}
		return nil

	case '[':
		valStart := s.pos
		if len(node.indexEdges) > 0 {
			if err := s.scanArray(node, depth); err != nil {
				return err
			}
		} else {
			if err := s.skipArray(depth); err != nil {
				return err
			}
		}
		if hasTargets {
			valEnd := s.pos
			if s.extractValues {
				s.setTargetValue(node.targets, compactJSONString(s.data[valStart:valEnd]))
			} else {
				s.setTargetSpan(node.targets, rawSpan{start: valStart, end: valEnd, kind: '['})
			}
		}
		return nil

	case '"':
		tokStart := s.pos
		strStart, strEnd, hasEscape, err := s.scanStringBounds()
		if err != nil {
			return err
		}
		if hasTargets {
			if s.extractValues {
				if !hasEscape {
					s.setTargetValue(node.targets, string(s.data[strStart:strEnd]))
				} else {
					str, uErr := unescapeToString(s.data[strStart:strEnd])
					if uErr != nil {
						return uErr
					}
					s.setTargetValue(node.targets, str)
				}
			} else {
				s.setTargetSpan(node.targets, rawSpan{start: tokStart, end: s.pos, kind: '"'})
			}
		}
		return nil

	case 't':
		tokStart := s.pos
		if s.pos+4 > len(s.data) || string(s.data[s.pos:s.pos+4]) != "true" {
			return fmt.Errorf("projection: invalid literal at offset %d", s.pos)
		}
		s.pos += 4
		if hasTargets {
			if s.extractValues {
				s.setTargetValue(node.targets, true)
			} else {
				s.setTargetSpan(node.targets, rawSpan{start: tokStart, end: s.pos})
			}
		}
		return nil

	case 'f':
		tokStart := s.pos
		if s.pos+5 > len(s.data) || string(s.data[s.pos:s.pos+5]) != "false" {
			return fmt.Errorf("projection: invalid literal at offset %d", s.pos)
		}
		s.pos += 5
		if hasTargets {
			if s.extractValues {
				s.setTargetValue(node.targets, false)
			} else {
				s.setTargetSpan(node.targets, rawSpan{start: tokStart, end: s.pos})
			}
		}
		return nil

	case 'n':
		tokStart := s.pos
		if s.pos+4 > len(s.data) || string(s.data[s.pos:s.pos+4]) != "null" {
			return fmt.Errorf("projection: invalid literal at offset %d", s.pos)
		}
		s.pos += 4
		if hasTargets {
			if s.extractValues {
				s.setTargetValue(node.targets, nil)
			} else {
				s.setTargetSpan(node.targets, rawSpan{start: tokStart, end: s.pos})
			}
		}
		return nil

	default:
		if c == '-' || (c >= '0' && c <= '9') {
			tokStart := s.pos
			isSimpleInt, err := s.scanNumber()
			if err != nil {
				return err
			}
			if hasTargets {
				if s.extractValues {
					f, fErr := parseJSONFloat(s.data[tokStart:s.pos], isSimpleInt)
					if fErr != nil {
						return fErr
					}
					s.setTargetValue(node.targets, f)
				} else {
					s.setTargetSpan(node.targets, rawSpan{start: tokStart, end: s.pos})
				}
			}
			return nil
		}
		return fmt.Errorf("projection: unexpected character %q at offset %d", c, s.pos)
	}
}

func (s *jsonScanner) skipValue(depth int) error {
	if s.pos >= len(s.data) {
		return errUnexpectedEOF
	}
	c := s.data[s.pos]
	switch c {
	case '{':
		return s.skipObject(depth)
	case '[':
		return s.skipArray(depth)
	case '"':
		_, _, _, err := s.scanStringBounds()
		return err
	case 't':
		if s.pos+4 > len(s.data) || string(s.data[s.pos:s.pos+4]) != "true" {
			return fmt.Errorf("projection: invalid literal at offset %d", s.pos)
		}
		s.pos += 4
		return nil
	case 'f':
		if s.pos+5 > len(s.data) || string(s.data[s.pos:s.pos+5]) != "false" {
			return fmt.Errorf("projection: invalid literal at offset %d", s.pos)
		}
		s.pos += 5
		return nil
	case 'n':
		if s.pos+4 > len(s.data) || string(s.data[s.pos:s.pos+4]) != "null" {
			return fmt.Errorf("projection: invalid literal at offset %d", s.pos)
		}
		s.pos += 4
		return nil
	default:
		if c == '-' || (c >= '0' && c <= '9') {
			_, err := s.scanNumber()
			return err
		}
		return fmt.Errorf("projection: unexpected character %q at offset %d", c, s.pos)
	}
}

func (s *jsonScanner) skipObject(depth int) error {
	if depth > maxNestingDepth {
		return errMaxDepthExceeded
	}
	s.pos++ // '{'
	s.skipWS()
	if s.pos >= len(s.data) {
		return errUnexpectedEOF
	}
	if s.data[s.pos] == '}' {
		s.pos++
		return nil
	}
	for {
		if s.pos >= len(s.data) {
			return errUnexpectedEOF
		}
		if s.data[s.pos] != '"' {
			return fmt.Errorf("projection: expected object key string at offset %d", s.pos)
		}
		if _, _, _, err := s.scanStringBounds(); err != nil {
			return err
		}
		s.skipWS()
		if s.pos >= len(s.data) {
			return errUnexpectedEOF
		}
		if s.data[s.pos] != ':' {
			return fmt.Errorf("projection: expected ':' after object key at offset %d", s.pos)
		}
		s.pos++
		s.skipWS()
		if err := s.skipValue(depth + 1); err != nil {
			return err
		}
		s.skipWS()
		if s.pos >= len(s.data) {
			return errUnexpectedEOF
		}
		c := s.data[s.pos]
		if c == ',' {
			s.pos++
			s.skipWS()
			continue
		}
		if c == '}' {
			s.pos++
			return nil
		}
		return fmt.Errorf("projection: expected ',' or '}' in object at offset %d", s.pos)
	}
}

func (s *jsonScanner) skipArray(depth int) error {
	if depth > maxNestingDepth {
		return errMaxDepthExceeded
	}
	s.pos++ // '['
	s.skipWS()
	if s.pos >= len(s.data) {
		return errUnexpectedEOF
	}
	if s.data[s.pos] == ']' {
		s.pos++
		return nil
	}
	for {
		if err := s.skipValue(depth + 1); err != nil {
			return err
		}
		s.skipWS()
		if s.pos >= len(s.data) {
			return errUnexpectedEOF
		}
		c := s.data[s.pos]
		if c == ',' {
			s.pos++
			s.skipWS()
			continue
		}
		if c == ']' {
			s.pos++
			return nil
		}
		return fmt.Errorf("projection: expected ',' or ']' in array at offset %d", s.pos)
	}
}

// scanStringBounds scans and validates a JSON string starting at s.pos (which must be '"').
// Returns the inner slice bounds [start, end) excluding quotes, whether any backslash
// escape was encountered, and any syntax error.
func (s *jsonScanner) scanStringBounds() (start, end int, hasEscape bool, err error) {
	data := s.data
	n := len(data)
	i := s.pos + 1
	start = i

	for i < n {
		for i+4 <= n && !stringSpecial[data[i]] && !stringSpecial[data[i+1]] && !stringSpecial[data[i+2]] && !stringSpecial[data[i+3]] {
			i += 4
		}
		for i < n && !stringSpecial[data[i]] {
			i++
		}
		if i >= n {
			return 0, 0, false, errUnexpectedEOF
		}
		c := data[i]
		if c == '"' {
			s.pos = i + 1
			return start, i, hasEscape, nil
		}
		if c == '\\' {
			hasEscape = true
			i++
			if i >= n {
				return 0, 0, false, errUnexpectedEOF
			}
			switch data[i] {
			case '"', '\\', '/', 'b', 'f', 'n', 'r', 't':
				i++
			case 'u':
				if i+4 >= n {
					return 0, 0, false, fmt.Errorf("projection: incomplete \\u escape at offset %d", i-1)
				}
				if !isHex(data[i+1]) || !isHex(data[i+2]) || !isHex(data[i+3]) || !isHex(data[i+4]) {
					return 0, 0, false, fmt.Errorf("projection: invalid \\u escape at offset %d", i-1)
				}
				i += 5
			default:
				return 0, 0, false, fmt.Errorf("projection: invalid escape \\%c at offset %d", data[i], i-1)
			}
			continue
		}
		return 0, 0, false, fmt.Errorf("projection: unescaped control character 0x%02x in string at offset %d", c, i)
	}
	return 0, 0, false, errUnexpectedEOF
}

// scanNumber scans and validates a JSON number starting at s.pos.
// Returns isSimpleInt=true if the number is a plain integer with no fraction or exponent.
func (s *jsonScanner) scanNumber() (bool, error) {
	data := s.data
	n := len(data)
	i := s.pos

	if data[i] == '-' {
		i++
		if i >= n {
			return false, fmt.Errorf("projection: invalid number at offset %d", s.pos)
		}
	}

	if data[i] == '0' {
		i++
	} else if data[i] >= '1' && data[i] <= '9' {
		i++
		for i < n && data[i] >= '0' && data[i] <= '9' {
			i++
		}
	} else {
		return false, fmt.Errorf("projection: invalid number at offset %d", s.pos)
	}

	isSimpleInt := true
	if i < n && data[i] == '.' {
		isSimpleInt = false
		i++
		if i >= n || data[i] < '0' || data[i] > '9' {
			return false, fmt.Errorf("projection: invalid number fraction at offset %d", s.pos)
		}
		for i < n && data[i] >= '0' && data[i] <= '9' {
			i++
		}
	}

	if i < n && (data[i] == 'e' || data[i] == 'E') {
		isSimpleInt = false
		i++
		if i < n && (data[i] == '+' || data[i] == '-') {
			i++
		}
		if i >= n || data[i] < '0' || data[i] > '9' {
			return false, fmt.Errorf("projection: invalid number exponent at offset %d", s.pos)
		}
		for i < n && data[i] >= '0' && data[i] <= '9' {
			i++
		}
	}

	s.pos = i
	return isSimpleInt, nil
}

func parseJSONFloat(raw []byte, isSimpleInt bool) (float64, error) {
	// Fast path for common integers up to 15 digits (exact in float64, zero allocations).
	if isSimpleInt && len(raw) <= 15 {
		neg := false
		i := 0
		if raw[0] == '-' {
			neg = true
			i = 1
		}
		if !(neg && len(raw) == 2 && raw[1] == '0') {
			var v int64
			for ; i < len(raw); i++ {
				v = v*10 + int64(raw[i]-'0')
			}
			if neg {
				return -float64(v), nil
			}
			return float64(v), nil
		}
	}
	f, err := strconv.ParseFloat(string(raw), 64)
	if err != nil {
		return 0, fmt.Errorf("projection: invalid number %q: %w", string(raw), err)
	}
	return f, nil
}

func isHex(c byte) bool {
	return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
}

func hexVal(c byte) rune {
	switch {
	case c >= '0' && c <= '9':
		return rune(c - '0')
	case c >= 'a' && c <= 'f':
		return rune(c - 'a' + 10)
	default:
		return rune(c - 'A' + 10)
	}
}

func parseHex4(b []byte) rune {
	return (hexVal(b[0]) << 12) | (hexVal(b[1]) << 8) | (hexVal(b[2]) << 4) | hexVal(b[3])
}

func lookupEscapedKey(node *trieNode, rawKey []byte) (*trieNode, error) {
	var buf [stackUnescapeBufLen]byte
	unescaped, err := unescapeStringBytes(buf[:0], rawKey)
	if err != nil {
		return nil, err
	}
	return node.lookupKey(unescaped), nil
}

func unescapeToString(raw []byte) (string, error) {
	var buf [stackUnescapeBufLen]byte
	unescaped, err := unescapeStringBytes(buf[:0], raw)
	if err != nil {
		return "", err
	}
	return string(unescaped), nil
}

// unescapeStringBytes unescapes an already-validated JSON string body (without outer quotes).
func unescapeStringBytes(dst, src []byte) ([]byte, error) {
	i := 0
	n := len(src)
	for i < n {
		c := src[i]
		if c != '\\' {
			dst = append(dst, c)
			i++
			continue
		}
		i++
		if i >= n {
			return nil, errUnexpectedEOF
		}
		switch src[i] {
		case '"', '\\', '/':
			dst = append(dst, src[i])
			i++
		case 'b':
			dst = append(dst, '\b')
			i++
		case 'f':
			dst = append(dst, '\f')
			i++
		case 'n':
			dst = append(dst, '\n')
			i++
		case 'r':
			dst = append(dst, '\r')
			i++
		case 't':
			dst = append(dst, '\t')
			i++
		case 'u':
			r1 := parseHex4(src[i+1 : i+5])
			i += 5
			if utf16.IsSurrogate(r1) {
				if r1 >= 0xD800 && r1 <= 0xDBFF && i+6 <= n && src[i] == '\\' && src[i+1] == 'u' {
					r2 := parseHex4(src[i+2 : i+6])
					if r2 >= 0xDC00 && r2 <= 0xDFFF {
						i += 6
						dst = utf8.AppendRune(dst, utf16.DecodeRune(r1, r2))
						continue
					}
				}
				dst = utf8.AppendRune(dst, utf8.RuneError)
				continue
			}
			dst = utf8.AppendRune(dst, r1)
		default:
			return nil, fmt.Errorf("projection: invalid escape \\%c", src[i])
		}
	}
	return dst, nil
}

// appendCompactJSON appends valid JSON from src to dst, stripping insignificant whitespace
// outside strings. If src contains no whitespace outside strings, it copies src directly.
func appendCompactJSON(dst, src []byte) []byte {
	inString := false
	escaped := false
	segStart := 0
	for i := 0; i < len(src); i++ {
		c := src[i]
		if inString {
			if escaped {
				escaped = false
			} else if c == '\\' {
				escaped = true
			} else if c == '"' {
				inString = false
			}
			continue
		}
		switch c {
		case '"':
			inString = true
		case ' ', '\t', '\r', '\n':
			if segStart < i {
				dst = append(dst, src[segStart:i]...)
			}
			segStart = i + 1
		}
	}
	if segStart < len(src) {
		dst = append(dst, src[segStart:]...)
	}
	return dst
}

func compactJSONString(raw []byte) string {
	// Fast path: check if raw already has no insignificant whitespace outside strings.
	inString := false
	escaped := false
	hasWS := false
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if inString {
			if escaped {
				escaped = false
			} else if c == '\\' {
				escaped = true
			} else if c == '"' {
				inString = false
			}
			continue
		}
		if c == '"' {
			inString = true
		} else if c == ' ' || c == '\t' || c == '\r' || c == '\n' {
			hasWS = true
			break
		}
	}
	if !hasWS {
		return string(raw)
	}
	buf := make([]byte, 0, len(raw))
	buf = appendCompactJSON(buf, raw)
	return string(buf)
}
