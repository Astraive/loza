package projection

import (
	"bytes"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
)

// DecodeObject decodes encoded JSON into a map object.
func DecodeObject(encoded []byte) (map[string]any, error) {
	raw := bytes.TrimSpace(encoded)
	if len(raw) == 0 {
		return map[string]any{}, nil
	}
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, err
	}
	return doc, nil
}

// ExtractPath reads a dot-path value from object map.
func ExtractPath(doc map[string]any, path string) (any, bool) {
	segments, err := parsePath(path)
	if err != nil {
		return nil, false
	}
	cur := any(doc)
	for _, seg := range segments {
		if seg.isIndex {
			vv, ok := cur.([]any)
			if !ok {
				return nil, false
			}
			if seg.index < 0 || seg.index >= len(vv) {
				return nil, false
			}
			cur = vv[seg.index]
			continue
		}
		mm, ok := cur.(map[string]any)
		if !ok {
			return nil, false
		}
		next, ok := mm[seg.key]
		if !ok {
			return nil, false
		}
		cur = next
	}
	return cur, true
}

// ValidatePath validates projection path syntax.
func ValidatePath(path string) error {
	_, err := parsePath(path)
	return err
}

type pathSegment struct {
	key     string
	index   int
	isIndex bool
}

func parsePath(path string) ([]pathSegment, error) {
	path = strings.TrimSpace(path)
	if path == "" {
		return nil, fmt.Errorf("path is empty")
	}
	segments := make([]pathSegment, 0, 4)
	i := 0
	for i < len(path) {
		switch path[i] {
		case '.':
			return nil, fmt.Errorf("invalid path %q: empty segment", path)
		case '[':
			end := strings.IndexByte(path[i:], ']')
			if end <= 1 {
				return nil, fmt.Errorf("invalid path %q: malformed index", path)
			}
			end += i
			n, err := strconv.Atoi(path[i+1 : end])
			if err != nil || n < 0 {
				return nil, fmt.Errorf("invalid path %q: malformed index", path)
			}
			segments = append(segments, pathSegment{index: n, isIndex: true})
			i = end + 1
			if i < len(path) {
				switch path[i] {
				case '.':
					i++
					if i >= len(path) {
						return nil, fmt.Errorf("invalid path %q: trailing dot", path)
					}
				case '[':
					// Nested index segment, e.g. matrix[0][1].
				default:
					return nil, fmt.Errorf("invalid path %q: missing separator after index", path)
				}
			}
		default:
			start := i
			for i < len(path) && path[i] != '.' && path[i] != '[' && path[i] != ']' {
				i++
			}
			key := strings.TrimSpace(path[start:i])
			if key == "" {
				return nil, fmt.Errorf("invalid path %q: empty segment", path)
			}
			segments = append(segments, pathSegment{key: key})
			if i < len(path) && path[i] == '.' {
				i++
				if i >= len(path) {
					return nil, fmt.Errorf("invalid path %q: trailing dot", path)
				}
			}
			if i < len(path) && path[i] == ']' {
				return nil, fmt.Errorf("invalid path %q: unexpected ']'", path)
			}
		}
	}
	return segments, nil
}

func normalizeValue(v any) any {
	switch vv := v.(type) {
	case map[string]any, []any:
		b, err := json.Marshal(vv)
		if err != nil {
			return fmt.Sprintf("%v", vv)
		}
		return string(b)
	default:
		return vv
	}
}

// SortedColumns returns deterministic schema output columns.
func SortedColumns(schema map[string]string) []string {
	keys := make([]string, 0, len(schema))
	for k := range schema {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// Projector compiles schema projection paths into an immutable prefix trie
// for single-pass JSON scanning. It is safe for concurrent use without locks.
type Projector struct {
	columns     []string
	encodedKeys [][]byte
	root        *trieNode
}

// NewProjector validates all schema paths, computes deterministic sorted columns,
// and compiles them into an immutable prefix trie.
func NewProjector(schema map[string]string) (*Projector, error) {
	columns := SortedColumns(schema)
	return newProjectorWithColumns(schema, columns, true)
}

func newProjectorWithColumns(schema map[string]string, columns []string, strict bool) (*Projector, error) {
	colsCopy := make([]string, len(columns))
	paths := make([]string, len(columns))
	encodedKeys := make([][]byte, len(columns))
	for i, col := range columns {
		colsCopy[i] = col
		paths[i] = schema[col]
		kb, err := json.Marshal(col)
		if err != nil {
			return nil, err
		}
		encodedKeys[i] = append(kb, ':')
	}

	root, err := buildTrie(colsCopy, paths, strict)
	if err != nil {
		return nil, err
	}
	return &Projector{
		columns:     colsCopy,
		encodedKeys: encodedKeys,
		root:        root,
	}, nil
}

// Columns returns a copy of the projector's deterministic sorted output columns.
func (p *Projector) Columns() []string {
	out := make([]string, len(p.columns))
	copy(out, p.columns)
	return out
}

// ProjectValues extracts projected column values from encoded JSON in a single pass.
func (p *Projector) ProjectValues(encoded []byte) ([]any, error) {
	var stackSlots [stackSlotLimit]capturedValue
	var slots []capturedValue
	if len(p.columns) <= stackSlotLimit {
		slots = stackSlots[:len(p.columns)]
	} else {
		slots = make([]capturedValue, len(p.columns))
	}

	sc := jsonScanner{
		data:  encoded,
		slots: slots,
	}
	if err := sc.scanRoot(p.root); err != nil {
		return nil, err
	}
	return decodeValues(encoded, slots)
}

// ProjectEncoded extracts projected column key-value pairs into compact JSON with a trailing newline.
func (p *Projector) ProjectEncoded(encoded []byte) ([]byte, error) {
	var stackSlots [stackSlotLimit]capturedValue
	var slots []capturedValue
	if len(p.columns) <= stackSlotLimit {
		slots = stackSlots[:len(p.columns)]
	} else {
		slots = make([]capturedValue, len(p.columns))
	}

	sc := jsonScanner{
		data:  encoded,
		slots: slots,
	}
	if err := sc.scanRoot(p.root); err != nil {
		return nil, err
	}
	return encodeValues(encoded, p.encodedKeys, slots)
}

const projectorCacheSize = 16

type cachedProjector struct {
	columns []string
	paths   []string
	encoded bool
	proj    *Projector
}

var (
	projectorCache      [projectorCacheSize]atomic.Pointer[cachedProjector]
	projectorCacheClock atomic.Uint32
)

func (c *cachedProjector) matches(schema map[string]string, columns []string, encoded bool) bool {
	if c == nil || c.encoded != encoded || len(c.columns) != len(columns) {
		return false
	}
	for i, col := range columns {
		if c.columns[i] != col || c.paths[i] != schema[col] {
			return false
		}
	}
	return true
}

func getOrCompileProjector(schema map[string]string, columns []string, encoded bool) (*Projector, error) {
	for i := range projectorCache {
		if entry := projectorCache[i].Load(); entry.matches(schema, columns, encoded) {
			return entry.proj, nil
		}
	}

	compileCols := columns
	if encoded {
		// Match legacy ProjectEncoded: deduplicate and sort column keys like json.Marshal(map[string]any).
		seen := make(map[string]struct{}, len(columns))
		compileCols = make([]string, 0, len(columns))
		for _, col := range columns {
			if _, ok := seen[col]; ok {
				continue
			}
			seen[col] = struct{}{}
			compileCols = append(compileCols, col)
		}
		sort.Strings(compileCols)
	}

	proj, err := newProjectorWithColumns(schema, compileCols, false)
	if err != nil {
		return nil, err
	}

	colsSnap := make([]string, len(columns))
	pathsSnap := make([]string, len(columns))
	for i, col := range columns {
		colsSnap[i] = col
		pathsSnap[i] = schema[col]
	}
	entry := &cachedProjector{
		columns: colsSnap,
		paths:   pathsSnap,
		encoded: encoded,
		proj:    proj,
	}
	idx := (projectorCacheClock.Add(1) - 1) % projectorCacheSize
	projectorCache[idx].Store(entry)
	return proj, nil
}

// ProjectValues projects column values from encoded JSON using schema map.
func ProjectValues(encoded []byte, schema map[string]string, columns []string) ([]any, error) {
	p, err := getOrCompileProjector(schema, columns, false)
	if err != nil {
		return nil, err
	}
	return p.ProjectValues(encoded)
}

// ProjectEncoded projects encoded JSON into a new JSON object using schema map.
func ProjectEncoded(encoded []byte, schema map[string]string, columns []string) ([]byte, error) {
	p, err := getOrCompileProjector(schema, columns, true)
	if err != nil {
		return nil, err
	}
	return p.ProjectEncoded(encoded)
}
