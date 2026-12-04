package zap

import (
	"bytes"
	"context"
	"encoding"
	"encoding/json"
	"math"
	"reflect"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/astraive/loza/sdks/go"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// AdapterCore wraps a zapcore.Core and mirrors entries into loza.
type AdapterCore struct {
	zapcore.Core
}

// Core wraps a base zap core with loza mirroring.
func Core(base zapcore.Core) *AdapterCore {
	if adapter, ok := base.(*AdapterCore); ok {
		return adapter
	}
	return &AdapterCore{Core: &mirrorCore{base: base}}
}

// Deprecated: use Core.
func NewCore(base zapcore.Core) *AdapterCore { return Core(base) }

// With derives a new AdapterCore so loggers created with Logger.With keep
// mirroring into loza. Without this override the embedded core's With would
// return a bare clone and drop the adapter.
func (c *AdapterCore) With(fields []zapcore.Field) zapcore.Core {
	base, ok := c.Core.(*mirrorCore)
	if !ok {
		base = &mirrorCore{base: c.Core}
	}
	return &AdapterCore{Core: base.With(fields)}
}

// mirrorCore keeps bound fields out of AdapterCore's public one-field shape.
type mirrorCore struct {
	base   zapcore.Core
	fields []zapcore.Field
}

func (c *mirrorCore) Enabled(level zapcore.Level) bool {
	return c.base.Enabled(level)
}

func (c *mirrorCore) With(fields []zapcore.Field) zapcore.Core {
	snapshot := snapshotFields(fields)
	fieldsWithBound := make([]zapcore.Field, 0, len(c.fields)+len(snapshot))
	fieldsWithBound = append(fieldsWithBound, c.fields...)
	fieldsWithBound = append(fieldsWithBound, snapshot...)
	return &mirrorCore{base: c.base.With(fields), fields: fieldsWithBound}
}

func (c *mirrorCore) Check(ent zapcore.Entry, ce *zapcore.CheckedEntry) *zapcore.CheckedEntry {
	return c.base.Check(ent, ce)
}

func (c *mirrorCore) Write(ent zapcore.Entry, fields []zapcore.Field) error {
	return c.base.Write(ent, fields)
}

func (c *mirrorCore) Sync() error {
	return c.base.Sync()
}

// boundFields returns the fields retained by the private wrapper, if present.
func (c *AdapterCore) boundFields() []zapcore.Field {
	if base, ok := c.Core.(*mirrorCore); ok {
		return base.fields
	}
	return nil
}

// orderedObjectEncoder records output key write order while delegating values
// to Zap's map encoder.
type encoderOperation struct {
	namespace bool
	key       string
	path      []string
}

type orderedObjectEncoder struct {
	zapcore.ObjectEncoder
	keys       []string
	namespaces []string
	operations []encoderOperation
}

func (e *orderedObjectEncoder) record(key string) {
	root := key
	if len(e.namespaces) > 0 {
		root = e.namespaces[0]
	}
	if root == "" {
		return
	}
	for i, previous := range e.keys {
		if previous == root {
			e.keys = append(e.keys[:i], e.keys[i+1:]...)
			break
		}
	}
	e.keys = append(e.keys, root)
	for i := range e.operations {
		op := e.operations[i]
		if !op.namespace && op.key == key && equalStrings(op.path, e.namespaces) {
			e.operations = append(e.operations[:i], e.operations[i+1:]...)
			break
		}
	}
	e.operations = append(e.operations, encoderOperation{
		key:  key,
		path: append([]string(nil), e.namespaces...),
	})
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func (e *orderedObjectEncoder) AddArray(key string, value zapcore.ArrayMarshaler) error {
	e.record(key)
	err := e.ObjectEncoder.AddArray(key, value)
	if err != nil {
		e.record(key + "Error")
	}
	return err
}
func (e *orderedObjectEncoder) AddObject(key string, value zapcore.ObjectMarshaler) error {
	if key == "" {
		return value.MarshalLogObject(e)
	}
	e.record(key)
	err := e.ObjectEncoder.AddObject(key, value)
	if err != nil {
		e.record(key + "Error")
	}
	return err
}
func (e *orderedObjectEncoder) AddBinary(key string, value []byte) {
	e.record(key)
	e.ObjectEncoder.AddBinary(key, value)
}
func (e *orderedObjectEncoder) AddByteString(key string, value []byte) {
	e.record(key)
	e.ObjectEncoder.AddByteString(key, value)
}
func (e *orderedObjectEncoder) AddBool(key string, value bool) {
	e.record(key)
	e.ObjectEncoder.AddBool(key, value)
}
func (e *orderedObjectEncoder) AddComplex128(key string, value complex128) {
	e.record(key)
	e.ObjectEncoder.AddComplex128(key, value)
}
func (e *orderedObjectEncoder) AddComplex64(key string, value complex64) {
	e.record(key)
	e.ObjectEncoder.AddComplex64(key, value)
}
func (e *orderedObjectEncoder) AddDuration(key string, value time.Duration) {
	e.record(key)
	e.ObjectEncoder.AddDuration(key, value)
}
func (e *orderedObjectEncoder) AddFloat64(key string, value float64) {
	e.record(key)
	e.ObjectEncoder.AddFloat64(key, value)
}
func (e *orderedObjectEncoder) AddFloat32(key string, value float32) {
	e.record(key)
	e.ObjectEncoder.AddFloat32(key, value)
}
func (e *orderedObjectEncoder) AddInt(key string, value int) {
	e.record(key)
	e.ObjectEncoder.AddInt(key, value)
}
func (e *orderedObjectEncoder) AddInt64(key string, value int64) {
	e.record(key)
	e.ObjectEncoder.AddInt64(key, value)
}
func (e *orderedObjectEncoder) AddInt32(key string, value int32) {
	e.record(key)
	e.ObjectEncoder.AddInt32(key, value)
}
func (e *orderedObjectEncoder) AddInt16(key string, value int16) {
	e.record(key)
	e.ObjectEncoder.AddInt16(key, value)
}
func (e *orderedObjectEncoder) AddInt8(key string, value int8) {
	e.record(key)
	e.ObjectEncoder.AddInt8(key, value)
}
func (e *orderedObjectEncoder) AddString(key, value string) {
	e.record(key)
	e.ObjectEncoder.AddString(key, value)
}
func (e *orderedObjectEncoder) AddTime(key string, value time.Time) {
	e.record(key)
	e.ObjectEncoder.AddTime(key, value)
}
func (e *orderedObjectEncoder) AddUint(key string, value uint) {
	e.record(key)
	e.ObjectEncoder.AddUint(key, value)
}
func (e *orderedObjectEncoder) AddUint64(key string, value uint64) {
	e.record(key)
	e.ObjectEncoder.AddUint64(key, value)
}
func (e *orderedObjectEncoder) AddUint32(key string, value uint32) {
	e.record(key)
	e.ObjectEncoder.AddUint32(key, value)
}
func (e *orderedObjectEncoder) AddUint16(key string, value uint16) {
	e.record(key)
	e.ObjectEncoder.AddUint16(key, value)
}
func (e *orderedObjectEncoder) AddUint8(key string, value uint8) {
	e.record(key)
	e.ObjectEncoder.AddUint8(key, value)
}
func (e *orderedObjectEncoder) AddUintptr(key string, value uintptr) {
	e.record(key)
	e.ObjectEncoder.AddUintptr(key, value)
}
func (e *orderedObjectEncoder) AddReflected(key string, value interface{}) error {
	encoded, err := json.Marshal(value)
	if err != nil {
		return err
	}
	decoded, err := decodeJSONSnapshot(encoded)
	if err != nil {
		return err
	}
	e.record(key)
	return e.ObjectEncoder.AddReflected(key, decoded)
}
func (e *orderedObjectEncoder) OpenNamespace(key string) {
	e.namespaces = append(e.namespaces, key)
	e.operations = append(e.operations, encoderOperation{namespace: true, key: key})
	e.ObjectEncoder.OpenNamespace(key)
}

// snapshotFields eagerly encodes mutable field values so later mutation
// cannot change bound values that the wrapped core has already encoded.
func snapshotFields(fields []zapcore.Field) []zapcore.Field {
	if len(fields) == 0 {
		return nil
	}
	snapshot := make([]zapcore.Field, 0, len(fields))
	for _, f := range fields {
		switch f.Type {
		case zapcore.ObjectMarshalerType, zapcore.InlineMarshalerType,
			zapcore.ArrayMarshalerType, zapcore.BinaryType, zapcore.ByteStringType,
			zapcore.StringerType, zapcore.ErrorType, zapcore.ReflectType:
		default:
			snapshot = append(snapshot, f)
			continue
		}
		if f.Type == zapcore.ReflectType {
			encoded, err := json.Marshal(f.Interface)
			if err != nil {
				snapshot = append(snapshot, zap.String(f.Key+"Error", err.Error()))
				continue
			}
			value, err := decodeJSONSnapshot(encoded)
			if err != nil {
				snapshot = append(snapshot, f)
				continue
			}
			snapshot = append(snapshot, snapshotZapField(f.Key, value))
			continue
		}
		enc := zapcore.NewMapObjectEncoder()
		ordered := &orderedObjectEncoder{ObjectEncoder: enc}
		f.AddTo(ordered)
		if f.Type == zapcore.InlineMarshalerType {
			for _, op := range ordered.operations {
				if op.namespace {
					snapshot = append(snapshot, zap.Namespace(op.key))
					continue
				}
				if value, ok := encoderValue(enc.Fields, op.path, op.key); ok {
					_, explicitError := encoderValue(enc.Fields, op.path, op.key+"Error")
					snapshot = append(snapshot, snapshotBoundFields(op.key, value, explicitError)...)
				}
			}
		} else {
			for _, key := range ordered.keys {
				_, explicitError := enc.Fields[key+"Error"]
				snapshot = append(snapshot, snapshotBoundFields(key, enc.Fields[key], explicitError)...)
			}
		}
	}
	return snapshot
}

func snapshotZapField(key string, value any) zapcore.Field {
	if number, ok := value.(json.Number); ok {
		return zap.Reflect(key, json.RawMessage([]byte(number)))
	}
	if raw, ok := value.(json.RawMessage); ok {
		return zap.Reflect(key, raw)
	}
	return zap.Any(key, value)
}

func snapshotBoundFields(key string, value any, explicitError bool) []zapcore.Field {
	if !hasNestedJSONMarshaler(reflect.ValueOf(value), make(map[cloneVisit]bool)) {
		return []zapcore.Field{snapshotZapField(key, cloneZapValue(value))}
	}
	encoded, err := json.Marshal(value)
	if err == nil {
		frozen, decodeErr := decodeJSONSnapshot(encoded)
		if decodeErr == nil {
			return []zapcore.Field{snapshotZapField(key, frozen)}
		}
		err = decodeErr
	}
	partial, _ := snapshotPartialJSON(reflect.ValueOf(value), make(map[cloneVisit]bool))
	fields := []zapcore.Field{snapshotZapField(key, partial)}
	if !explicitError {
		fields = append(fields, zap.String(key+"Error", err.Error()))
	}
	return fields
}

func snapshotPartialJSON(value reflect.Value, seen map[cloneVisit]bool) (any, bool) {
	if !value.IsValid() {
		return nil, true
	}
	if value.CanInterface() {
		v := value.Interface()
		if _, ok := v.(json.Marshaler); ok {
			encoded, err := json.Marshal(v)
			if err != nil {
				return nil, false
			}
			frozen, err := decodeJSONSnapshot(encoded)
			return frozen, err == nil
		}
	}
	if value.CanAddr() && value.Addr().CanInterface() {
		if _, ok := value.Addr().Interface().(json.Marshaler); ok {
			encoded, err := json.Marshal(value.Addr().Interface())
			if err != nil {
				return nil, false
			}
			frozen, err := decodeJSONSnapshot(encoded)
			return frozen, err == nil
		}
	}
	switch value.Kind() {
	case reflect.Interface:
		if value.IsNil() {
			return nil, true
		}
		return snapshotPartialJSON(value.Elem(), seen)
	case reflect.Pointer:
		if value.IsNil() {
			return nil, true
		}
		visit := cloneVisit{typ: value.Type(), kind: value.Kind(), ptr: value.Pointer()}
		if seen[visit] {
			return nil, false
		}
		seen[visit] = true
		result, ok := snapshotPartialJSON(value.Elem(), seen)
		delete(seen, visit)
		return result, ok
	case reflect.Map:
		if value.IsNil() {
			return nil, true
		}
		visit := cloneVisit{typ: value.Type(), kind: value.Kind(), ptr: value.Pointer()}
		if seen[visit] {
			return nil, false
		}
		seen[visit] = true
		result := make(map[string]any, value.Len())
		iter := value.MapRange()
		for iter.Next() {
			key, ok := snapshotJSONMapKey(iter.Key())
			if !ok {
				continue
			}
			child, ok := snapshotPartialJSON(iter.Value(), seen)
			if ok {
				result[key] = child
			}
		}
		delete(seen, visit)
		return result, true
	case reflect.Slice:
		if value.IsNil() {
			return nil, true
		}
		if value.Type().Elem().Kind() == reflect.Uint8 {
			encoded, err := json.Marshal(value.Interface())
			if err != nil {
				return nil, false
			}
			decoded, err := decodeJSONSnapshot(encoded)
			return decoded, err == nil
		}
		visit := cloneVisit{typ: value.Type(), kind: value.Kind(), ptr: value.Pointer()}
		if seen[visit] {
			return nil, false
		}
		seen[visit] = true
		result := make([]any, value.Len())
		for i := range value.Len() {
			child, ok := snapshotPartialJSON(value.Index(i), seen)
			if ok {
				result[i] = child
			}
		}
		delete(seen, visit)
		return result, true
	case reflect.Array:
		result := make([]any, value.Len())
		for i := range value.Len() {
			child, ok := snapshotPartialJSON(value.Index(i), seen)
			if ok {
				result[i] = child
			}
		}
		return result, true
	case reflect.Struct:
		return snapshotPartialStruct(value, seen)
	default:
		switch value.Kind() {
		case reflect.Chan, reflect.Func, reflect.Complex64, reflect.Complex128, reflect.UnsafePointer:
			return nil, false
		case reflect.Float32, reflect.Float64:
			number := value.Float()
			if math.IsNaN(number) || math.IsInf(number, 0) {
				return nil, false
			}
		}
		if !value.CanInterface() {
			return nil, false
		}
		return cloneZapValue(value.Interface()), true
	}
}

type partialJSONField struct {
	value     reflect.Value
	depth     int
	tagged    bool
	omitEmpty bool
	omitZero  bool
	quote     bool
}

func snapshotPartialStruct(value reflect.Value, seen map[cloneVisit]bool) (any, bool) {
	fields := make(map[string][]partialJSONField, value.NumField())
	collectPartialJSONFields(value, 0, make(map[reflect.Type]bool), fields)

	result := make(map[string]any, len(fields))
	for name, candidates := range fields {
		depth := candidates[0].depth
		for _, candidate := range candidates[1:] {
			if candidate.depth < depth {
				depth = candidate.depth
			}
		}

		var selected partialJSONField
		count, taggedCount := 0, 0
		for _, candidate := range candidates {
			if candidate.depth != depth {
				continue
			}
			count++
			if candidate.tagged {
				selected = candidate
				taggedCount++
			} else if count == 1 {
				selected = candidate
			}
		}
		if count > 1 && taggedCount != 1 {
			continue
		}
		if (selected.omitEmpty && isEmptyJSONField(selected.value)) ||
			(selected.omitZero && isZeroJSONField(selected.value)) {
			continue
		}
		child, ok := snapshotPartialJSON(selected.value, seen)
		if !ok {
			continue
		}
		if selected.quote && !hasJSONMarshaler(selected.value) &&
			isJSONQuotedKind(selected.value.Kind()) && selected.value.CanInterface() {
			encoded, err := json.Marshal(selected.value.Interface())
			if err == nil {
				child = string(encoded)
			}
		}
		result[name] = child
	}
	return result, true
}

func collectPartialJSONFields(value reflect.Value, depth int, stack map[reflect.Type]bool, fields map[string][]partialJSONField) {
	if value.Kind() == reflect.Pointer {
		if value.IsNil() {
			return
		}
		value = value.Elem()
	}
	if value.Kind() != reflect.Struct || stack[value.Type()] {
		return
	}
	stack[value.Type()] = true
	defer delete(stack, value.Type())

	for i := 0; i < value.NumField(); i++ {
		field := value.Type().Field(i)
		jsonTag := field.Tag.Get("json")
		if jsonTag == "-" {
			continue
		}
		name, options, _ := strings.Cut(jsonTag, ",")
		tagged := name != ""
		if !isValidJSONTagName(name) {
			name = ""
			tagged = false
		}
		fieldValue := value.Field(i)

		if field.Anonymous && name == "" {
			embedded := fieldValue
			if embedded.Kind() == reflect.Pointer {
				if embedded.IsNil() {
					continue
				}
				embedded = embedded.Elem()
			}
			if embedded.Kind() == reflect.Struct {
				collectPartialJSONFields(embedded, depth+1, stack, fields)
				continue
			}
		}
		if field.PkgPath != "" {
			continue
		}

		if name == "" {
			name = field.Name
		}
		candidate := partialJSONField{
			value:  fieldValue,
			depth:  depth,
			tagged: tagged,
		}
		for _, option := range strings.Split(options, ",") {
			switch option {
			case "omitempty":
				candidate.omitEmpty = true
			case "omitzero":
				candidate.omitZero = true
			case "string":
				candidate.quote = true
			}
		}
		fields[name] = append(fields[name], candidate)
	}
}

func isValidJSONTagName(name string) bool {
	for _, char := range name {
		if unicode.IsLetter(char) || unicode.IsDigit(char) ||
			strings.ContainsRune("!#$%&()*+-./:;<=>?@[]^_{|}~ ", char) {
			continue
		}
		return false
	}
	return name != ""
}

func snapshotJSONMapKey(value reflect.Value) (string, bool) {
	if !value.IsValid() || !value.CanInterface() {
		return "", false
	}
	if value.Kind() == reflect.String {
		return value.String(), true
	}
	if key, ok := value.Interface().(encoding.TextMarshaler); ok {
		encoded, err := key.MarshalText()
		return string(encoded), err == nil
	}
	switch value.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return strconv.FormatInt(value.Int(), 10), true
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return strconv.FormatUint(value.Uint(), 10), true
	default:
		encoded, err := json.Marshal(value.Interface())
		if err != nil {
			return "", false
		}
		var key string
		if err := json.Unmarshal(encoded, &key); err != nil {
			return "", false
		}
		return key, true
	}
}

func hasJSONMarshaler(value reflect.Value) bool {
	if !value.IsValid() {
		return false
	}
	if value.CanInterface() {
		encoder := value.Interface()
		if _, ok := encoder.(json.Marshaler); ok {
			return true
		}
		if _, ok := encoder.(encoding.TextMarshaler); ok {
			return true
		}
	}
	if value.CanAddr() && value.Addr().CanInterface() {
		encoder := value.Addr().Interface()
		if _, ok := encoder.(json.Marshaler); ok {
			return true
		}
		_, ok := encoder.(encoding.TextMarshaler)
		return ok
	}
	return false
}

func isEmptyJSONField(value reflect.Value) bool {
	switch value.Kind() {
	case reflect.Array, reflect.Map, reflect.Slice, reflect.String:
		return value.Len() == 0
	case reflect.Bool,
		reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr,
		reflect.Float32, reflect.Float64, reflect.Interface, reflect.Pointer:
		return value.IsZero()
	default:
		return false
	}
}

type jsonIsZeroer interface {
	IsZero() bool
}

func isZeroJSONField(value reflect.Value) bool {
	zeroerType := reflect.TypeOf((*jsonIsZeroer)(nil)).Elem()
	switch value.Kind() {
	case reflect.Interface:
		if value.IsNil() {
			return true
		}
		if value.Type().Implements(zeroerType) {
			dynamic := value.Elem()
			if dynamic.Kind() == reflect.Pointer && dynamic.IsNil() {
				return true
			}
			return value.Interface().(jsonIsZeroer).IsZero()
		}
		return value.IsZero()
	case reflect.Pointer:
		if value.IsNil() {
			return true
		}
		if value.Type().Implements(zeroerType) {
			return value.Interface().(jsonIsZeroer).IsZero()
		}
	default:
		if value.Type().Implements(zeroerType) {
			return value.Interface().(jsonIsZeroer).IsZero()
		}
		if reflect.PointerTo(value.Type()).Implements(zeroerType) {
			copy := reflect.New(value.Type())
			copy.Elem().Set(value)
			return copy.Interface().(jsonIsZeroer).IsZero()
		}
	}
	return value.IsZero()
}

func isJSONQuotedKind(kind reflect.Kind) bool {
	switch kind {
	case reflect.Bool,
		reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr,
		reflect.Float32, reflect.Float64, reflect.String:
		return true
	default:
		return false
	}
}

func encoderValue(fields map[string]interface{}, path []string, key string) (any, bool) {
	current := fields
	for _, namespace := range path {
		value, ok := current[namespace]
		if !ok {
			return nil, false
		}
		current, ok = value.(map[string]interface{})
		if !ok {
			return nil, false
		}
	}
	value, ok := current[key]
	return value, ok
}

type cloneVisit struct {
	typ      reflect.Type
	kind     reflect.Kind
	ptr      uintptr
	length   int
	capacity int
}

func cloneZapValue(value any) any {
	if value == nil {
		return nil
	}
	if frozen, ok := snapshotJSONMarshaler(value); ok {
		return frozen
	}
	if hasNestedJSONMarshaler(reflect.ValueOf(value), make(map[cloneVisit]bool)) {
		if frozen, ok := snapshotJSONValue(value); ok {
			return frozen
		}
	}
	cloned := cloneZapReflect(reflect.ValueOf(value), make(map[cloneVisit]reflect.Value))
	return cloned.Interface()
}

func snapshotJSONMarshaler(value any) (any, bool) {
	switch value.(type) {
	case time.Time, json.RawMessage:
		return nil, false
	}
	marshaler, ok := value.(json.Marshaler)
	if !ok {
		return nil, false
	}
	return snapshotJSONValue(marshaler)
}

func snapshotJSONValue(value any) (any, bool) {
	encoded, err := json.Marshal(value)
	if err != nil {
		return nil, false
	}
	decoded, err := decodeJSONSnapshot(encoded)
	return decoded, err == nil
}

func decodeJSONSnapshot(encoded []byte) (any, error) {
	decoder := json.NewDecoder(bytes.NewReader(encoded))
	decoder.UseNumber()
	var decoded any
	if err := decoder.Decode(&decoded); err != nil {
		return nil, err
	}
	return normalizeJSONNumbers(decoded), nil
}

func normalizeJSONNumbers(value any) any {
	switch v := value.(type) {
	case json.Number:
		if strings.ContainsAny(string(v), ".eE") {
			return v
		}
		if integer, err := strconv.ParseUint(string(v), 10, 64); err == nil {
			if integer <= 1<<53 {
				return float64(integer)
			}
			return integer
		}
		if integer, err := v.Int64(); err == nil {
			if integer >= -(1<<53) && integer <= 1<<53 {
				return float64(integer)
			}
			return integer
		}
		return v
	case []any:
		for i := range v {
			v[i] = normalizeJSONNumbers(v[i])
		}
		return v
	case map[string]any:
		for key := range v {
			v[key] = normalizeJSONNumbers(v[key])
		}
		return v
	default:
		return value
	}
}

func hasNestedJSONMarshaler(value reflect.Value, seen map[cloneVisit]bool) bool {
	if !value.IsValid() {
		return false
	}
	if value.CanInterface() {
		switch value.Interface().(type) {
		case time.Time, json.RawMessage:
		default:
			if _, ok := value.Interface().(json.Marshaler); ok {
				return true
			}
		}
	}
	if value.CanAddr() && value.Addr().CanInterface() &&
		value.Type() != reflect.TypeOf(time.Time{}) &&
		value.Type() != reflect.TypeOf(json.RawMessage(nil)) {
		if _, ok := value.Addr().Interface().(json.Marshaler); ok {
			return true
		}
	}
	switch value.Kind() {
	case reflect.Interface:
		return !value.IsNil() && hasNestedJSONMarshaler(value.Elem(), seen)
	case reflect.Pointer:
		if value.IsNil() {
			return false
		}
		visit := cloneVisit{typ: value.Type(), kind: value.Kind(), ptr: value.Pointer()}
		if seen[visit] {
			return false
		}
		seen[visit] = true
		return hasNestedJSONMarshaler(value.Elem(), seen)
	case reflect.Map:
		if value.IsNil() {
			return false
		}
		visit := cloneVisit{typ: value.Type(), kind: value.Kind(), ptr: value.Pointer()}
		if seen[visit] {
			return false
		}
		seen[visit] = true
		iter := value.MapRange()
		for iter.Next() {
			if hasNestedJSONMarshaler(iter.Value(), seen) {
				return true
			}
		}
	case reflect.Slice:
		if value.IsNil() {
			return false
		}
		visit := cloneVisit{typ: value.Type(), kind: value.Kind(), ptr: value.Pointer(), length: value.Len(), capacity: value.Cap()}
		if seen[visit] {
			return false
		}
		seen[visit] = true
		for i := range value.Len() {
			if hasNestedJSONMarshaler(value.Index(i), seen) {
				return true
			}
		}
	case reflect.Array:
		for i := range value.Len() {
			if hasNestedJSONMarshaler(value.Index(i), seen) {
				return true
			}
		}
	case reflect.Struct:
		if value.Type() == reflect.TypeOf(time.Time{}) {
			return false
		}
		for i := range value.NumField() {
			if value.Type().Field(i).PkgPath == "" && hasNestedJSONMarshaler(value.Field(i), seen) {
				return true
			}
		}
	}
	return false
}

func cloneZapReflect(value reflect.Value, seen map[cloneVisit]reflect.Value) reflect.Value {
	if !value.IsValid() {
		return value
	}
	switch value.Kind() {
	case reflect.Interface:
		if value.IsNil() {
			return reflect.Zero(value.Type())
		}
		elem := value.Elem()
		var cloned reflect.Value
		if elem.CanInterface() {
			if frozen, ok := snapshotJSONMarshaler(elem.Interface()); ok {
				candidate := reflect.ValueOf(frozen)
				if candidate.Type().AssignableTo(value.Type()) || candidate.Type().Implements(value.Type()) {
					cloned = candidate
				}
			}
		}
		if !cloned.IsValid() {
			cloned = cloneZapReflect(elem, seen)
		}
		result := reflect.New(value.Type()).Elem()
		result.Set(cloned)
		return result
	case reflect.Map:
		if value.IsNil() {
			return reflect.Zero(value.Type())
		}
		visit := cloneVisit{typ: value.Type(), kind: value.Kind(), ptr: value.Pointer()}
		if result, ok := seen[visit]; ok {
			return result
		}
		result := reflect.MakeMapWithSize(value.Type(), value.Len())
		seen[visit] = result
		iter := value.MapRange()
		for iter.Next() {
			result.SetMapIndex(iter.Key(), cloneZapReflect(iter.Value(), seen))
		}
		return result
	case reflect.Slice:
		if value.IsNil() {
			return reflect.Zero(value.Type())
		}
		result := reflect.MakeSlice(value.Type(), value.Len(), value.Len())
		if value.Len() == 0 {
			return result
		}
		visit := cloneVisit{typ: value.Type(), kind: value.Kind(), ptr: value.Pointer(), length: value.Len(), capacity: value.Cap()}
		if previous, ok := seen[visit]; ok {
			return previous
		}
		seen[visit] = result
		for i := 0; i < value.Len(); i++ {
			result.Index(i).Set(cloneZapReflect(value.Index(i), seen))
		}
		return result
	case reflect.Array:
		result := reflect.New(value.Type()).Elem()
		for i := 0; i < value.Len(); i++ {
			result.Index(i).Set(cloneZapReflect(value.Index(i), seen))
		}
		return result
	case reflect.Pointer:
		if value.IsNil() {
			return reflect.Zero(value.Type())
		}
		visit := cloneVisit{typ: value.Type(), kind: value.Kind(), ptr: value.Pointer()}
		if result, ok := seen[visit]; ok {
			return result
		}
		result := reflect.New(value.Type().Elem())
		seen[visit] = result
		result.Elem().Set(cloneZapReflect(value.Elem(), seen))
		return result
	case reflect.Struct:
		if value.Type() == reflect.TypeOf(time.Time{}) {
			return value
		}
		result := reflect.New(value.Type()).Elem()
		result.Set(value)
		for i := 0; i < value.NumField(); i++ {
			if value.Type().Field(i).PkgPath == "" && result.Field(i).CanSet() {
				result.Field(i).Set(cloneZapReflect(value.Field(i), seen))
			}
		}
		return result
	default:
		return value
	}
}

// Check asks the wrapped core to check an empty CheckedEntry so a rejection
// remains distinguishable when a Tee has already checked earlier cores. The
// admitted write is forwarded at this core's position in the outer CheckedEntry.
func (c *AdapterCore) Check(ent zapcore.Entry, ce *zapcore.CheckedEntry) *zapcore.CheckedEntry {
	checked := c.Core.Check(ent, nil)
	if checked == nil {
		return ce
	}
	checked.Before(ent, func(ent zapcore.Entry, fields []zapcore.Field) (zapcore.Entry, []zapcore.Field) {
		c.mirror(ent, fields)
		return ent, fields
	})
	if ce == nil {
		return checked
	}
	forwarder := &checkedEntryCore{Core: c, checked: checked}
	outer := ce.AddCore(ent, forwarder)
	forwarder.outer = outer
	return outer
}

// checkedEntryCore forwards an admitted CheckedEntry when the outer entry
// reaches AdapterCore's position in a Tee. This keeps the wrapped core's own
// hooks and write while preserving cores checked before and after the adapter.
type checkedEntryCore struct {
	zapcore.Core
	checked *zapcore.CheckedEntry
	outer   *zapcore.CheckedEntry
}

func (c *checkedEntryCore) Write(ent zapcore.Entry, fields []zapcore.Field) error {
	c.checked.Entry = ent
	c.checked.ErrorOutput = c.outer.ErrorOutput
	c.checked.Write(fields...)
	return nil
}

// Write forwards to the wrapped core and emits to loza.
func (c *AdapterCore) Write(ent zapcore.Entry, fields []zapcore.Field) error {
	c.mirror(ent, fields)
	return c.Core.Write(ent, fields)
}

func (c *AdapterCore) mirror(ent zapcore.Entry, fields []zapcore.Field) {
	boundFields := c.boundFields()
	var attrs []loza.Attr
	switch {
	case len(boundFields) == 0:
		attrs = fieldsToAttrs(fields)
	case len(fields) == 0:
		attrs = fieldsToAttrs(boundFields)
	default:
		allFields := make([]zapcore.Field, 0, len(boundFields)+len(fields))
		allFields = append(allFields, boundFields...)
		allFields = append(allFields, fields...)
		attrs = fieldsToAttrs(allFields)
	}
	if ent.Caller.Defined {
		attrs = append(attrs, loza.String("caller", ent.Caller.TrimmedPath()))
	}
	if ent.Stack != "" {
		attrs = append(attrs, loza.String("stack", ent.Stack))
	}

	ctx := context.Background()
	switch ent.Level {
	case zapcore.DebugLevel:
		loza.DebugContext(ctx, ent.Message, "zap.event", attrs...)
	case zapcore.InfoLevel:
		loza.InfoContext(ctx, ent.Message, "zap.event", attrs...)
	case zapcore.WarnLevel:
		loza.WarnContext(ctx, ent.Message, "zap.event", attrs...)
	default:
		loza.ErrorContext(ctx, ent.Message, nil, "zap.event", attrs...)
	}
}

// fieldsToAttrs translates zap structured fields into loza attributes so the
// mirror carries the same context as the wrapped core.
func fieldsToAttrs(fields []zapcore.Field) []loza.Attr {
	if len(fields) == 0 {
		return nil
	}
	enc := zapcore.NewMapObjectEncoder()
	ordered := &orderedObjectEncoder{ObjectEncoder: enc}
	for _, f := range fields {
		f.AddTo(ordered)
	}
	attrs := make([]loza.Attr, 0, len(ordered.operations))
	var seenPaths [][]string
	for i := len(ordered.operations) - 1; i >= 0; i-- {
		op := ordered.operations[i]
		if op.namespace {
			continue
		}
		name := op.key
		var path []string
		var value any
		if len(op.path) > 0 {
			name = op.path[0]
			path = []string{name}
			var ok bool
			value, ok = enc.Fields[name]
			if !ok {
				continue
			}
		} else {
			var ok bool
			value, ok = enc.Fields[op.key]
			if !ok {
				continue
			}
			for _, part := range strings.Split(op.key, ".") {
				if part != "" {
					path = append(path, part)
				}
			}
		}
		shadowed := false
		for _, previous := range seenPaths {
			if len(previous) <= len(path) && equalStrings(previous, path[:len(previous)]) {
				shadowed = true
				break
			}
		}
		if shadowed || len(path) == 0 {
			continue
		}
		seenPaths = append(seenPaths, path)
		attrs = append(attrs, valueToAttr(name, value))
		if reflect.ValueOf(value).Kind() == reflect.Map {
			attrs = appendMapLeaves(attrs, name, reflect.ValueOf(value), make(map[uintptr]bool))
		}
	}
	return attrs
}

func appendMapLeaves(attrs []loza.Attr, prefix string, value reflect.Value, seen map[uintptr]bool) []loza.Attr {
	if value.IsNil() || value.Type().Key().Kind() != reflect.String {
		return attrs
	}
	ptr := value.Pointer()
	if seen[ptr] {
		return attrs
	}
	seen[ptr] = true
	iter := value.MapRange()
	for iter.Next() {
		key := prefix + "." + iter.Key().String()
		child := iter.Value()
		if child.Kind() == reflect.Interface && !child.IsNil() {
			child = child.Elem()
		}
		if child.IsValid() && child.Kind() == reflect.Map {
			attrs = appendMapLeaves(attrs, key, child, seen)
		} else if child.IsValid() && child.CanInterface() {
			attrs = append(attrs, valueToAttr(key, child.Interface()))
		}
	}
	delete(seen, ptr)
	return attrs
}

// valueToAttr picks a typed loza constructor for a decoded zap field value,
// falling back to a slow-path JSON attr for complex/structured values.
func valueToAttr(key string, v any) loza.Attr {
	switch vv := v.(type) {
	case string:
		return loza.String(key, vv)
	case int:
		return loza.Int(key, vv)
	case int64:
		return loza.Int64(key, vv)
	case uint64:
		return loza.Uint64(key, vv)
	case float64:
		return loza.Float64(key, vv)
	case bool:
		return loza.Bool(key, vv)
	case time.Time:
		return loza.Time(key, vv)
	case time.Duration:
		return loza.Duration(key, vv)
	default:
		return loza.Any(key, v)
	}
}
