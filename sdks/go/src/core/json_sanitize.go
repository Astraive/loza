package core

import (
	"encoding/json"
	"math"
	"reflect"
	"strings"
)

var jsonMarshalerType = reflect.TypeOf((*json.Marshaler)(nil)).Elem()

// sanitizeJSONValue returns a JSON-marshalable representation of v in which
// any non-finite float32/float64 (NaN, +Inf, -Inf) — including inside nested
// maps, slices, arrays, pointers, and structs — is replaced with nil (JSON null).
// Values without non-finite floats are returned unchanged to avoid unnecessary
// allocations and preserve struct field ordering and custom marshalers.
func sanitizeJSONValue(v any) any {
	if v == nil {
		return nil
	}
	switch x := v.(type) {
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return nil
		}
		return x
	case float32:
		if math.IsNaN(float64(x)) || math.IsInf(float64(x), 0) {
			return nil
		}
		return x
	case string, bool, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, uintptr:
		return x
	case map[string]any:
		var out map[string]any
		for k, elem := range x {
			sanitized := sanitizeJSONValue(elem)
			if out == nil && isSanitizedDifferent(elem, sanitized) {
				out = make(map[string]any, len(x))
				for ck, cv := range x {
					if ck == k {
						break
					}
					out[ck] = cv
				}
			}
			if out != nil {
				out[k] = sanitized
			}
		}
		if out != nil {
			return out
		}
		return x
	case []any:
		var out []any
		for i, elem := range x {
			sanitized := sanitizeJSONValue(elem)
			if out == nil && isSanitizedDifferent(elem, sanitized) {
				out = make([]any, len(x))
				copy(out[:i], x[:i])
			}
			if out != nil {
				out[i] = sanitized
			}
		}
		if out != nil {
			return out
		}
		return x
	}

	rv := reflect.ValueOf(v)
	if !containsNonFiniteFloat(rv) {
		return v
	}
	return sanitizeReflectValue(rv)
}

func isSanitizedDifferent(orig, sanitized any) bool {
	if orig == nil && sanitized == nil {
		return false
	}
	if orig == nil || sanitized == nil {
		return true
	}
	ro := reflect.ValueOf(orig)
	rs := reflect.ValueOf(sanitized)
	if ro.Type() != rs.Type() {
		return true
	}
	switch ro.Kind() {
	case reflect.Map, reflect.Slice, reflect.Pointer:
		return ro.Pointer() != rs.Pointer()
	case reflect.Float32, reflect.Float64:
		return math.IsNaN(ro.Float()) || math.IsInf(ro.Float(), 0)
	default:
		if ro.Type().Comparable() {
			return orig != sanitized
		}
		return true
	}
}

func containsNonFiniteFloat(rv reflect.Value) bool {
	if !rv.IsValid() {
		return false
	}
	for rv.Kind() == reflect.Interface || rv.Kind() == reflect.Pointer {
		if rv.IsNil() {
			return false
		}
		if rv.Type().Implements(jsonMarshalerType) {
			return false
		}
		rv = rv.Elem()
	}
	if rv.Type().Implements(jsonMarshalerType) {
		return false
	}
	switch rv.Kind() {
	case reflect.Float32, reflect.Float64:
		f := rv.Float()
		return math.IsNaN(f) || math.IsInf(f, 0)
	case reflect.Slice, reflect.Array:
		for i := 0; i < rv.Len(); i++ {
			if containsNonFiniteFloat(rv.Index(i)) {
				return true
			}
		}
	case reflect.Map:
		iter := rv.MapRange()
		for iter.Next() {
			if containsNonFiniteFloat(iter.Value()) {
				return true
			}
		}
	case reflect.Struct:
		rt := rv.Type()
		for i := 0; i < rv.NumField(); i++ {
			sf := rt.Field(i)
			if sf.PkgPath != "" && !sf.Anonymous {
				continue
			}
			if containsNonFiniteFloat(rv.Field(i)) {
				return true
			}
		}
	}
	return false
}

func sanitizeReflectValue(rv reflect.Value) any {
	if !rv.IsValid() {
		return nil
	}
	for rv.Kind() == reflect.Interface || rv.Kind() == reflect.Pointer {
		if rv.IsNil() {
			return nil
		}
		if rv.Type().Implements(jsonMarshalerType) {
			return rv.Interface()
		}
		rv = rv.Elem()
	}
	if rv.Type().Implements(jsonMarshalerType) {
		return rv.Interface()
	}
	switch rv.Kind() {
	case reflect.Float32, reflect.Float64:
		f := rv.Float()
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return nil
		}
		return rv.Interface()
	case reflect.Slice:
		if rv.IsNil() {
			return nil
		}
		out := make([]any, rv.Len())
		for i := 0; i < rv.Len(); i++ {
			out[i] = sanitizeReflectValue(rv.Index(i))
		}
		return out
	case reflect.Array:
		out := make([]any, rv.Len())
		for i := 0; i < rv.Len(); i++ {
			out[i] = sanitizeReflectValue(rv.Index(i))
		}
		return out
	case reflect.Map:
		if rv.IsNil() {
			return nil
		}
		if rv.Type().Key().Kind() == reflect.String {
			out := make(map[string]any, rv.Len())
			iter := rv.MapRange()
			for iter.Next() {
				out[iter.Key().String()] = sanitizeReflectValue(iter.Value())
			}
			return out
		}
		return rv.Interface()
	case reflect.Struct:
		return sanitizeStructToMap(rv)
	default:
		return rv.Interface()
	}
}

func sanitizeStructToMap(rv reflect.Value) map[string]any {
	rt := rv.Type()
	out := make(map[string]any, rv.NumField())
	for i := 0; i < rv.NumField(); i++ {
		sf := rt.Field(i)
		if sf.PkgPath != "" {
			continue
		}
		name, omitEmpty, skip := parseJSONStructTag(sf)
		if skip {
			continue
		}
		fv := rv.Field(i)
		if omitEmpty && isZeroJSONValue(fv) {
			continue
		}
		out[name] = sanitizeReflectValue(fv)
	}
	return out
}

func parseJSONStructTag(sf reflect.StructField) (name string, omitEmpty bool, skip bool) {
	tag := sf.Tag.Get("json")
	if tag == "-" {
		return "", false, true
	}
	if tag == "" {
		return sf.Name, false, false
	}
	parts := strings.Split(tag, ",")
	name = parts[0]
	if name == "" {
		name = sf.Name
	}
	for _, opt := range parts[1:] {
		if opt == "omitempty" {
			omitEmpty = true
		}
	}
	return name, omitEmpty, false
}

func isZeroJSONValue(rv reflect.Value) bool {
	switch rv.Kind() {
	case reflect.Array, reflect.Map, reflect.Slice, reflect.String:
		return rv.Len() == 0
	case reflect.Bool:
		return !rv.Bool()
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return rv.Int() == 0
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return rv.Uint() == 0
	case reflect.Float32, reflect.Float64:
		f := rv.Float()
		return f == 0 && !math.IsNaN(f) && !math.IsInf(f, 0)
	case reflect.Interface, reflect.Pointer:
		return rv.IsNil()
	}
	return false
}
