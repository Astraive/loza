package zap

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math"
	"reflect"
	"testing"
	"time"

	loza "github.com/astraive/loza/sdks/go"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

func TestAdapterCoreWritesAllLevelsToWrappedCoreAndLoza(t *testing.T) {
	sink, store := loza.MemorySink()
	if err := loza.Configure(loza.Test().WithSink(sink)); err != nil {
		t.Fatalf("configure: %v", err)
	}
	t.Cleanup(func() { _ = loza.Shutdown(context.Background()) })
	var output bytes.Buffer
	base := zapcore.NewCore(zapcore.NewJSONEncoder(zap.NewProductionEncoderConfig()), zapcore.AddSync(&output), zapcore.DebugLevel)
	adapter := Core(base)
	if adapter == nil || NewCore(base) == nil {
		t.Fatal("Core constructor returned nil")
	}
	for _, level := range []zapcore.Level{zapcore.DebugLevel, zapcore.InfoLevel, zapcore.WarnLevel, zapcore.ErrorLevel} {
		ent := zapcore.Entry{Level: level, Message: "zap message", Time: time.Unix(1, 0)}
		if err := adapter.Write(ent, []zapcore.Field{zap.String("key", "value")}); err != nil {
			t.Fatalf("Write %v: %v", level, err)
		}
	}
	if output.Len() == 0 {
		t.Fatal("wrapped core received no output")
	}
	if err := loza.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if store.Len() != 4 {
		t.Fatalf("loza events = %d, want 4", store.Len())
	}
}

// configureMirroringTest sets up an isolated loza sink and a zap logger backed
// by AdapterCore. The returned buffer captures what the wrapped core writes.
func configureMirroringTest(t *testing.T) (*zap.Logger, *loza.MemorySinkStore, *bytes.Buffer) {
	t.Helper()
	sink, store := loza.MemorySink()
	if err := loza.Configure(loza.Test().WithSink(sink)); err != nil {
		t.Fatalf("configure: %v", err)
	}
	t.Cleanup(func() { _ = loza.Shutdown(context.Background()) })
	var output bytes.Buffer
	base := zapcore.NewCore(zapcore.NewJSONEncoder(zap.NewProductionEncoderConfig()), zapcore.AddSync(&output), zapcore.DebugLevel)
	return zap.New(Core(base)), store, &output
}

// Regression: logging through zap.New(adapter) must mirror into loza and use
// the wrapped core's Check admission. Calling adapter.Write directly would not
// exercise the CheckedEntry path used by zap.Logger.
func TestAdapterCoreMirrorsLogsThroughZapLogger(t *testing.T) {
	logger, store, output := configureMirroringTest(t)

	logger.Debug("debug message")
	logger.Info("info message")
	logger.Warn("warn message")
	logger.Error("error message")

	if output.Len() == 0 {
		t.Fatal("wrapped core received no output")
	}
	if err := loza.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if store.Len() != 4 {
		t.Fatalf("loza events = %d, want 4", store.Len())
	}
}

func TestAdapterCorePreservesSamplerAdmissionAndBoundFields(t *testing.T) {
	sink, store := loza.MemorySink()
	if err := loza.Configure(loza.Test().WithSink(sink)); err != nil {
		t.Fatalf("configure: %v", err)
	}
	t.Cleanup(func() { _ = loza.Shutdown(context.Background()) })

	earlierCore, earlier := observer.New(zapcore.DebugLevel)
	observedCore, observed := observer.New(zapcore.DebugLevel)
	sampler := zapcore.NewSamplerWithOptions(observedCore, time.Hour, 1, 0)
	logger := zap.New(zapcore.NewTee(earlierCore, Core(sampler))).With(zap.String("component", "sampler"))
	logger.Info("repeated message")
	logger.Info("repeated message")

	if earlier.Len() != 2 {
		t.Fatalf("earlier Tee core writes = %d, want 2", earlier.Len())
	}
	if observed.Len() != 1 {
		t.Fatalf("underlying core writes = %d, want 1", observed.Len())
	}
	if err := loza.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if store.Len() != 1 {
		t.Fatalf("loza events = %d, want 1", store.Len())
	}
	if got, ok := store.Events()[0].Get("component"); !ok || got != "sampler" {
		t.Fatalf("component = %v (present=%v), want sampler", got, ok)
	}
}

// Regression: Logger.With calls Core.With, which used to return a bare clone
// of the base core and lose mirroring on the derived logger.
func TestAdapterCoreWithPreservesMirroring(t *testing.T) {
	logger, store, output := configureMirroringTest(t)

	logger.With(zap.String("component", "test")).
		With(zap.String("chain", "api")).
		Info("with message")

	if output.Len() == 0 {
		t.Fatal("wrapped core received no output")
	}
	if err := loza.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if store.Len() != 1 {
		t.Fatalf("loza events = %d, want 1", store.Len())
	}
	event := store.Events()[0]
	if got, ok := event.Get("component"); !ok || got != "test" {
		t.Fatalf("component = %v (present=%v), want test", got, ok)
	}
	if got, ok := event.Get("chain"); !ok || got != "api" {
		t.Fatalf("chain = %v (present=%v), want api", got, ok)
	}
}

func TestCoreWrappingAdapterIsIdempotent(t *testing.T) {
	logger, store, output := configureMirroringTest(t)
	nested := zap.New(Core(logger.Core()))

	nested.Info("nested core message")

	if got := bytes.Count(output.Bytes(), []byte("\n")); got != 1 {
		t.Fatalf("wrapped core writes = %d, want 1", got)
	}
	if err := loza.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if store.Len() != 1 {
		t.Fatalf("loza events = %d, want 1", store.Len())
	}
}

// Logger.With fields must be mirrored alongside entry fields, with Zap's
// later-field overwrite and namespace behavior.
func TestAdapterCoreMirrorsBoundFieldsAndNamespaces(t *testing.T) {
	logger, store, output := configureMirroringTest(t)

	logger.With(zap.String("bound", "bound value")).Info("bound fields",
		zap.String("bound", "entry value"),
		zap.String("direct", "entry-only value"),
	)
	logger.With(
		zap.Namespace("scope"),
		zap.String("bound", "nested bound value"),
	).Info("namespaced fields", zap.String("direct", "nested entry value"))

	if output.Len() == 0 {
		t.Fatal("wrapped core received no output")
	}
	if err := loza.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if store.Len() != 2 {
		t.Fatalf("loza events = %d, want 2", store.Len())
	}
	events := store.Events()
	if got, ok := events[0].Get("bound"); !ok || got != "entry value" {
		t.Fatalf("bound attr = %v (present=%v), want entry value", got, ok)
	}
	if got, ok := events[0].Get("direct"); !ok || got != "entry-only value" {
		t.Fatalf("direct attr = %v (present=%v), want entry-only value", got, ok)
	}
	scope, ok := events[1].Get("scope")
	if !ok {
		t.Fatal("scope namespace missing from mirrored event")
	}
	scopeFields, ok := scope.(map[string]interface{})
	if !ok {
		t.Fatalf("scope namespace = %T, want map[string]interface{}", scope)
	}
	if got := scopeFields["bound"]; got != "nested bound value" {
		t.Fatalf("scope.bound = %v, want nested bound value", got)
	}
	if got := scopeFields["direct"]; got != "nested entry value" {
		t.Fatalf("scope.direct = %v, want nested entry value", got)
	}
}

type mutableZapObject struct {
	value string
}

func (o *mutableZapObject) MarshalLogObject(enc zapcore.ObjectEncoder) error {
	enc.AddString("id", o.value)
	return nil
}

func TestAdapterCorePreservesObjectAndDottedFieldOrder(t *testing.T) {
	tests := []struct {
		name   string
		fields []zap.Field
		want   string
	}{
		{
			name:   "object then dotted field",
			fields: []zap.Field{zap.Object("scope", zapcore.ObjectMarshalerFunc(func(enc zapcore.ObjectEncoder) error { enc.AddString("id", "object"); return nil })), zap.String("scope.id", "dotted")},
			want:   "dotted",
		},
		{
			name:   "dotted field then object",
			fields: []zap.Field{zap.String("scope.id", "dotted"), zap.Object("scope", zapcore.ObjectMarshalerFunc(func(enc zapcore.ObjectEncoder) error { enc.AddString("id", "object"); return nil }))},
			want:   "object",
		},
		{
			name:   "repeated parent follows dotted field",
			fields: []zap.Field{zap.Object("scope", zapcore.ObjectMarshalerFunc(func(enc zapcore.ObjectEncoder) error { enc.AddString("id", "old"); return nil })), zap.String("scope.id", "dotted"), zap.Object("scope", zapcore.ObjectMarshalerFunc(func(enc zapcore.ObjectEncoder) error { enc.AddString("id", "new"); return nil }))},
			want:   "new",
		},
		{
			name:   "equal dotted overwrite follows parent",
			fields: []zap.Field{zap.Object("scope", zapcore.ObjectMarshalerFunc(func(enc zapcore.ObjectEncoder) error { enc.AddString("id", "same"); return nil })), zap.String("scope.id", "same")},
			want:   "same",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logger, store, _ := configureMirroringTest(t)
			logger.Info("ordered fields", tt.fields...)
			if err := loza.Flush(context.Background()); err != nil {
				t.Fatalf("Flush: %v", err)
			}
			ev := store.Events()[0]
			got, ok := ev.Get("scope.id")
			if !ok || got != tt.want {
				t.Fatalf("scope.id = %v (present=%v), want %q", got, ok, tt.want)
			}
		})
	}
}

func TestAdapterCoreSnapshotsBoundObjectFields(t *testing.T) {
	logger, store, _ := configureMirroringTest(t)
	object := &mutableZapObject{value: "at with"}
	bound := logger.With(zap.Object("bound", object))
	object.value = "after with"
	bound.Info("snapshot bound object")
	if err := loza.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	value, ok := store.Events()[0].Get("bound")
	if !ok {
		t.Fatal("bound object missing from mirrored event")
	}
	fields, ok := value.(map[string]interface{})
	if !ok {
		t.Fatalf("bound object = %T, want map[string]interface{}", value)
	}
	if got := fields["id"]; got != "at with" {
		t.Fatalf("bound.id = %v, want at with", got)
	}
}

func TestAdapterCoreSnapshotsPointerJSONOnBoundSliceElements(t *testing.T) {
	logger, store, _ := configureMirroringTest(t)
	object := &pointerSliceZapObject{
		Values: []partialPointerJSONValue{{Value: "at with"}},
	}
	bound := logger.With(zap.Object("bound", object))
	object.Values[0].Value = "after with"

	bound.Info("snapshot bound pointer JSON")
	if err := loza.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	value, ok := store.Events()[0].Get("bound")
	if !ok {
		t.Fatal("bound object missing from mirrored event")
	}
	fields, ok := value.(map[string]interface{})
	if !ok {
		t.Fatalf("bound object = %T, want map[string]interface{}", value)
	}
	encoded, err := json.Marshal(fields["values"])
	if err != nil {
		t.Fatalf("marshal bound values: %v", err)
	}
	if string(encoded) != `["pointer:at with"]` {
		t.Fatalf("bound values = %s, want %q", encoded, `["pointer:at with"]`)
	}
}

func TestAdapterCoreSnapshotsBoundAnyMap(t *testing.T) {
	logger, store, _ := configureMirroringTest(t)
	value := map[string]interface{}{"state": "at with"}
	bound := logger.With(zap.Any("metadata", value))
	value["state"] = "after with"
	value["added"] = true
	bound.Info("snapshot bound map")
	if err := loza.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	got, ok := store.Events()[0].Get("metadata")
	if !ok {
		t.Fatal("bound metadata missing from mirrored event")
	}
	fields, ok := got.(map[string]interface{})
	if !ok {
		t.Fatalf("metadata = %T, want map[string]interface{}", got)
	}
	if fields["state"] != "at with" {
		t.Fatalf("metadata.state = %v, want at with", fields["state"])
	}
	if _, ok := fields["added"]; ok {
		t.Fatal("snapshot retained a later-added map field")
	}
}

type privateJSONValue struct {
	value map[string]string
}

func (v *privateJSONValue) MarshalJSON() ([]byte, error) {
	return json.Marshal(v.value["state"])
}

func TestAdapterCoreSnapshotsBoundCustomJSONValue(t *testing.T) {
	logger, store, _ := configureMirroringTest(t)
	value := &privateJSONValue{value: map[string]string{"state": "at with"}}
	bound := logger.With(zap.Any("custom", value))
	value.value["state"] = "after with"
	bound.Info("snapshot custom JSON")
	if err := loza.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	got, ok := store.Events()[0].Get("custom")
	if !ok {
		t.Fatal("custom JSON field missing from mirrored event")
	}
	encoded, err := json.Marshal(got)
	if err != nil {
		t.Fatalf("marshal mirrored custom value: %v", err)
	}
	if string(encoded) != `"at with"` {
		t.Fatalf("custom JSON = %s, want %q", encoded, "at with")
	}
}

type failingJSONValue struct{}

func (failingJSONValue) MarshalJSON() ([]byte, error) {
	return nil, errors.New("bad json value")
}

func TestAdapterCoreMirrorsBoundReflectMarshalError(t *testing.T) {
	logger, store, _ := configureMirroringTest(t)
	logger.With(zap.Any("custom", &failingJSONValue{})).Info("failing reflected value")
	if err := loza.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	ev := store.Events()[0]
	if got, ok := ev.Get("customError"); !ok || got != "json: error calling MarshalJSON for type *zap.failingJSONValue: bad json value" {
		t.Fatalf("customError = %v (present=%v), want the JSON marshal error for *failingJSONValue", got, ok)
	}
	if _, ok := ev.Get("custom"); ok {
		t.Fatal("invalid reflected value was mirrored")
	}
}

type mutableFailingJSONValue struct {
	message string
}

func (v *mutableFailingJSONValue) MarshalJSON() ([]byte, error) {
	return nil, errors.New(v.message)
}

func TestAdapterCoreSnapshotsBoundReflectMarshalErrorAtWith(t *testing.T) {
	logger, store, _ := configureMirroringTest(t)
	value := &mutableFailingJSONValue{message: "at with"}
	bound := logger.With(zap.Any("custom", value))
	value.message = "after with"
	bound.Info("frozen reflected marshal error")
	if err := loza.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	got, ok := store.Events()[0].Get("customError")
	want := "json: error calling MarshalJSON for type *zap.mutableFailingJSONValue: at with"
	if !ok || got != want {
		t.Fatalf("customError = %v (present=%v), want %q", got, ok, want)
	}
}

type isZeroJSONTestValue int

func (v isZeroJSONTestValue) IsZero() bool {
	return v == 7
}

type nestedFailingJSONPayload struct {
	Required   string                   `json:"required"`
	Optional   string                   `json:"optional,omitempty"`
	Zero       int                      `json:"zero,omitzero"`
	CustomZero isZeroJSONTestValue      `json:"customZero,omitzero"`
	Quoted     int                      `json:"quoted,string"`
	Failing    *mutableFailingJSONValue `json:"failing"`
}

type nestedFailingJSONZapObject struct {
	Payload nestedFailingJSONPayload
	Binary  []byte
}

func (o nestedFailingJSONZapObject) MarshalLogObject(enc zapcore.ObjectEncoder) error {
	enc.AddString("sibling", "preserved")
	enc.AddBinary("binary", o.Binary)
	enc.AddBinary("nilBinary", nil)
	_ = enc.AddReflected("payload", o.Payload)
	return nil
}

func TestAdapterCoreSnapshotsNestedObjectMarshalErrorAtWith(t *testing.T) {
	logger, store, _ := configureMirroringTest(t)
	value := &mutableFailingJSONValue{message: "at with"}
	bound := logger.With(zap.Object("root", nestedFailingJSONZapObject{
		Payload: nestedFailingJSONPayload{
			Required:   "retained",
			CustomZero: 7,
			Quoted:     42,
			Failing:    value,
		},
		Binary: []byte{0, 255},
	}))
	value.message = "after with"
	bound.Info("frozen nested marshal error")
	if err := loza.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	root, rootOK := store.Events()[0].Get("root")
	got, errorOK := store.Events()[0].Get("rootError")
	want := "json: error calling MarshalJSON for type *zap.mutableFailingJSONValue: at with"
	if !errorOK || got != want {
		t.Fatalf("rootError = %v (present=%v), want %q", got, errorOK, want)
	}
	fields, ok := root.(map[string]interface{})
	if !rootOK || !ok || fields["sibling"] != "preserved" {
		t.Fatalf("root = %#v (present=%v), want partial sibling object", root, rootOK)
	}
	if fields["binary"] != "AP8=" {
		t.Fatalf("root.binary = %v, want base64 AP8=", fields["binary"])
	}
	if fields["nilBinary"] != nil {
		t.Fatalf("root.nilBinary = %#v, want null", fields["nilBinary"])
	}
	payload, ok := fields["payload"].(map[string]interface{})
	if !ok || payload["required"] != "retained" {
		t.Fatalf("root.payload = %#v, want retained required field", fields["payload"])
	}
	for _, key := range []string{"optional", "zero", "customZero"} {
		if _, ok := payload[key]; ok {
			t.Fatalf("zero field %q was not omitted", key)
		}
	}
	if payload["quoted"] != "42" {
		t.Fatalf("quoted = %#v, want string 42", payload["quoted"])
	}
	if _, ok := payload["failing"]; ok {
		t.Fatal("failed nested JSON value was retained in partial struct")
	}
}

func TestAdapterCoreSnapshotsNestedPrivateJSONValue(t *testing.T) {
	logger, store, _ := configureMirroringTest(t)
	value := map[string]*privateJSONValue{
		"nested": {value: map[string]string{"state": "at with"}},
	}
	bound := logger.With(zap.Any("custom", value))
	value["nested"].value["state"] = "after with"
	bound.Info("snapshot nested custom JSON")
	if err := loza.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	got, ok := store.Events()[0].Get("custom")
	if !ok {
		t.Fatal("nested custom JSON field missing from mirrored event")
	}
	encoded, err := json.Marshal(got)
	if err != nil {
		t.Fatalf("marshal mirrored nested value: %v", err)
	}
	if string(encoded) != `{"nested":"at with"}` {
		t.Fatalf("nested custom JSON = %s, want %s", encoded, `{"nested":"at with"}`)
	}
}

type exportedPointerJSONPayload struct {
	Value *privateJSONValue `json:"value"`
}

type pointerJSONZapObject struct {
	Payload exportedPointerJSONPayload
}

func (o pointerJSONZapObject) MarshalLogObject(enc zapcore.ObjectEncoder) error {
	return enc.AddReflected("payload", o.Payload)
}

func TestAdapterCoreSnapshotsNestedPointerJSONMarshaler(t *testing.T) {
	logger, store, _ := configureMirroringTest(t)
	value := &privateJSONValue{value: map[string]string{"state": "at with"}}
	bound := logger.With(zap.Object("custom", pointerJSONZapObject{
		Payload: exportedPointerJSONPayload{Value: value},
	}))
	value.value["state"] = "after with"
	bound.Info("snapshot nested pointer JSON")
	if err := loza.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	got, ok := store.Events()[0].Get("custom")
	if !ok {
		t.Fatal("nested pointer JSON field missing from mirrored event")
	}
	encoded, err := json.Marshal(got)
	if err != nil {
		t.Fatalf("marshal mirrored nested pointer: %v", err)
	}
	if string(encoded) != `{"payload":{"value":"at with"}}` {
		t.Fatalf("nested pointer JSON = %s, want %s", encoded, `{"payload":{"value":"at with"}}`)
	}
}

func TestAdapterCoreSnapshotsBoundReflectUint64Exactly(t *testing.T) {
	logger, store, _ := configureMirroringTest(t)
	const want uint64 = 9007199254740993
	logger.With(zap.Reflect("large", want)).Info("large reflected integer")
	if err := loza.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	got, ok := store.Events()[0].Get("large")
	if !ok || got != want {
		t.Fatalf("large = %v (%T, present=%v), want exact uint64 %d", got, got, ok, want)
	}
}

func TestAdapterCoreSnapshotsBoundJSONNumberBeyondUint64(t *testing.T) {
	logger, store, _ := configureMirroringTest(t)
	const want = "18446744073709551616"
	logger.With(zap.Reflect("large", json.RawMessage(want))).Info("large JSON integer")
	if err := loza.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	got, ok := store.Events()[0].Get("large")
	if !ok {
		t.Fatal("large JSON integer missing from mirrored event")
	}
	encoded, err := json.Marshal(got)
	if err != nil {
		t.Fatalf("marshal mirrored large integer: %v", err)
	}
	if string(encoded) != want {
		t.Fatalf("large integer = %s, want exact %s", encoded, want)
	}
}

func TestAdapterCoreSnapshotsBoundDecimalJSONNumberExactly(t *testing.T) {
	logger, store, _ := configureMirroringTest(t)
	const want = "0.1000000000000000001"
	logger.With(zap.Reflect("fraction", json.RawMessage(want))).Info("precise decimal")
	if err := loza.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	got, ok := store.Events()[0].Get("fraction")
	if !ok {
		t.Fatal("precise decimal missing from mirrored event")
	}
	encoded, err := json.Marshal(got)
	if err != nil {
		t.Fatalf("marshal mirrored decimal: %v", err)
	}
	if string(encoded) != want {
		t.Fatalf("decimal = %s, want exact %s", encoded, want)
	}
}

func TestAdapterCoreInlineReflectMarshalErrorUsesEnclosingError(t *testing.T) {
	logger, store, _ := configureMirroringTest(t)
	inline := zapcore.ObjectMarshalerFunc(func(enc zapcore.ObjectEncoder) error {
		return enc.AddReflected("child", &failingJSONValue{})
	})
	logger.With(zap.Inline(inline)).Info("inline reflected marshal error")
	if err := loza.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	ev := store.Events()[0]
	want := "json: error calling MarshalJSON for type *zap.failingJSONValue: bad json value"
	if got, ok := ev.Get("Error"); !ok || got != want {
		t.Fatalf("Error = %v (present=%v), want %q", got, ok, want)
	}
	if _, ok := ev.Get("childError"); ok {
		t.Fatal("inline child error was emitted in addition to enclosing Error")
	}
}

func TestAdapterCorePreservesInlineNamespaceForLaterBoundFields(t *testing.T) {
	logger, store, _ := configureMirroringTest(t)
	inline := zapcore.ObjectMarshalerFunc(func(enc zapcore.ObjectEncoder) error {
		enc.OpenNamespace("scope")
		enc.AddString("inline", "bound")
		return nil
	})
	logger.With(zap.Inline(inline), zap.String("id", "entry")).Info("inline namespace")
	if err := loza.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	scope, ok := store.Events()[0].Get("scope")
	if !ok {
		t.Fatal("scope namespace missing from mirrored event")
	}
	fields, ok := scope.(map[string]interface{})
	if !ok {
		t.Fatalf("scope namespace = %T, want map[string]interface{}", scope)
	}
	if fields["inline"] != "bound" || fields["id"] != "entry" {
		t.Fatalf("scope fields = %#v, want inline=bound and id=entry", fields)
	}
}

type orderedInlineZapObject struct{}

func (orderedInlineZapObject) MarshalLogObject(enc zapcore.ObjectEncoder) error {
	if err := enc.AddObject("scope", zapcore.ObjectMarshalerFunc(func(inner zapcore.ObjectEncoder) error {
		inner.AddString("id", "object")
		return nil
	})); err != nil {
		return err
	}
	enc.AddString("scope.id", "inline")
	return nil
}

func TestAdapterCorePreservesInlineEmissionOrder(t *testing.T) {
	logger, store, _ := configureMirroringTest(t)
	logger.With(zap.Inline(orderedInlineZapObject{})).Info("inline precedence")
	if err := loza.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if got, ok := store.Events()[0].Get("scope.id"); !ok || got != "inline" {
		t.Fatalf("scope.id = %v (present=%v), want inline", got, ok)
	}
}

type failingZapObject struct{}

func (failingZapObject) MarshalLogObject(enc zapcore.ObjectEncoder) error {
	enc.AddString("partial", "kept")
	return errors.New("marshal failed")
}

func TestAdapterCoreSnapshotsBoundInlineFields(t *testing.T) {
	logger, store, _ := configureMirroringTest(t)
	object := &mutableZapObject{value: "at with"}
	bound := logger.With(zap.Inline(object))
	object.value = "after with"
	bound.Info("snapshot inline object")
	if err := loza.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if got, ok := store.Events()[0].Get("id"); !ok || got != "at with" {
		t.Fatalf("inline id = %v (present=%v), want at with", got, ok)
	}
}

func TestAdapterCoreRetainsBoundObjectMarshalError(t *testing.T) {
	logger, store, _ := configureMirroringTest(t)
	logger.With(zap.Object("broken", failingZapObject{})).Info("failing bound object")
	if err := loza.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	ev := store.Events()[0]
	if got, ok := ev.Get("brokenError"); !ok || got != "marshal failed" {
		t.Fatalf("brokenError = %v (present=%v), want marshal failed", got, ok)
	}
	broken, ok := ev.Get("broken")
	if !ok {
		t.Fatal("partial object missing from mirrored event")
	}
	fields, ok := broken.(map[string]interface{})
	if !ok || fields["partial"] != "kept" {
		t.Fatalf("broken = %#v, want partial field kept", broken)
	}
}

func TestAdapterCoreRetainsEntryObjectMarshalError(t *testing.T) {
	logger, store, _ := configureMirroringTest(t)
	logger.Info("failing entry object", zap.Object("broken", failingZapObject{}))
	if err := loza.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	ev := store.Events()[0]
	if got, ok := ev.Get("brokenError"); !ok || got != "marshal failed" {
		t.Fatalf("brokenError = %v (present=%v), want marshal failed", got, ok)
	}
	broken, ok := ev.Get("broken")
	if !ok {
		t.Fatal("partial object missing from mirrored event")
	}
	fields, ok := broken.(map[string]interface{})
	if !ok || fields["partial"] != "kept" {
		t.Fatalf("broken = %#v, want partial field kept", broken)
	}
}

type cloneTestPayload struct {
	Fields map[string][]string
	Stamp  time.Time
}

func TestCloneZapValueCopiesNestedStructsAndCycles(t *testing.T) {
	source := map[string]interface{}{}
	source["self"] = source
	payload := cloneTestPayload{
		Fields: map[string][]string{"items": {"before"}},
		Stamp:  time.Unix(1, 2),
	}
	source["payload"] = payload

	cloned := cloneZapValue(source).(map[string]interface{})
	self := cloned["self"].(map[string]interface{})
	if reflect.ValueOf(self).Pointer() != reflect.ValueOf(cloned).Pointer() {
		t.Fatal("cyclic map reference was not preserved")
	}
	clonedPayload := cloned["payload"].(cloneTestPayload)
	if !clonedPayload.Stamp.Equal(payload.Stamp) {
		t.Fatalf("timestamp = %v, want %v", clonedPayload.Stamp, payload.Stamp)
	}
	payload.Fields["items"][0] = "after"
	payload.Fields["new"] = []string{"added"}
	if got := clonedPayload.Fields["items"][0]; got != "before" {
		t.Fatalf("cloned nested field = %q, want before", got)
	}
	if _, ok := clonedPayload.Fields["new"]; ok {
		t.Fatal("cloned struct retained a subsequently added map entry")
	}
}

// Regression: Logger.Named shares the core, so mirroring must survive naming.
func TestAdapterCoreNamedPreservesMirroring(t *testing.T) {
	logger, store, output := configureMirroringTest(t)

	logger.Named("worker").Info("named message")

	if output.Len() == 0 {
		t.Fatal("wrapped core received no output")
	}
	if err := loza.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if store.Len() != 1 {
		t.Fatalf("loza events = %d, want 1", store.Len())
	}
}

// Regression test for MASS-0478: structured fields (and caller/stack) must be
// mirrored into loza rather than dropped when only the wrapped core sees them.
func TestAdapterCoreForwardsFieldsCallerAndStackToLoza(t *testing.T) {
	sink, store := loza.MemorySink()
	if err := loza.Configure(loza.Test().WithSink(sink)); err != nil {
		t.Fatalf("configure: %v", err)
	}
	t.Cleanup(func() { _ = loza.Shutdown(context.Background()) })

	adapter := Core(zapcore.NewNopCore())
	ent := zapcore.Entry{
		Level:   zapcore.InfoLevel,
		Message: "user action",
		Time:    time.Unix(1, 0),
		Caller:  zapcore.EntryCaller{Defined: true, File: "/srv/app/server.go", Line: 42},
		Stack:   "goroutine 1 [running]:\nmain.main()",
	}
	fields := []zapcore.Field{
		zap.String("user", "bob"),
		zap.Int("attempt", 3),
		zap.Bool("ok", true),
		zap.Duration("elapsed", 2*time.Millisecond),
		zap.NamedError("err", errors.New("boom")),
	}
	if err := adapter.Write(ent, fields); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if err := loza.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if store.Len() != 1 {
		t.Fatalf("loza events = %d, want 1", store.Len())
	}

	ev := store.Events()[0]
	if got, ok := ev.Get("user"); !ok || got != "bob" {
		t.Fatalf("user attr = %v (present=%v), want bob", got, ok)
	}
	if got, ok := ev.Get("attempt"); !ok || got != int64(3) {
		t.Fatalf("attempt attr = %v (%T, present=%v), want int64(3)", got, got, ok)
	}
	if got, ok := ev.Get("ok"); !ok || got != true {
		t.Fatalf("ok attr = %v, want true", got)
	}
	if got, ok := ev.Get("elapsed"); !ok || got != 2*time.Millisecond {
		t.Fatalf("elapsed attr = %v (%T), want 2ms", got, got)
	}
	if got, ok := ev.Get("err"); !ok || got != "boom" {
		t.Fatalf("err attr = %v (present=%v), want boom", got, ok)
	}
	if got, ok := ev.Get("caller"); !ok || got != "app/server.go:42" {
		t.Fatalf("caller attr = %v (present=%v), want app/server.go:42", got, ok)
	}
	if got, ok := ev.Get("stack"); !ok || got != ent.Stack {
		t.Fatalf("stack attr = %v, want %q", got, ent.Stack)
	}
}

type partialTextMapKey int

func (partialTextMapKey) MarshalText() ([]byte, error) {
	return []byte("text-key"), nil
}

type partialPointerJSONValue struct {
	Value string
}

func (value *partialPointerJSONValue) MarshalJSON() ([]byte, error) {
	return json.Marshal("pointer:" + value.Value)
}

type partialCustomJSONNumber int

func (partialCustomJSONNumber) MarshalJSON() ([]byte, error) {
	return []byte("42"), nil
}

type partialEmbeddedLeft struct {
	Duplicate string
	Shadowed  string
}

type partialEmbeddedRight struct {
	Duplicate string
	Shadowed  string
}

type partialFieldSelectionPayload struct {
	partialEmbeddedLeft
	partialEmbeddedRight
	Shadowed string
	Bad      failingJSONValue `json:"bad"`
}

type partialPointerPayload struct {
	Values []partialPointerJSONValue `json:"values"`
	Bad    failingJSONValue          `json:"bad"`
}

type partialCustomStringPayload struct {
	Value partialCustomJSONNumber `json:"value,string"`
	Bad   failingJSONValue        `json:"bad"`
}

type partialOmitZeroPayload struct {
	Value any              `json:"value,omitzero"`
	Bad   failingJSONValue `json:"bad"`
}

type partialAnyOmitZeroPayload struct {
	Value any `json:"value,omitzero"`
}

type partialTextMapPayload struct {
	Values map[partialTextMapKey]string `json:"values"`
	Bad    failingJSONValue             `json:"bad"`
}

type partialFallbackPayload struct {
	NilMap   map[string]int `json:"nilMap"`
	NilSlice []int          `json:"nilSlice"`
	IntMap   map[int]string `json:"intMap"`
	EmbeddedJSONPayload
	embeddedPrivateJSONPayload
	Bad  failingJSONValue `json:"bad"`
	Good string           `json:"good"`
}

type EmbeddedJSONPayload struct {
	Promoted string `json:"promoted"`
}

type embeddedPrivateJSONPayload struct {
	PrivatePromoted string `json:"privatePromoted"`
}

type partialNamedStringMapKey string

func (partialNamedStringMapKey) MarshalText() ([]byte, error) {
	return []byte("text-key"), nil
}

type partialNamedStringMapPayload struct {
	Values map[partialNamedStringMapKey]string `json:"values"`
}

type partialNilPointerZeroer struct{}

func (value *partialNilPointerZeroer) IsZero() bool {
	if value == nil {
		panic("IsZero called on a nil receiver")
	}
	return true
}

type partialNilPointerZeroPayload struct {
	Value any `json:"value,omitzero"`
}

type partialNilSafePointerZeroer struct{}

func (value *partialNilSafePointerZeroer) IsZero() bool {
	return value == nil
}

type partialDeclaredZeroerPayload struct {
	Value interface{ IsZero() bool } `json:"value,omitzero"`
}

func partialTaggedStringValue(tag, value string) any {
	typeOfString := reflect.TypeOf("")
	typ := reflect.StructOf([]reflect.StructField{{
		Name: "Value",
		Type: typeOfString,
		Tag:  reflect.StructTag(tag),
	}})
	result := reflect.New(typ).Elem()
	result.Field(0).SetString(value)
	return result.Interface()
}

type partialTaggedPrivateEmbed struct {
	Promoted string `json:"taggedPromoted"`
}

type partialTaggedPrivateEmbedPayload struct {
	partialTaggedPrivateEmbed `json:",omitempty"`
}

type partialUnsupportedPayload struct {
	Channel   chan int `json:"channel"`
	NotNumber float64  `json:"notNumber"`
	Good      string   `json:"good"`
}

type partialDefinedIntPointer *int

type partialDefinedPointerStringPayload struct {
	Value partialDefinedIntPointer `json:"value,string"`
}

type partialEmptyKeyPayload struct {
	Values map[string]string `json:"values"`
}

type pointerSliceZapObject struct {
	Values []partialPointerJSONValue
}

func (object pointerSliceZapObject) MarshalLogObject(enc zapcore.ObjectEncoder) error {
	return enc.AddReflected("values", object.Values)
}

func TestAdapterCorePartialJSONFallbackPreservesJSONSemantics(t *testing.T) {
	payload := partialFallbackPayload{
		IntMap:                     map[int]string{7: "seven"},
		EmbeddedJSONPayload:        EmbeddedJSONPayload{Promoted: "exported"},
		embeddedPrivateJSONPayload: embeddedPrivateJSONPayload{PrivatePromoted: "private"},
		Good:                       "sibling",
	}
	got, ok := snapshotPartialJSON(reflect.ValueOf(payload), make(map[cloneVisit]bool))
	if !ok {
		t.Fatal("partial fallback failed")
	}
	want := map[string]any{
		"nilMap": nil, "nilSlice": nil, "intMap": map[string]any{"7": "seven"},
		"promoted": "exported", "privatePromoted": "private", "good": "sibling",
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("partial fallback = %#v, want %#v", got, want)
	}
}

func TestAdapterCorePartialJSONFallbackPreservesEncodingJSONEdgeCases(t *testing.T) {
	tests := []struct {
		name  string
		value any
		want  string
	}{
		{
			name: "text marshaler map key",
			value: partialTextMapPayload{
				Values: map[partialTextMapKey]string{7: "seven"},
			},
			want: `{"values":{"text-key":"seven"}}`,
		},
		{
			name: "pointer marshaler on addressable slice element",
			value: partialPointerPayload{
				Values: []partialPointerJSONValue{{Value: "kept"}},
			},
			want: `{"values":["pointer:kept"]}`,
		},
		{
			name: "ambiguous promoted field omitted and direct field wins",
			value: partialFieldSelectionPayload{
				partialEmbeddedLeft:  partialEmbeddedLeft{Duplicate: "left", Shadowed: "left"},
				partialEmbeddedRight: partialEmbeddedRight{Duplicate: "right", Shadowed: "right"},
				Shadowed:             "direct",
			},
			want: `{"Shadowed":"direct"}`,
		},
		{
			name:  "custom marshaler takes precedence over string option",
			value: partialCustomStringPayload{Value: 7},
			want:  `{"value":42}`,
		},
		{
			name: "typed nil interface is not zero",
			value: partialOmitZeroPayload{
				Value: (*struct{})(nil),
			},
			want: `{"value":null}`,
		},
		{
			name:  "dash name with options is retained",
			value: partialTaggedStringValue("json:\"-,\"", "kept"),
			want:  `{"-":"kept"}`,
		},
		{
			name: "named string key uses string kind before text marshaler",
			value: partialNamedStringMapPayload{
				Values: map[partialNamedStringMapKey]string{"plain": "value"},
			},
			want: `{"values":{"plain":"value"}}`,
		},
		{
			name:  "typed nil IsZero pointer is retained without calling receiver",
			value: partialNilPointerZeroPayload{Value: (*partialNilPointerZeroer)(nil)},
			want:  `{"value":null}`,
		},
		{
			name:  "invalid tag name falls back to Go field name",
			value: partialTaggedStringValue("json:\"bad\\\\name\"", "kept"),
			want:  `{"Value":"kept"}`,
		},
		{
			name:  "tagged unexported anonymous struct promotes exported fields",
			value: partialTaggedPrivateEmbedPayload{partialTaggedPrivateEmbed{Promoted: "kept"}},
			want:  `{"taggedPromoted":"kept"}`,
		},
		{
			name: "unsupported fallback values are omitted while siblings survive",
			value: partialUnsupportedPayload{
				Channel: make(chan int), NotNumber: math.NaN(), Good: "kept",
			},
			want: `{"good":"kept"}`,
		},
		{
			name:  "defined pointer type is not quoted",
			value: partialDefinedPointerStringPayload{Value: partialDefinedIntPointer(new(int))},
			want:  `{"value":0}`,
		},
		{
			name:  "empty map key is retained",
			value: partialEmptyKeyPayload{Values: map[string]string{"": "kept"}},
			want:  `{"values":{"":"kept"}}`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			snapshot, ok := snapshotPartialJSON(reflect.ValueOf(test.value), make(map[cloneVisit]bool))
			if !ok {
				t.Fatal("partial JSON fallback failed")
			}
			encoded, err := json.Marshal(snapshot)
			if err != nil {
				t.Fatalf("marshal partial snapshot: %v", err)
			}
			if string(encoded) != test.want {
				t.Fatalf("partial JSON = %s, want %s", encoded, test.want)
			}
		})
	}
}

func TestAdapterCorePartialJSONFallbackUsesDeclaredInterfaceForOmitZero(t *testing.T) {
	tests := []struct {
		name  string
		value any
	}{
		{
			name:  "any does not inspect dynamic IsZero",
			value: partialAnyOmitZeroPayload{Value: isZeroJSONTestValue(7)},
		},
		{
			name:  "declared IsZero interface omits typed nil",
			value: partialDeclaredZeroerPayload{Value: (*partialNilSafePointerZeroer)(nil)},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			want, err := json.Marshal(test.value)
			if err != nil {
				t.Fatalf("marshal oracle value: %v", err)
			}

			snapshot, ok := snapshotPartialJSON(reflect.ValueOf(test.value), make(map[cloneVisit]bool))
			if !ok {
				t.Fatal("partial JSON fallback failed")
			}
			got, err := json.Marshal(snapshot)
			if err != nil {
				t.Fatalf("marshal partial snapshot: %v", err)
			}
			if string(got) != string(want) {
				t.Fatalf("partial JSON = %s, encoding/json = %s", got, want)
			}
		})
	}
}

func TestAdapterCorePartialJSONFallbackStopsCyclicSlice(t *testing.T) {
	type cyclic []any
	value := make(cyclic, 1)
	value[0] = value
	got, ok := snapshotPartialJSON(reflect.ValueOf(value), make(map[cloneVisit]bool))
	if !ok || !reflect.DeepEqual(got, []any{nil}) {
		t.Fatalf("cyclic slice fallback = %#v, ok=%v, want [nil], true", got, ok)
	}
}
