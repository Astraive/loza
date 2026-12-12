package main

import (
	"context"
	"database/sql"
	"errors"
	"testing"

	collectorevent "github.com/astraive/loza/collector/internal/event"
	"github.com/astraive/loza/collector/internal/fanout"
)

type workerFanoutCleanupTestSink struct {
	closeCalls int
}

func (*workerFanoutCleanupTestSink) Name() string { return "fanout-cleanup-test" }

func (*workerFanoutCleanupTestSink) WriteEvent(context.Context, []byte, *collectorevent.Event) error {
	return nil
}

func (*workerFanoutCleanupTestSink) Flush(context.Context) error { return nil }

func (s *workerFanoutCleanupTestSink) Close(context.Context) error {
	s.closeCalls++
	return nil
}

func TestCreateFanoutSinksClosesEarlierSinksOnUnsupportedType(t *testing.T) {
	secondarySink := &workerFanoutCleanupTestSink{}
	fallbackSink := &workerFanoutCleanupTestSink{}
	cfg := workerConfig{fanoutOutputs: []fanout.Output{
		{Name: "secondary", Role: fanout.RoleSecondary, SinkType: fanout.SinkLoki, Enabled: true},
		{Name: "fallback", Role: fanout.RoleFallback, SinkType: fanout.SinkOTLP, Enabled: true},
		{Name: "unsupported", Role: fanout.RoleSecondary, SinkType: "unknown", Enabled: true},
	}}
	factories := fanout.Factories{
		Loki: func(fanout.Output) (collectorevent.Sink, error) {
			return secondarySink, nil
		},
		OTLP: func(fanout.Output) (collectorevent.Sink, error) {
			return fallbackSink, nil
		},
	}

	secondary, fallback, dbs, err := createFanoutSinksWithFactories(cfg, factories)
	if err == nil {
		t.Fatal("expected unsupported sink type error")
	}
	if secondary != nil || fallback != nil || dbs != nil {
		t.Fatalf("expected no resources on failure, got secondary=%v fallback=%v dbs=%v", secondary, fallback, dbs)
	}
	if secondarySink.closeCalls != 1 || fallbackSink.closeCalls != 1 {
		t.Fatalf("close calls = secondary:%d fallback:%d, want 1 each", secondarySink.closeCalls, fallbackSink.closeCalls)
	}
}

func TestCreateFanoutSinksClosesSinksAndDatabasesOnConstructorError(t *testing.T) {
	firstSink := &workerFanoutCleanupTestSink{}
	failedSink := &workerFanoutCleanupTestSink{}
	firstDB := newRecordingDB(t)
	failedDB := newRecordingDB(t)
	if err := firstDB.Ping(); err != nil {
		t.Fatalf("open first database connection: %v", err)
	}
	if err := failedDB.Ping(); err != nil {
		t.Fatalf("open failing database connection: %v", err)
	}

	cfg := workerConfig{fanoutOutputs: []fanout.Output{
		{Name: "first", Role: fanout.RoleSecondary, SinkType: fanout.SinkDuckDB, Enabled: true},
		{Name: "second", Role: fanout.RoleSecondary, SinkType: fanout.SinkDuckDB, Enabled: true},
	}}
	factories := fanout.Factories{
		DuckDB: func(_ fanout.RuntimeConfig, output fanout.Output) (collectorevent.Sink, *sql.DB, error) {
			if output.Name == "first" {
				return firstSink, firstDB, nil
			}
			return failedSink, failedDB, errors.New("simulated constructor failure")
		},
	}

	_, _, _, err := createFanoutSinksWithFactories(cfg, factories)
	if err == nil {
		t.Fatal("expected constructor error")
	}
	if firstSink.closeCalls != 1 || failedSink.closeCalls != 1 {
		t.Fatalf("close calls = first:%d failed:%d, want 1 each", firstSink.closeCalls, failedSink.closeCalls)
	}
	if err := firstDB.Ping(); err == nil {
		t.Fatal("expected first database to be closed after constructor failure")
	}
	if err := failedDB.Ping(); err == nil {
		t.Fatal("expected database returned with constructor error to be closed")
	}
}

func TestCreateFanoutSinksTransfersOwnershipOnSuccess(t *testing.T) {
	sink := &workerFanoutCleanupTestSink{}
	cfg := workerConfig{fanoutOutputs: []fanout.Output{
		{Name: "secondary", Role: fanout.RoleSecondary, SinkType: fanout.SinkLoki, Enabled: true},
	}}
	factories := fanout.Factories{
		Loki: func(fanout.Output) (collectorevent.Sink, error) {
			return sink, nil
		},
	}

	secondary, fallback, dbs, err := createFanoutSinksWithFactories(cfg, factories)
	if err != nil {
		t.Fatalf("create fanout sinks: %v", err)
	}
	if len(secondary) != 1 || secondary[0].Sink != sink || fallback != nil || len(dbs) != 0 {
		t.Fatalf("unexpected successful resources: secondary=%v fallback=%v dbs=%v", secondary, fallback, dbs)
	}
	if sink.closeCalls != 0 {
		t.Fatalf("sink was closed before ownership transfer: close calls=%d", sink.closeCalls)
	}
	if err := secondary[0].Sink.Close(context.Background()); err != nil {
		t.Fatalf("caller close: %v", err)
	}
	if sink.closeCalls != 1 {
		t.Fatalf("caller close calls=%d, want 1", sink.closeCalls)
	}
}
