package contracts

import (
	"encoding/json"
	"testing"
)

func TestCollectorEventsFetchRequestValidate(t *testing.T) {
	minDur := 10.0
	maxDur := 50.0
	tests := []struct {
		name    string
		req     CollectorEventsFetchRequest
		wantErr bool
	}{
		{
			name: "empty request is valid",
			req:  CollectorEventsFetchRequest{},
		},
		{
			name: "valid catch-up cursor request",
			req: CollectorEventsFetchRequest{
				After: &CollectorEventCursor{
					Timestamp: "2026-01-01T00:00:00.123456Z",
					EventID:   "evt-1",
				},
				Order: CollectorEventsOrderAsc,
				Limit: 100,
			},
		},
		{
			name: "valid filtered paged lookup",
			req: CollectorEventsFetchRequest{
				Service:       "checkout",
				Event:         "payment.completed",
				Outcome:       "success",
				Level:         "info",
				Environment:   "prod",
				TraceID:       "tr-1",
				IncidentID:    "inc-1",
				MinDurationMs: &minDur,
				MaxDurationMs: &maxDur,
				From:          "2026-01-01T00:00:00Z",
				To:            "2026-01-02T00:00:00Z",
				Order:         CollectorEventsOrderDesc,
				Limit:         50,
				Offset:        25,
			},
		},
		{
			name:    "negative limit rejected",
			req:     CollectorEventsFetchRequest{Limit: -1},
			wantErr: true,
		},
		{
			name:    "limit exceeding max rejected",
			req:     CollectorEventsFetchRequest{Limit: MaxCollectorEventsFetchLimit + 1},
			wantErr: true,
		},
		{
			name:    "negative offset rejected",
			req:     CollectorEventsFetchRequest{Offset: -5},
			wantErr: true,
		},
		{
			name:    "invalid order rejected",
			req:     CollectorEventsFetchRequest{Order: "random"},
			wantErr: true,
		},
		{
			name:    "invalid from timestamp rejected",
			req:     CollectorEventsFetchRequest{From: "not-a-timestamp"},
			wantErr: true,
		},
		{
			name: "from after to rejected",
			req: CollectorEventsFetchRequest{
				From: "2026-01-02T00:00:00Z",
				To:   "2026-01-01T00:00:00Z",
			},
			wantErr: true,
		},
		{
			name: "after cursor combined with offset rejected",
			req: CollectorEventsFetchRequest{
				After:  &CollectorEventCursor{Timestamp: "2026-01-01T00:00:00Z", EventID: "evt-1"},
				Offset: 10,
			},
			wantErr: true,
		},
		{
			name: "after cursor combined with desc order rejected",
			req: CollectorEventsFetchRequest{
				After: &CollectorEventCursor{Timestamp: "2026-01-01T00:00:00Z", EventID: "evt-1"},
				Order: CollectorEventsOrderDesc,
			},
			wantErr: true,
		},
		{
			name: "after event_id without timestamp rejected",
			req: CollectorEventsFetchRequest{
				After: &CollectorEventCursor{EventID: "evt-1"},
			},
			wantErr: true,
		},
		{
			name: "min duration greater than max rejected",
			req: CollectorEventsFetchRequest{
				MinDurationMs: &maxDur,
				MaxDurationMs: &minDur,
			},
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.req.Validate()
			if tc.wantErr && err == nil {
				t.Fatalf("expected error, got nil")
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

func TestCollectorEventsFetchResponseValidateAndJSONRoundTrip(t *testing.T) {
	resp := CollectorEventsFetchResponse{
		SchemaVersion: CollectorEventsFetchSchemaVersionV1,
		Connection:    "primary",
		Backend:       "duckdb",
		StorageMode:   CollectorEventsStorageModeRaw,
		Events: []map[string]any{
			{
				"schema_version": "v1",
				"event_version":  "v1",
				"event_id":       "evt-1",
				"timestamp":      "2026-01-01T00:00:01Z",
				"service":        "checkout",
				"event":          "checkout.request",
				"kind":           "event",
			},
		},
		Count:   1,
		HasMore: true,
		NextCursor: &CollectorEventCursor{
			Timestamp: "2026-01-01T00:00:01Z",
			EventID:   "evt-1",
		},
		DurationMS: 4,
	}
	if err := resp.Validate(); err != nil {
		t.Fatalf("valid response failed validation: %v", err)
	}

	encoded, err := json.Marshal(resp)
	if err != nil {
		t.Fatalf("marshal response: %v", err)
	}
	var decoded CollectorEventsFetchResponse
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatalf("unmarshal response: %v", err)
	}
	if err := decoded.Validate(); err != nil {
		t.Fatalf("round-tripped response failed validation: %v", err)
	}

	badVersion := resp
	badVersion.SchemaVersion = "v2"
	if err := badVersion.Validate(); err == nil {
		t.Fatal("expected unsupported schema_version error")
	}

	badCount := resp
	badCount.Count = 2
	if err := badCount.Validate(); err == nil {
		t.Fatal("expected count mismatch error")
	}

	nilEvents := resp
	nilEvents.Events = nil
	nilEvents.Count = 0
	if err := nilEvents.Validate(); err == nil {
		t.Fatal("expected nil events error")
	}
}
