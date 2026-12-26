package contracts

import (
	"fmt"
	"math"
	"strings"
	"time"
)

const (
	// CollectorEventsFetchPathV1 is the versioned Collector HTTP endpoint path
	// for canonical wide-event catch-up and filtered lookups.
	CollectorEventsFetchPathV1 = "/v1/events/fetch"

	// CollectorEventsFetchSchemaVersionV1 identifies version 1 of the canonical
	// event fetch response envelope.
	CollectorEventsFetchSchemaVersionV1 = "v1"

	// DefaultCollectorEventsFetchLimit is applied when a request omits limit.
	DefaultCollectorEventsFetchLimit = 100

	// MaxCollectorEventsFetchLimit bounds the maximum number of canonical events
	// returned per fetch request.
	MaxCollectorEventsFetchLimit = 1000

	// CollectorEventsOrderAsc orders results by (timestamp ASC, event_id ASC).
	CollectorEventsOrderAsc = "asc"

	// CollectorEventsOrderDesc orders results by (timestamp DESC, event_id DESC).
	CollectorEventsOrderDesc = "desc"

	// CollectorEventsStorageModeRaw indicates canonical events were loaded from
	// the connection's raw JSON payload column.
	CollectorEventsStorageModeRaw = "raw"

	// CollectorEventsStorageModeProjected indicates canonical events were
	// synthesized from projected columns because store_raw is disabled.
	CollectorEventsStorageModeProjected = "projected"
)

// CollectorEventCursor identifies a deterministic catch-up position ordered by
// (timestamp, event_id).
type CollectorEventCursor struct {
	Timestamp string `json:"timestamp,omitempty"`
	EventID   string `json:"event_id,omitempty"`
}

// CollectorEventsFetchRequest is the shared request contract for
// POST /v1/events/fetch (and /collectors/{collector}/v1/events/fetch).
type CollectorEventsFetchRequest struct {
	Connection    string                `json:"connection,omitempty"`
	EventID       string                `json:"event_id,omitempty"`
	TraceID       string                `json:"trace_id,omitempty"`
	IncidentID    string                `json:"incident_id,omitempty"`
	Service       string                `json:"service,omitempty"`
	Event         string                `json:"event,omitempty"`
	Outcome       string                `json:"outcome,omitempty"`
	Level         string                `json:"level,omitempty"`
	Environment   string                `json:"environment,omitempty"`
	Release       string                `json:"release,omitempty"`
	MinDurationMs *float64              `json:"min_duration_ms,omitempty"`
	MaxDurationMs *float64              `json:"max_duration_ms,omitempty"`
	From          string                `json:"from,omitempty"`
	To            string                `json:"to,omitempty"`
	After         *CollectorEventCursor `json:"after,omitempty"`
	Order         string                `json:"order,omitempty"`
	Limit         int                   `json:"limit,omitempty"`
	Offset        int                   `json:"offset,omitempty"`
}

// CollectorEventsFetchResponse is the shared response contract for
// POST /v1/events/fetch (and /collectors/{collector}/v1/events/fetch).
type CollectorEventsFetchResponse struct {
	SchemaVersion string                `json:"schema_version"`
	Connection    string                `json:"connection,omitempty"`
	Backend       string                `json:"backend,omitempty"`
	StorageMode   string                `json:"storage_mode,omitempty"`
	Events        []map[string]any      `json:"events"`
	Count         int                   `json:"count"`
	HasMore       bool                  `json:"has_more"`
	NextCursor    *CollectorEventCursor `json:"next_cursor,omitempty"`
	DurationMS    int64                 `json:"duration_ms"`
}

// Validate checks that the fetch request satisfies the shared transport contract.
func (r CollectorEventsFetchRequest) Validate() error {
	if r.Limit < 0 || r.Limit > MaxCollectorEventsFetchLimit {
		return fmt.Errorf("limit must be between 0 and %d", MaxCollectorEventsFetchLimit)
	}
	if r.Offset < 0 {
		return fmt.Errorf("offset must be non-negative")
	}

	order := strings.ToLower(strings.TrimSpace(r.Order))
	switch order {
	case "", CollectorEventsOrderAsc, CollectorEventsOrderDesc:
	default:
		return fmt.Errorf("unsupported order %q: must be %q or %q", r.Order, CollectorEventsOrderAsc, CollectorEventsOrderDesc)
	}

	var fromTime, toTime time.Time
	var err error
	if ts := strings.TrimSpace(r.From); ts != "" {
		fromTime, err = parseContractTimestamp(ts)
		if err != nil {
			return fmt.Errorf("invalid from timestamp: %w", err)
		}
	}
	if ts := strings.TrimSpace(r.To); ts != "" {
		toTime, err = parseContractTimestamp(ts)
		if err != nil {
			return fmt.Errorf("invalid to timestamp: %w", err)
		}
	}
	if !fromTime.IsZero() && !toTime.IsZero() && fromTime.After(toTime) {
		return fmt.Errorf("from timestamp must not be after to timestamp")
	}

	if r.MinDurationMs != nil && (math.IsNaN(*r.MinDurationMs) || math.IsInf(*r.MinDurationMs, 0)) {
		return fmt.Errorf("min_duration_ms must be finite")
	}
	if r.MaxDurationMs != nil && (math.IsNaN(*r.MaxDurationMs) || math.IsInf(*r.MaxDurationMs, 0)) {
		return fmt.Errorf("max_duration_ms must be finite")
	}
	if r.MinDurationMs != nil && r.MaxDurationMs != nil && *r.MinDurationMs > *r.MaxDurationMs {
		return fmt.Errorf("min_duration_ms must not exceed max_duration_ms")
	}

	if r.After != nil {
		afterTS := strings.TrimSpace(r.After.Timestamp)
		afterID := strings.TrimSpace(r.After.EventID)
		if afterTS == "" && afterID != "" {
			return fmt.Errorf("after.timestamp is required when after.event_id is set")
		}
		if afterTS != "" {
			if _, err := parseContractTimestamp(afterTS); err != nil {
				return fmt.Errorf("invalid after.timestamp: %w", err)
			}
			if r.Offset > 0 {
				return fmt.Errorf("after cursor cannot be combined with offset")
			}
			if order == CollectorEventsOrderDesc {
				return fmt.Errorf("after cursor requires ascending order")
			}
		}
	}

	return nil
}

// Validate checks that the fetch response satisfies the shared transport contract.
func (r CollectorEventsFetchResponse) Validate() error {
	if strings.TrimSpace(r.SchemaVersion) != CollectorEventsFetchSchemaVersionV1 {
		return fmt.Errorf("unsupported schema_version %q: want %q", r.SchemaVersion, CollectorEventsFetchSchemaVersionV1)
	}
	if r.Events == nil {
		return fmt.Errorf("events array is required")
	}
	if r.Count != len(r.Events) {
		return fmt.Errorf("count %d does not match events length %d", r.Count, len(r.Events))
	}
	if r.StorageMode != "" && r.StorageMode != CollectorEventsStorageModeRaw && r.StorageMode != CollectorEventsStorageModeProjected {
		return fmt.Errorf("unsupported storage_mode %q", r.StorageMode)
	}
	if r.NextCursor != nil && strings.TrimSpace(r.NextCursor.Timestamp) != "" {
		if _, err := parseContractTimestamp(strings.TrimSpace(r.NextCursor.Timestamp)); err != nil {
			return fmt.Errorf("invalid next_cursor.timestamp: %w", err)
		}
	}
	return nil
}

func parseContractTimestamp(value string) (time.Time, error) {
	if t, err := time.Parse(time.RFC3339Nano, value); err == nil {
		return t.UTC(), nil
	}
	if t, err := time.Parse("2006-01-02T15:04:05", value); err == nil {
		return t.UTC(), nil
	}
	return time.Time{}, fmt.Errorf("expected RFC3339 timestamp, got %q", value)
}
