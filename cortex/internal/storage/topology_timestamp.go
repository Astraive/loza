package storage

import (
	"fmt"
	"time"
)

// parseTopologyTimestamp returns the UTC, microsecond-precision instant used by
// topology TIMESTAMP WITHOUT TIME ZONE columns. UTC wall fields must be bound so
// PostgreSQL drivers do not discard an input offset and compare local wall time.
func parseTopologyTimestamp(timestamp string) (time.Time, error) {
	ts, err := time.Parse(time.RFC3339Nano, timestamp)
	if err != nil {
		return time.Time{}, fmt.Errorf("invalid timestamp %q: %w", timestamp, err)
	}
	return ts.UTC().Round(time.Microsecond), nil
}
