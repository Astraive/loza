package topology

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/astraive/loza/cortex/internal/models"
	"github.com/astraive/loza/cortex/internal/storage"
)

// AliasCallback is called when a service alias is registered.
type AliasCallback func(ctx context.Context, from, to string, validFrom time.Time)

type Resolver struct {
	topologyStore storage.TopologyStore
	mu            sync.RWMutex
	callbacks     []AliasCallback
}

func NewResolver(store storage.TopologyStore) *Resolver {
	return &Resolver{topologyStore: store}
}

// aliasTimestamp normalizes timestamps to the microsecond precision supported by
// the topology stores.
func aliasTimestamp(t time.Time) time.Time {
	return t.UTC().Round(time.Microsecond)
}

// aliasID builds a deterministic, unique ID for a service alias. The versioned
// length-prefixed name fields and the validity window form an unambiguous ID.
func aliasID(from, to string, validFrom time.Time, validTo *time.Time) string {
	fromID := aliasTimestamp(validFrom).Format(time.RFC3339Nano)
	toID := "open"
	if validTo != nil {
		toID = aliasTimestamp(*validTo).Format(time.RFC3339Nano)
	}
	return fmt.Sprintf("v2:%d:%s:%d:%s:%s:%s", len(from), from, len(to), to, fromID, toID)
}
func legacyAliasID(from, to string, validFrom time.Time, validTo *time.Time) string {
	if validTo != nil {
		return fmt.Sprintf("%s->%s-%d-%d", from, to, validFrom.Unix(), validTo.Unix())
	}
	return fmt.Sprintf("%s->%s-%d-open", from, to, validFrom.Unix())
}

func sameAliasWindow(existing *models.ServiceAlias, from, to string, validFrom time.Time, validTo *time.Time) bool {
	if existing.Alias != from || existing.Canonical != to || !aliasTimestamp(existing.ValidFrom).Equal(aliasTimestamp(validFrom)) {
		return false
	}
	if existing.ValidTo == nil || validTo == nil {
		return existing.ValidTo == nil && validTo == nil
	}
	return aliasTimestamp(*existing.ValidTo).Equal(aliasTimestamp(*validTo))
}
func sameLegacyTimestampPrecision(a, b time.Time) bool {
	return a.Round(time.Microsecond).Nanosecond() == b.Round(time.Microsecond).Nanosecond()
}

func sameLegacyAliasWindow(existing *models.ServiceAlias, from, to string, validFrom time.Time, validTo *time.Time, id string) bool {
	if existing.ID != id || existing.Alias != from || existing.Canonical != to || !sameLegacyTimestampPrecision(existing.ValidFrom, validFrom) {
		return false
	}
	if existing.ValidTo == nil || validTo == nil {
		return existing.ValidTo == nil && validTo == nil
	}
	return sameLegacyTimestampPrecision(*existing.ValidTo, *validTo)
}

// parseCanonicalUnixSecond accepts only the exact decimal representation emitted
// by the v1 alias ID formatter.
func parseCanonicalUnixSecond(raw string) (int64, bool) {
	seconds, err := strconv.ParseInt(raw, 10, 64)
	return seconds, err == nil && strconv.FormatInt(seconds, 10) == raw
}

// parseLegacyAliasID recovers v1 Unix-second components. Persisted timestamp
// fractions complete the absolute bounds used for overlap checks.
func parseLegacyAliasID(alias, canonical, id string) (int64, *int64, bool) {
	prefix := fmt.Sprintf("%s->%s-", alias, canonical)
	if !strings.HasPrefix(id, prefix) {
		return 0, nil, false
	}
	suffix := strings.TrimPrefix(id, prefix)
	if strings.HasSuffix(suffix, "-open") {
		start, ok := parseCanonicalUnixSecond(strings.TrimSuffix(suffix, "-open"))
		return start, nil, ok
	}

	var start, end int64
	matches := 0
	for i := 1; i < len(suffix); i++ {
		if suffix[i] != '-' {
			continue
		}
		parsedStart, startOK := parseCanonicalUnixSecond(suffix[:i])
		parsedEnd, endOK := parseCanonicalUnixSecond(suffix[i+1:])
		if startOK && endOK {
			start, end = parsedStart, parsedEnd
			matches++
		}
	}
	if matches != 1 {
		return 0, nil, false
	}
	return start, &end, true
}

func aliasBoundsForOverlap(existing *models.ServiceAlias) (time.Time, *time.Time, bool) {
	if existing.ID == aliasID(existing.Alias, existing.Canonical, existing.ValidFrom, existing.ValidTo) {
		from := aliasTimestamp(existing.ValidFrom)
		if existing.ValidTo == nil {
			return from, nil, true
		}
		to := aliasTimestamp(*existing.ValidTo)
		return from, &to, true
	}

	fromSeconds, toSeconds, ok := parseLegacyAliasID(existing.Alias, existing.Canonical, existing.ID)
	if !ok || (toSeconds == nil) != (existing.ValidTo == nil) {
		return time.Time{}, nil, false
	}
	from := time.Unix(fromSeconds, int64(existing.ValidFrom.Nanosecond())).UTC()
	if toSeconds == nil {
		return from, nil, true
	}
	to := time.Unix(*toSeconds, int64(existing.ValidTo.Nanosecond())).UTC()
	if existing.ValidTo.Nanosecond() == 0 {
		// A zero stored fraction may have rounded up from the prior second;
		// widen conservatively because v1 IDs retain the pre-rounding Unix second.
		to = to.Add(time.Second)
	}
	return from, &to, true
}

// RegisterCallback adds a callback that fires when a new alias is registered.
func (r *Resolver) RegisterCallback(cb AliasCallback) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.callbacks = append(r.callbacks, cb)
}

func (r *Resolver) ResolveService(ctx context.Context, alias string, timestamp time.Time) (string, error) {
	aliasObj, err := r.topologyStore.GetAlias(ctx, alias, timestamp.Format(time.RFC3339Nano))
	if err != nil {
		// resolution. Genuine store failures must be surfaced so callers can
		// distinguish a missing alias from an outage instead of silently
		// routing on the unresolved name.
		if errors.Is(err, sql.ErrNoRows) || errors.Is(err, storage.ErrNotFound) {
			return alias, nil
		}
		return "", err
	}
	return aliasObj.Canonical, nil
}

func (r *Resolver) RegisterAlias(ctx context.Context, from string, to string, validFrom time.Time, validTo *time.Time) error {
	if validTo != nil && !validFrom.Before(*validTo) {
		return fmt.Errorf("valid_from must be before valid_to")
	}
	legacyID := legacyAliasID(from, to, validFrom, validTo)
	legacyValidFrom, legacyValidTo := validFrom, validTo
	if validTo != nil {
		originalValidTo := *validTo
		legacyValidTo = &originalValidTo
	}
	validFrom = aliasTimestamp(validFrom)
	if validTo != nil {
		normalizedValidTo := aliasTimestamp(*validTo)
		validTo = &normalizedValidTo
	}
	if validTo != nil && !validFrom.Before(*validTo) {
		return fmt.Errorf("valid_from must be before valid_to")
	}
	existingAliases, err := r.topologyStore.GetHistory(ctx, from)
	if err != nil {
		return fmt.Errorf("verify alias history for service %s: %w", from, err)
	}
	for _, existing := range existingAliases {
		if sameLegacyAliasWindow(existing, from, to, legacyValidFrom, legacyValidTo, legacyID) {
			// Older stores persisted the caller's wall-clock bounds; the legacy
			// ID is based on instants, so match it before normalizing the input.
			return nil
		}
		if existing.ID == aliasID(existing.Alias, existing.Canonical, existing.ValidFrom, existing.ValidTo) &&
			sameAliasWindow(existing, from, to, validFrom, validTo) {
			// Reuse a matching v2 record instead of inserting a duplicate.
			// Its UTC bounds are already canonical at storage precision.
			return nil
		}
		if existing.Canonical == to {
			continue
		}
		existingFrom, existingTo, knownBounds := aliasBoundsForOverlap(existing)
		if !knownBounds {
			// Unknown/custom IDs do not reveal whether naive timestamps are UTC
			// or legacy wall time; fail closed rather than assume UTC.
			return fmt.Errorf("cannot verify validity window for existing alias of service %s", from)
		}
		if aliasPeriodsOverlap(existingFrom, existingTo, validFrom, validTo) {
			return fmt.Errorf("overlapping alias period for service %s", from)
		}
	}

	alias := &models.ServiceAlias{
		ID:        aliasID(from, to, validFrom, validTo),
		Alias:     from,
		Canonical: to,
		ValidFrom: validFrom,
		ValidTo:   validTo,
	}

	if err := r.topologyStore.SaveAlias(ctx, alias); err != nil {
		return err
	}

	// Snapshot the callbacks under the read lock so concurrent registrations
	// cannot race with iteration. Invoke them after releasing the lock because
	// a callback may itself register another callback.
	r.mu.RLock()
	callbacks := append([]AliasCallback(nil), r.callbacks...)
	r.mu.RUnlock()

	for _, cb := range callbacks {
		cb(ctx, from, to, validFrom)
	}

	return nil
}

// aliasPeriodsOverlap reports whether two alias validity periods intersect.
// A nil bound denotes an open-ended period (no end / no known start). Periods
// are treated as half-open intervals, so touching endpoints do not overlap.
func aliasPeriodsOverlap(fromA time.Time, toA *time.Time, fromB time.Time, toB *time.Time) bool {
	// a.from < b.to (an open-ended b has no upper bound)
	if toB != nil && !fromA.Before(*toB) {
		return false
	}
	// b.from < a.to (an open-ended a has no upper bound)
	if toA != nil && !fromB.Before(*toA) {
		return false
	}
	return true
}

func (r *Resolver) GetServiceHistory(ctx context.Context, service string) ([]*models.ServiceAlias, error) {
	aliases, err := r.topologyStore.GetHistory(ctx, service)
	if err != nil {
		return nil, err
	}

	if len(aliases) == 0 {
		return []*models.ServiceAlias{
			{
				Alias:     service,
				Canonical: service,
				ValidFrom: time.Time{},
			},
		}, nil
	}

	return aliases, nil
}
