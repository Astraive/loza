package topology

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/astraive/loza/cortex/internal/models"
	"github.com/astraive/loza/cortex/internal/storage"
)

type fakeTopologyStore struct {
	aliasByKey map[string]*models.ServiceAlias
	history    map[string][]*models.ServiceAlias
	historyErr error
	saved      []*models.ServiceAlias
	aliasErr   error
}

func (f *fakeTopologyStore) SaveAlias(_ context.Context, alias *models.ServiceAlias) error {
	f.saved = append(f.saved, alias)
	return nil
}

func (f *fakeTopologyStore) GetAlias(_ context.Context, alias string, timestamp string) (*models.ServiceAlias, error) {
	if f.aliasErr != nil {
		return nil, f.aliasErr
	}
	if item, ok := f.aliasByKey[alias+"|"+timestamp]; ok {
		return item, nil
	}
	return nil, sql.ErrNoRows
}

func (f *fakeTopologyStore) GetHistory(_ context.Context, service string) ([]*models.ServiceAlias, error) {
	if f.historyErr != nil {
		return nil, f.historyErr
	}
	if h, ok := f.history[service]; ok {
		return h, nil
	}
	return nil, nil
}

func TestResolveService(t *testing.T) {
	ts := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	store := &fakeTopologyStore{
		aliasByKey: map[string]*models.ServiceAlias{
			"svc-a|" + ts.Format(time.RFC3339): {Canonical: "svc-b"},
		},
	}
	resolver := NewResolver(store)

	got, err := resolver.ResolveService(context.Background(), "svc-a", ts)
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	if got != "svc-b" {
		t.Fatalf("expected canonical service, got %s", got)
	}
}
func TestResolveServicePreservesSubsecondTimestampAndOffset(t *testing.T) {
	ts := time.Date(2026, 1, 1, 0, 0, 0, 123_456_789, time.FixedZone("offset", 2*60*60))
	store := &fakeTopologyStore{
		aliasByKey: map[string]*models.ServiceAlias{
			"svc-a|" + ts.Format(time.RFC3339Nano): {Canonical: "svc-b"},
		},
	}
	resolver := NewResolver(store)

	got, err := resolver.ResolveService(context.Background(), "svc-a", ts)
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	if got != "svc-b" {
		t.Fatalf("expected canonical service, got %s", got)
	}
}
func TestRegisterAliasPreservesDistinctMicrosecondWindows(t *testing.T) {
	validFrom := time.Date(2026, 1, 1, 0, 0, 0, 900, time.FixedZone("offset", 2*60*60))
	validTo1 := validFrom.Add(time.Second).Add(100 * time.Microsecond)
	validTo2 := validFrom.Add(time.Second).Add(900 * time.Microsecond)
	store := &fakeTopologyStore{history: map[string][]*models.ServiceAlias{}}
	resolver := NewResolver(store)

	for _, validTo := range []*time.Time{&validTo1, &validTo2} {
		if err := resolver.RegisterAlias(context.Background(), "svc-a", "svc-b", validFrom, validTo); err != nil {
			t.Fatalf("register alias ending at %s: %v", validTo, err)
		}
	}
	if len(store.saved) != 2 {
		t.Fatalf("expected two saved aliases, got %d", len(store.saved))
	}
	if store.saved[0].ID == store.saved[1].ID {
		t.Fatalf("distinct microsecond windows produced colliding ID %q", store.saved[0].ID)
	}
	for i, validTo := range []*time.Time{&validTo1, &validTo2} {
		saved := store.saved[i]
		if !saved.ValidFrom.Equal(aliasTimestamp(validFrom)) || saved.ValidFrom.Location() != time.UTC {
			t.Errorf("saved valid_from = %s (%s), want normalized UTC %s", saved.ValidFrom, saved.ValidFrom.Location(), aliasTimestamp(validFrom))
		}
		if saved.ValidTo == nil || !saved.ValidTo.Equal(aliasTimestamp(*validTo)) || saved.ValidTo.Location() != time.UTC {
			t.Errorf("saved valid_to = %v, want normalized UTC %s", saved.ValidTo, aliasTimestamp(*validTo))
		}
	}
}

func TestResolveServiceNotFoundFallsBackToAlias(t *testing.T) {
	ts := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	tests := []struct {
		name string
		err  error
	}{
		{name: "no rows", err: sql.ErrNoRows},
		{name: "wrapped no rows", err: fmt.Errorf("lookup: %w", sql.ErrNoRows)},
		{name: "storage not found", err: storage.ErrNotFound},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			resolver := NewResolver(&fakeTopologyStore{aliasErr: tt.err})
			got, err := resolver.ResolveService(context.Background(), "svc-a", ts)
			if err != nil {
				t.Fatalf("resolve: %v", err)
			}
			if got != "svc-a" {
				t.Fatalf("expected original alias as identity fallback, got %s", got)
			}
		})
	}
}

func TestResolveServicePropagatesStorageError(t *testing.T) {
	ts := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	storeErr := errors.New("db connection lost")
	resolver := NewResolver(&fakeTopologyStore{aliasErr: storeErr})

	got, err := resolver.ResolveService(context.Background(), "svc-a", ts)
	if !errors.Is(err, storeErr) {
		t.Fatalf("expected storage error to be propagated, got %v", err)
	}
	if got != "" {
		t.Fatalf("expected empty result on error, got %s", got)
	}
}

func TestRegisterAliasAndHistory(t *testing.T) {
	store := &fakeTopologyStore{
		history: map[string][]*models.ServiceAlias{},
	}
	resolver := NewResolver(store)
	from := "svc-a"
	to := "svc-b"
	validFrom := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	if err := resolver.RegisterAlias(context.Background(), from, to, validFrom, nil); err != nil {
		t.Fatalf("register alias: %v", err)
	}
	if len(store.saved) != 1 {
		t.Fatalf("expected one saved alias, got %d", len(store.saved))
	}

	history, err := resolver.GetServiceHistory(context.Background(), "svc-a")
	if err != nil {
		t.Fatalf("history: %v", err)
	}
	if len(history) != 1 || history[0].Alias != "svc-a" || history[0].Canonical != "svc-a" {
		t.Fatalf("unexpected history fallback: %+v", history)
	}
}
func TestRegisterAliasRejectsReversedAndCollapsedWindows(t *testing.T) {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	tests := []struct {
		name      string
		validFrom time.Time
		validTo   time.Time
	}{
		{
			name:      "reversed raw bounds that round equal",
			validFrom: base.Add(400 * time.Nanosecond),
			validTo:   base.Add(300 * time.Nanosecond),
		},
		{
			name:      "valid raw bounds that collapse after rounding",
			validFrom: base.Add(100 * time.Nanosecond),
			validTo:   base.Add(200 * time.Nanosecond),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := &fakeTopologyStore{history: map[string][]*models.ServiceAlias{}}
			resolver := NewResolver(store)
			if err := resolver.RegisterAlias(context.Background(), "svc-a", "svc-b", tt.validFrom, &tt.validTo); err == nil {
				t.Fatal("RegisterAlias succeeded for a reversed or empty validity window")
			}
			if len(store.saved) != 0 {
				t.Fatalf("invalid window saved %d aliases", len(store.saved))
			}
		})
	}
}

func TestGetServiceHistoryFallback(t *testing.T) {
	resolver := NewResolver(&fakeTopologyStore{history: map[string][]*models.ServiceAlias{}})
	got, err := resolver.GetServiceHistory(context.Background(), "svc-x")
	if err != nil {
		t.Fatalf("history: %v", err)
	}
	if len(got) != 1 || got[0].Alias != "svc-x" || got[0].Canonical != "svc-x" {
		t.Fatalf("unexpected fallback history: %+v", got)
	}
}

func TestRegisterAliasRejectsOverlaps(t *testing.T) {
	validFrom := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	overlapTo := validFrom.Add(time.Hour)
	store := &fakeTopologyStore{
		history: map[string][]*models.ServiceAlias{
			"svc-a": {
				{Canonical: "svc-b", ValidTo: &overlapTo},
			},
		},
	}
	resolver := NewResolver(store)
	if err := resolver.RegisterAlias(context.Background(), "svc-a", "svc-c", validFrom, nil); err == nil {
		t.Fatal("expected overlap error")
	}
}

func TestCallbacksFireOnRegisterAlias(t *testing.T) {
	resolver := NewResolver(&fakeTopologyStore{history: map[string][]*models.ServiceAlias{}})

	var fired []string
	const callbackCount = 5
	for i := 0; i < callbackCount; i++ {
		resolver.RegisterCallback(func(_ context.Context, from, to string, _ time.Time) {
			fired = append(fired, from+"->"+to)
		})
	}

	validFrom := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	if err := resolver.RegisterAlias(context.Background(), "svc-a", "svc-b", validFrom, nil); err != nil {
		t.Fatalf("register alias: %v", err)
	}
	if len(fired) != callbackCount {
		t.Fatalf("expected %d callbacks to fire, got %d", callbackCount, len(fired))
	}
	for _, got := range fired {
		if got != "svc-a->svc-b" {
			t.Fatalf("unexpected callback arguments: %s", got)
		}
	}
}

func TestCallbackCanRegisterCallback(t *testing.T) {
	resolver := NewResolver(&fakeTopologyStore{history: map[string][]*models.ServiceAlias{}})

	fired := 0
	resolver.RegisterCallback(func(_ context.Context, _, _ string, _ time.Time) {
		fired++
		// A callback that registers another callback must not deadlock: the
		// callbacks slice must not be locked while they are invoked.
		resolver.RegisterCallback(func(context.Context, string, string, time.Time) {})
	})

	validFrom := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	if err := resolver.RegisterAlias(context.Background(), "svc-a", "svc-b", validFrom, nil); err != nil {
		t.Fatalf("register alias: %v", err)
	}
	if fired != 1 {
		t.Fatalf("expected one callback invocation, got %d", fired)
	}
}

func TestCallbacksConcurrentWithAliasRegistration(t *testing.T) {
	resolver := NewResolver(&fakeTopologyStore{history: map[string][]*models.ServiceAlias{}})
	validFrom := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resolver.RegisterCallback(func(context.Context, string, string, time.Time) {})
		}()
	}

	// A single alias-registration goroutine iterates the callbacks slice while
	// the goroutines above append to it; under -race this is the reported race.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 50; i++ {
			if err := resolver.RegisterAlias(context.Background(), "svc-a", "svc-b", validFrom, nil); err != nil {
				t.Errorf("register alias: %v", err)
				return
			}
		}
	}()

	wg.Wait()
}

func TestRegisterAliasOverlapChecksFullIntervals(t *testing.T) {
	day := 24 * time.Hour
	base := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	at := func(d time.Duration) time.Time { return base.Add(d) }

	tests := []struct {
		name         string
		existingFrom time.Time
		existingTo   *time.Time
		newFrom      time.Time
		newTo        *time.Time
		wantOverlap  bool
	}{
		{
			name:         "genuine partial overlap is rejected",
			existingFrom: at(0), existingTo: ptrTime(at(10 * day)),
			newFrom: at(5 * day), newTo: ptrTime(at(20 * day)), wantOverlap: true,
		},
		{
			name:         "new alias entirely before existing is allowed",
			existingFrom: at(10 * day), existingTo: ptrTime(at(20 * day)),
			newFrom: at(0), newTo: ptrTime(at(2 * day)), wantOverlap: false,
		},
		{
			name:         "new alias ending before open-ended existing starts is allowed",
			existingFrom: at(10 * day), existingTo: nil,
			newFrom: at(0), newTo: ptrTime(at(2 * day)), wantOverlap: false,
		},
		{
			name:         "existing alias entirely before new open-ended alias is allowed",
			existingFrom: at(0), existingTo: ptrTime(at(2 * day)),
			newFrom: at(5 * day), newTo: nil, wantOverlap: false,
		},
		{
			name:         "touching endpoints do not overlap",
			existingFrom: at(0), existingTo: ptrTime(at(10 * day)),
			newFrom: at(10 * day), newTo: ptrTime(at(20 * day)), wantOverlap: false,
		},
		{
			name:         "open-ended existing still blocks a later alias",
			existingFrom: at(0), existingTo: nil,
			newFrom: at(5 * day), newTo: nil, wantOverlap: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := &fakeTopologyStore{
				history: map[string][]*models.ServiceAlias{
					"svc-a": {
						{ID: aliasID("svc-a", "svc-b", tt.existingFrom, tt.existingTo), Alias: "svc-a", Canonical: "svc-b", ValidFrom: tt.existingFrom, ValidTo: tt.existingTo},
					},
				},
			}
			resolver := NewResolver(store)
			err := resolver.RegisterAlias(context.Background(), "svc-a", "svc-c", tt.newFrom, tt.newTo)
			if tt.wantOverlap {
				if err == nil {
					t.Fatal("expected overlap error, got nil")
				}
				return
			}
			if err != nil {
				t.Fatalf("expected registration to succeed, got: %v", err)
			}
		})
	}
}

func ptrTime(t time.Time) *time.Time { return &t }

func TestRegisterAliasFailsWhenHistoryLookupFails(t *testing.T) {
	historyErr := errors.New("history store unavailable")
	store := &fakeTopologyStore{historyErr: historyErr}
	resolver := NewResolver(store)
	validFrom := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	err := resolver.RegisterAlias(context.Background(), "svc-a", "svc-c", validFrom, nil)
	if !errors.Is(err, historyErr) {
		t.Fatalf("expected wrapped history error, got %v", err)
	}
	if len(store.saved) != 0 {
		t.Fatalf("alias must not be saved when history cannot be verified, got %d saved", len(store.saved))
	}
}

func TestAliasIDSeparatesNamesContainingDelimiters(t *testing.T) {
	validFrom := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	validTo := validFrom.Add(time.Hour)

	leftID := aliasID("svc", "a->b", validFrom, &validTo)
	rightID := aliasID("svc->a", "b", validFrom, &validTo)
	if leftID == rightID {
		t.Fatalf("distinct alias names produced identical ID %q", leftID)
	}
}

func TestAliasIDUsesStorageTimestampPrecision(t *testing.T) {
	validFrom := time.Date(2026, 1, 1, 0, 0, 0, 100, time.UTC)
	validTo := validFrom.Add(time.Hour)
	equivalentFrom := validFrom.Add(200 * time.Nanosecond)
	equivalentTo := validTo.Add(200 * time.Nanosecond)

	if got, want := aliasID("svc-a", "svc-b", validFrom, &validTo),
		aliasID("svc-a", "svc-b", equivalentFrom, &equivalentTo); got != want {
		t.Fatalf("timestamps collapsing to the same stored microsecond produced different IDs: %q != %q", got, want)
	}
}

func TestRegisterAliasReusesLegacyIDForExistingWindow(t *testing.T) {
	validFrom := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	validTo := validFrom.Add(time.Hour)
	legacy := &models.ServiceAlias{
		ID:        fmt.Sprintf("svc-a->svc-b-%d-%d", validFrom.Unix(), validTo.Unix()),
		Alias:     "svc-a",
		Canonical: "svc-b",
		ValidFrom: validFrom,
		ValidTo:   &validTo,
	}
	store := &fakeTopologyStore{
		history: map[string][]*models.ServiceAlias{"svc-a": {legacy}},
	}
	resolver := NewResolver(store)

	if err := resolver.RegisterAlias(context.Background(), "svc-a", "svc-b", validFrom, &validTo); err != nil {
		t.Fatalf("re-register existing alias: %v", err)
	}
	if len(store.saved) != 0 {
		t.Fatalf("re-registering existing legacy alias inserted %d duplicate records", len(store.saved))
	}
}
func TestRegisterAliasReusesLegacyOffsetWallTimeRecord(t *testing.T) {
	validFrom := time.Date(2026, 1, 1, 10, 30, 0, 0, time.FixedZone("offset", 2*60*60))
	validTo := validFrom.Add(time.Hour)
	// A TIMESTAMP WITHOUT TIME ZONE row from the old implementation retained
	// the caller's 10:30/11:30 wall-clock fields, not the UTC instants 08:30/09:30.
	legacyValidFrom := time.Date(2026, 1, 1, 10, 30, 0, 0, time.UTC)
	legacyValidTo := legacyValidFrom.Add(time.Hour)
	legacy := &models.ServiceAlias{
		ID:        fmt.Sprintf("svc-a->svc-b-%d-%d", validFrom.Unix(), validTo.Unix()),
		Alias:     "svc-a",
		Canonical: "svc-b",
		ValidFrom: legacyValidFrom,
		ValidTo:   &legacyValidTo,
	}
	store := &fakeTopologyStore{
		history: map[string][]*models.ServiceAlias{"svc-a": {legacy}},
	}
	resolver := NewResolver(store)

	if err := resolver.RegisterAlias(context.Background(), "svc-a", "svc-b", validFrom, &validTo); err != nil {
		t.Fatalf("re-register existing offset alias: %v", err)
	}
	// The same instant in UTC has a different wall time but the same legacy ID
	// and stored microsecond fraction.
	utcFrom, utcTo := validFrom.UTC(), validTo.UTC()
	if err := resolver.RegisterAlias(context.Background(), "svc-a", "svc-b", utcFrom, &utcTo); err != nil {
		t.Fatalf("re-register legacy offset alias in UTC: %v", err)
	}
	if len(store.saved) != 0 {
		t.Fatalf("re-registering equivalent legacy aliases inserted %d duplicate records", len(store.saved))
	}
}
func TestRegisterAliasDoesNotReuseLegacyIDForDifferentSubsecondWindow(t *testing.T) {
	existingFrom := time.Date(2026, 1, 1, 10, 30, 0, 100_000, time.FixedZone("offset", 2*60*60))
	existingTo := existingFrom.Add(time.Hour)
	requestedFrom := existingFrom.Add(800 * time.Microsecond)
	requestedTo := existingTo.Add(800 * time.Microsecond)
	// The legacy ID discarded fractions, but the stored wall-clock bounds did not.
	legacy := &models.ServiceAlias{
		ID:        fmt.Sprintf("svc-a->svc-b-%d-%d", existingFrom.Unix(), existingTo.Unix()),
		Alias:     "svc-a",
		Canonical: "svc-b",
		ValidFrom: time.Date(2026, 1, 1, 10, 30, 0, 100_000, time.UTC),
		ValidTo:   ptrTime(time.Date(2026, 1, 1, 11, 30, 0, 100_000, time.UTC)),
	}
	store := &fakeTopologyStore{
		history: map[string][]*models.ServiceAlias{"svc-a": {legacy}},
	}
	resolver := NewResolver(store)

	if err := resolver.RegisterAlias(context.Background(), "svc-a", "svc-b", requestedFrom, &requestedTo); err != nil {
		t.Fatalf("register distinct subsecond window: %v", err)
	}
	if len(store.saved) != 1 {
		t.Fatalf("distinct subsecond window sharing a legacy ID was not saved: got %d saves", len(store.saved))
	}
}
func TestRegisterAliasRejectsOverlapWithLegacyOffsetWindow(t *testing.T) {
	validFrom := time.Date(2026, 1, 1, 10, 30, 0, 0, time.FixedZone("offset", 2*60*60))
	validTo := validFrom.Add(time.Hour)
	// The legacy database row stores these original wall-clock fields, while
	// its v1 ID records the absolute UTC seconds.
	legacyValidFrom := time.Date(2026, 1, 1, 10, 30, 0, 0, time.UTC)
	legacyValidTo := legacyValidFrom.Add(time.Hour)
	legacy := &models.ServiceAlias{
		ID:        fmt.Sprintf("svc-a->svc-b-%d-%d", validFrom.Unix(), validTo.Unix()),
		Alias:     "svc-a",
		Canonical: "svc-b",
		ValidFrom: legacyValidFrom,
		ValidTo:   &legacyValidTo,
	}
	store := &fakeTopologyStore{
		history: map[string][]*models.ServiceAlias{"svc-a": {legacy}},
	}
	resolver := NewResolver(store)
	overlapFrom := time.Date(2026, 1, 1, 8, 45, 0, 0, time.UTC)
	overlapTo := time.Date(2026, 1, 1, 9, 15, 0, 0, time.UTC)

	err := resolver.RegisterAlias(context.Background(), "svc-a", "svc-c", overlapFrom, &overlapTo)
	if err == nil {
		t.Fatal("overlapping UTC alias was accepted alongside legacy +02:00 alias")
	}
	if len(store.saved) != 0 {
		t.Fatalf("overlapping alias saved %d records", len(store.saved))
	}
}
func TestParseLegacyAliasIDRequiresCanonicalUnixSeconds(t *testing.T) {
	tests := []struct {
		id   string
		want bool
	}{
		{id: "svc-a->svc-b-123-456", want: true},
		{id: "svc-a->svc-b-+123-456"},
		{id: "svc-a->svc-b-00123-456"},
		{id: "svc-a->svc-b-123-00456"},
		{id: "svc-a->svc-b-+123-open"},
	}
	for _, tt := range tests {
		_, _, got := parseLegacyAliasID("svc-a", "svc-b", tt.id)
		if got != tt.want {
			t.Errorf("parseLegacyAliasID(%q) valid = %v, want %v", tt.id, got, tt.want)
		}
	}
}

func TestRegisterAliasFailsClosedForNoncanonicalLegacyID(t *testing.T) {
	validFrom := time.Date(2026, 1, 1, 10, 30, 0, 0, time.FixedZone("offset", 2*60*60))
	validTo := validFrom.Add(time.Hour)
	legacy := &models.ServiceAlias{
		ID:        fmt.Sprintf("svc-a->svc-b-+%d-%d", validFrom.Unix(), validTo.Unix()),
		Alias:     "svc-a",
		Canonical: "svc-b",
		ValidFrom: time.Date(2026, 1, 1, 10, 30, 0, 0, time.UTC),
		ValidTo:   ptrTime(time.Date(2026, 1, 1, 11, 30, 0, 0, time.UTC)),
	}
	store := &fakeTopologyStore{
		history: map[string][]*models.ServiceAlias{"svc-a": {legacy}},
	}
	resolver := NewResolver(store)

	if err := resolver.RegisterAlias(context.Background(), "svc-a", "svc-c", validFrom, &validTo); err == nil {
		t.Fatal("registration succeeded with a noncanonical legacy ID")
	}
	if len(store.saved) != 0 {
		t.Fatalf("registration with an unrecognized legacy ID saved %d aliases", len(store.saved))
	}
}

func TestRegisterAliasRejectsOverlapWithLegacyRoundedEndRollover(t *testing.T) {
	validFrom := time.Date(2026, 1, 1, 10, 30, 0, 0, time.FixedZone("offset", 2*60*60))
	validTo := validFrom.Add(time.Hour - 100*time.Nanosecond)
	legacy := &models.ServiceAlias{
		ID:        fmt.Sprintf("svc-a->svc-b-%d-%d", validFrom.Unix(), validTo.Unix()),
		Alias:     "svc-a",
		Canonical: "svc-b",
		ValidFrom: time.Date(2026, 1, 1, 10, 30, 0, 0, time.UTC),
		ValidTo:   ptrTime(time.Date(2026, 1, 1, 11, 30, 0, 0, time.UTC)),
	}
	store := &fakeTopologyStore{
		history: map[string][]*models.ServiceAlias{"svc-a": {legacy}},
	}
	resolver := NewResolver(store)
	overlapFrom := time.Date(2026, 1, 1, 9, 29, 59, 500_000_000, time.UTC)
	overlapTo := time.Date(2026, 1, 1, 9, 30, 0, 500_000_000, time.UTC)

	if err := resolver.RegisterAlias(context.Background(), "svc-a", "svc-c", overlapFrom, &overlapTo); err == nil {
		t.Fatal("overlap after rounded legacy end rollover was accepted")
	}
	if len(store.saved) != 0 {
		t.Fatalf("overlapping alias saved %d records", len(store.saved))
	}
}

func TestRegisterAliasPreservesHalfOpenLegacyEndpoint(t *testing.T) {
	validFrom := time.Date(2026, 1, 1, 10, 30, 0, 0, time.FixedZone("offset", 2*60*60))
	validTo := time.Date(2026, 1, 1, 11, 30, 0, 1_000, time.FixedZone("offset", 2*60*60))
	legacy := &models.ServiceAlias{
		ID:        fmt.Sprintf("svc-a->svc-b-%d-%d", validFrom.Unix(), validTo.Unix()),
		Alias:     "svc-a",
		Canonical: "svc-b",
		ValidFrom: time.Date(2026, 1, 1, 10, 30, 0, 0, time.UTC),
		ValidTo:   ptrTime(time.Date(2026, 1, 1, 11, 30, 0, 1_000, time.UTC)),
	}
	store := &fakeTopologyStore{
		history: map[string][]*models.ServiceAlias{"svc-a": {legacy}},
	}
	resolver := NewResolver(store)
	touchingFrom := time.Date(2026, 1, 1, 9, 30, 0, 1_000, time.UTC)
	touchingTo := touchingFrom.Add(time.Hour)

	if err := resolver.RegisterAlias(context.Background(), "svc-a", "svc-c", touchingFrom, &touchingTo); err != nil {
		t.Fatalf("register alias touching legacy end: %v", err)
	}
	if len(store.saved) != 1 {
		t.Fatalf("touching alias saved %d records, want 1", len(store.saved))
	}
}

func TestAliasIDIncludesTimestampPrecision(t *testing.T) {
	validFrom := time.Date(2026, 1, 1, 0, 0, 0, 100_000_000, time.FixedZone("offset", 2*60*60))
	validTo1 := validFrom.Add(time.Hour).Add(100 * time.Millisecond)
	validTo2 := validFrom.Add(time.Hour).Add(900 * time.Millisecond)

	id1 := aliasID("svc-a", "svc-b", validFrom, &validTo1)
	id2 := aliasID("svc-a", "svc-b", validFrom, &validTo2)
	if id1 == id2 {
		t.Fatalf("valid_to values 100ms apart produced identical ID %q", id1)
	}

	// Preserve start precision too, even when the end of the window is unchanged.
	otherValidFrom := validFrom.Add(800 * time.Millisecond)
	startID := aliasID("svc-a", "svc-b", otherValidFrom, &validTo1)
	if id1 == startID {
		t.Fatalf("valid_from values differing by subsecond precision produced identical ID %q", id1)
	}

	// UTC normalization makes equivalent instants deterministic across zones.
	utcID := aliasID("svc-a", "svc-b", validFrom.UTC(), ptrTime(validTo1.UTC()))
	if id1 != utcID {
		t.Fatalf("equivalent instants produced different IDs: %q != %q", id1, utcID)
	}

	// An open-ended alias must not collide with a bounded one.
	openID := aliasID("svc-a", "svc-b", validFrom, nil)
	if openID == id1 || openID == id2 {
		t.Fatalf("open-ended alias ID %q collided with a bounded alias", openID)
	}
}

func TestRegisterAliasDistinctIDsForSubsecondValidityWindows(t *testing.T) {
	validFrom := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	validTo1 := validFrom.Add(time.Hour).Add(100 * time.Millisecond)
	validTo2 := validFrom.Add(time.Hour).Add(900 * time.Millisecond)
	store := &fakeTopologyStore{history: map[string][]*models.ServiceAlias{}}
	resolver := NewResolver(store)

	if err := resolver.RegisterAlias(context.Background(), "svc-a", "svc-b", validFrom, &validTo1); err != nil {
		t.Fatalf("register first alias: %v", err)
	}
	if err := resolver.RegisterAlias(context.Background(), "svc-a", "svc-b", validFrom, &validTo2); err != nil {
		t.Fatalf("register second alias: %v", err)
	}
	if len(store.saved) != 2 {
		t.Fatalf("expected two saved aliases, got %d", len(store.saved))
	}
	if store.saved[0].ID == store.saved[1].ID {
		t.Fatalf("both aliases saved with colliding ID %q", store.saved[0].ID)
	}
}

func TestRegisterAliasDistinctIDsForDistinctValidityWindows(t *testing.T) {
	validFrom := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	validTo1 := validFrom.Add(time.Hour)
	validTo2 := validFrom.Add(2 * time.Hour)
	store := &fakeTopologyStore{history: map[string][]*models.ServiceAlias{}}
	resolver := NewResolver(store)

	if err := resolver.RegisterAlias(context.Background(), "svc-a", "svc-b", validFrom, &validTo1); err != nil {
		t.Fatalf("register first alias: %v", err)
	}
	if err := resolver.RegisterAlias(context.Background(), "svc-a", "svc-b", validFrom, &validTo2); err != nil {
		t.Fatalf("register second alias: %v", err)
	}
	if len(store.saved) != 2 {
		t.Fatalf("expected two saved aliases, got %d", len(store.saved))
	}
	if store.saved[0].ID == store.saved[1].ID {
		t.Fatalf("both aliases saved with colliding ID %q", store.saved[0].ID)
	}
}
func TestRegisterAliasRetriesWithDatabaseTimestampNormalization(t *testing.T) {
	ctx := context.Background()
	db, err := storage.NewDuckDBStorage(filepath.Join(t.TempDir(), "topology.duckdb"))
	if err != nil {
		t.Fatalf("open DuckDB: %v", err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("close DuckDB: %v", err)
		}
	})
	if err := db.Init(ctx); err != nil {
		t.Fatalf("initialize DuckDB: %v", err)
	}

	validFrom := time.Date(2026, 1, 1, 0, 0, 0, 900, time.FixedZone("offset", 2*60*60))
	validTo := validFrom.Add(time.Hour)
	resolver := NewResolver(db.Topology())

	if err := resolver.RegisterAlias(ctx, "svc-a", "svc-b", validFrom, &validTo); err != nil {
		t.Fatalf("register alias: %v", err)
	}
	history, err := db.Topology().GetHistory(ctx, "svc-a")
	if err != nil {
		t.Fatalf("read registered alias: %v", err)
	}
	wantFrom := aliasTimestamp(validFrom)
	wantTo := aliasTimestamp(validTo)
	if len(history) != 1 || !history[0].ValidFrom.Equal(wantFrom) || history[0].ValidTo == nil || !history[0].ValidTo.Equal(wantTo) {
		t.Fatalf("stored window = %+v, want normalized UTC bounds [%s, %s]", history, wantFrom, wantTo)
	}

	// A retry expressed in UTC is the same stored instant and must not conflict
	// with the primary key after the database rounds +900ns up to a microsecond.
	validFromUTC, validToUTC := validFrom.UTC(), validTo.UTC()
	if err := resolver.RegisterAlias(ctx, "svc-a", "svc-b", validFromUTC, &validToUTC); err != nil {
		t.Fatalf("retry alias with equivalent UTC bounds: %v", err)
	}
	history, err = db.Topology().GetHistory(ctx, "svc-a")
	if err != nil {
		t.Fatalf("read alias history after retry: %v", err)
	}
	if len(history) != 1 {
		t.Fatalf("retry inserted a duplicate alias: got %d records", len(history))
	}
}
