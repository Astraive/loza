package storage

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/astraive/loza/cortex/internal/models"
)

func newTestTopologyStore(t *testing.T) TopologyStore {
	t.Helper()
	stor, err := NewDuckDBStorage(filepath.Join(t.TempDir(), "cortex.duckdb"))
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	t.Cleanup(func() { _ = stor.Close() })
	if err := stor.Init(context.Background()); err != nil {
		t.Fatalf("init duckdb: %v", err)
	}
	return stor.Topology()
}

// Regression for MASS-0357: an unparsable timestamp must be reported as an
// error instead of silently becoming the zero time and querying with it.
func TestDuckDBGetAliasRejectsInvalidTimestamp(t *testing.T) {
	topo := newTestTopologyStore(t)
	ctx := context.Background()

	for _, ts := range []string{"", "not-a-timestamp", "2024-01-01"} {
		got, err := topo.GetAlias(ctx, "api", ts)
		if err == nil {
			t.Fatalf("GetAlias(%q) = %+v, want an error for an invalid timestamp", ts, got)
		}
		if got != nil {
			t.Errorf("GetAlias(%q) returned a non-nil alias alongside the error: %+v", ts, got)
		}
		if !strings.Contains(err.Error(), "invalid timestamp") {
			t.Errorf("GetAlias(%q) error %q does not describe the bad input", ts, err)
		}
		var parseErr *time.ParseError
		if !errors.As(err, &parseErr) {
			t.Errorf("GetAlias(%q) error %q does not wrap the time.Parse error", ts, err)
		}
	}
}

// The parse check must not break resolution with a well-formed timestamp.
func TestDuckDBGetAliasWithValidTimestamp(t *testing.T) {
	topo := newTestTopologyStore(t)
	ctx := context.Background()

	now := time.Now().UTC()
	alias := &models.ServiceAlias{
		ID:        "api->gateway",
		Alias:     "api",
		Canonical: "gateway",
		ValidFrom: now.Add(-time.Hour),
	}
	if err := topo.SaveAlias(ctx, alias); err != nil {
		t.Fatalf("SaveAlias: %v", err)
	}

	got, err := topo.GetAlias(ctx, "api", now.Format(time.RFC3339))
	if err != nil {
		t.Fatalf("GetAlias with valid timestamp: %v", err)
	}
	if got == nil || got.Canonical != "gateway" {
		t.Fatalf("GetAlias = %+v, want canonical %q", got, "gateway")
	}
}
func TestTopologyTimestampNormalizesOffsetForTimestampColumns(t *testing.T) {
	ts, err := parseTopologyTimestamp("2026-01-01T12:30:00.0000009+02:00")
	if err != nil {
		t.Fatalf("parse topology timestamp: %v", err)
	}
	want := time.Date(2026, 1, 1, 10, 30, 0, 1_000, time.UTC)
	if !ts.Equal(want) || ts.Location() != time.UTC {
		t.Fatalf("parsed timestamp = %s (%s), want normalized UTC %s", ts, ts.Location(), want)
	}
}

func TestDuckDBGetAliasWithOffsetTimestamp(t *testing.T) {
	topo := newTestTopologyStore(t)
	ctx := context.Background()
	validTo := time.Date(2026, 1, 1, 11, 0, 0, 0, time.UTC)
	alias := &models.ServiceAlias{
		ID:        "offset-alias",
		Alias:     "api",
		Canonical: "gateway",
		ValidFrom: time.Date(2026, 1, 1, 10, 0, 0, 0, time.UTC),
		ValidTo:   &validTo,
	}
	if err := topo.SaveAlias(ctx, alias); err != nil {
		t.Fatalf("SaveAlias: %v", err)
	}

	got, err := topo.GetAlias(ctx, "api", "2026-01-01T12:30:00.0000009+02:00")
	if err != nil {
		t.Fatalf("GetAlias with offset timestamp: %v", err)
	}
	if got == nil || got.Canonical != "gateway" {
		t.Fatalf("GetAlias = %+v, want canonical %q", got, "gateway")
	}
}

func TestDuckDBFindSimilarRanksFallbackBeforeLimit(t *testing.T) {
	ctx := context.Background()
	stor, err := NewDuckDBStorage(filepath.Join(t.TempDir(), "similarity.duckdb"))
	if err != nil {
		t.Fatalf("open DuckDB: %v", err)
	}
	t.Cleanup(func() {
		if err := stor.Close(); err != nil {
			t.Errorf("close DuckDB: %v", err)
		}
	})
	if err := stor.Init(ctx); err != nil {
		t.Fatalf("initialize DuckDB: %v", err)
	}

	signatures := stor.Signatures()
	query := &models.IncidentSignature{
		SignatureID: "query",
		Shape:       "api_timeout",
		Symptoms:    []models.SymptomType{models.SymptomTypeTimeout},
	}
	for _, candidate := range []*models.IncidentSignature{
		{
			SignatureID:     "popular-weaker",
			Shape:           "api_timeout_related",
			Symptoms:        []models.SymptomType{models.SymptomTypeTimeout},
			OccurrenceCount: 100,
		},
		{
			SignatureID:     "exact",
			Shape:           query.Shape,
			Symptoms:        []models.SymptomType{models.SymptomTypeTimeout},
			OccurrenceCount: 1,
		},
	} {
		if err := signatures.Save(ctx, candidate); err != nil {
			t.Fatalf("save signature %q: %v", candidate.SignatureID, err)
		}
	}

	ranked, err := signatures.FindSimilar(ctx, query, 2)
	if err != nil {
		t.Fatalf("FindSimilar limit 2: %v", err)
	}
	if len(ranked) != 2 {
		t.Fatalf("FindSimilar limit 2 returned %d results, want 2", len(ranked))
	}
	if ranked[0].IncidentID != "exact" {
		t.Errorf("first result = %q, want exact signature", ranked[0].IncidentID)
	}
	if ranked[0].Similarity <= ranked[1].Similarity {
		t.Errorf("results are not ranked by similarity: first=%v second=%v", ranked[0].Similarity, ranked[1].Similarity)
	}

	top, err := signatures.FindSimilar(ctx, query, 1)
	if err != nil {
		t.Fatalf("FindSimilar limit 1: %v", err)
	}
	if len(top) != 1 || top[0].IncidentID != "exact" {
		t.Errorf("FindSimilar limit 1 = %+v, want only exact signature", top)
	}
}

func TestDuckDBFindSimilarReturnsSubthresholdCandidates(t *testing.T) {
	ctx := context.Background()
	stor, err := NewDuckDBStorage(filepath.Join(t.TempDir(), "subthreshold.duckdb"))
	if err != nil {
		t.Fatalf("open DuckDB: %v", err)
	}
	t.Cleanup(func() {
		if err := stor.Close(); err != nil {
			t.Errorf("close DuckDB: %v", err)
		}
	})
	if err := stor.Init(ctx); err != nil {
		t.Fatalf("initialize DuckDB: %v", err)
	}

	signatures := stor.Signatures()
	query := &models.IncidentSignature{SignatureID: "query", Shape: "api_timeout"}
	candidate := &models.IncidentSignature{SignatureID: "subthreshold", Shape: query.Shape}
	if err := signatures.Save(ctx, candidate); err != nil {
		t.Fatalf("save signature: %v", err)
	}

	matches, err := signatures.FindSimilar(ctx, query, 5)
	if err != nil {
		t.Fatalf("FindSimilar: %v", err)
	}
	if len(matches) != 1 || matches[0].IncidentID != candidate.SignatureID {
		t.Fatalf("FindSimilar = %+v, want the subthreshold candidate", matches)
	}
	if matches[0].Similarity != 0.4 {
		t.Errorf("subthreshold similarity = %v, want 0.4", matches[0].Similarity)
	}
}

func TestDuckDBFindSimilarSQLRetainsSubthresholdCandidate(t *testing.T) {
	ctx := context.Background()
	stor, err := NewDuckDBStorage(filepath.Join(t.TempDir(), "sql-subthreshold.duckdb"))
	if err != nil {
		t.Fatalf("open DuckDB: %v", err)
	}
	t.Cleanup(func() {
		if err := stor.Close(); err != nil {
			t.Errorf("close DuckDB: %v", err)
		}
	})
	if err := stor.Init(ctx); err != nil {
		t.Fatalf("initialize DuckDB: %v", err)
	}

	signatures := stor.Signatures()
	queryVector := make([]float64, 768)
	queryVector[0] = 1
	query := &models.IncidentSignature{SignatureID: "query", FeatureVector: queryVector}

	insertEmbedding := func(signatureID, secondValue string) {
		values := make([]string, 768)
		for i := range values {
			values[i] = "0"
		}
		values[0] = "1"
		values[1] = secondValue
		embedding := "CAST([" + strings.Join(values, ",") + "] AS FLOAT[768])"
		_, err := stor.db.ExecContext(ctx,
			"INSERT INTO incident_signatures (signature_id, shape, embedding) VALUES (?, ?, "+embedding+")",
			signatureID, "api_timeout",
		)
		if err != nil {
			t.Fatalf("insert embedding for %q: %v", signatureID, err)
		}
	}
	insertEmbedding("high", "0")
	insertEmbedding("below-sql-cutoff", "4")

	matches, err := signatures.FindSimilar(ctx, query, 5)
	if err != nil {
		t.Fatalf("FindSimilar: %v", err)
	}
	if len(matches) != 2 {
		t.Fatalf("FindSimilar returned %d results, want 2: %+v", len(matches), matches)
	}
	if matches[0].IncidentID != "high" || matches[1].IncidentID != "below-sql-cutoff" {
		t.Fatalf("FindSimilar order = [%q, %q], want [high, below-sql-cutoff]", matches[0].IncidentID, matches[1].IncidentID)
	}
	if matches[1].Similarity <= 0.2 || matches[1].Similarity >= 0.3 {
		t.Errorf("below-cutoff similarity = %v, want between 0.2 and 0.3", matches[1].Similarity)
	}
}

func TestDuckDBSingleRowLookupsMapErrNoRowsToErrNotFound(t *testing.T) {
	ctx := context.Background()
	stor, err := NewDuckDBStorage(filepath.Join(t.TempDir(), "notfound.duckdb"))
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	t.Cleanup(func() { _ = stor.Close() })
	if err := stor.Init(ctx); err != nil {
		t.Fatalf("init duckdb: %v", err)
	}

	if _, err := stor.Graph().GetNode(ctx, "missing-node"); !errors.Is(err, ErrNotFound) {
		t.Errorf("Graph().GetNode() error = %v, want ErrNotFound", err)
	}
	if _, err := stor.Incidents().Get(ctx, "missing-incident"); !errors.Is(err, ErrNotFound) {
		t.Errorf("Incidents().Get() error = %v, want ErrNotFound", err)
	}
	if _, err := stor.Incidents().GetBySignature(ctx, "missing-signature"); !errors.Is(err, ErrNotFound) {
		t.Errorf("Incidents().GetBySignature() error = %v, want ErrNotFound", err)
	}
	if _, err := stor.Signatures().Get(ctx, "missing-signature"); !errors.Is(err, ErrNotFound) {
		t.Errorf("Signatures().Get() error = %v, want ErrNotFound", err)
	}
}

func TestDuckDBEventStoreSaveAndSaveBatchAreIdempotent(t *testing.T) {
	ctx := context.Background()
	stor, err := NewDuckDBStorage(filepath.Join(t.TempDir(), "idempotent-events.duckdb"))
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	t.Cleanup(func() { _ = stor.Close() })
	if err := stor.Init(ctx); err != nil {
		t.Fatalf("init duckdb: %v", err)
	}

	now := time.Now().UTC().Truncate(time.Microsecond)
	evt1 := &models.Event{
		ID:         "evt-1",
		Timestamp:  now,
		Kind:       models.EventKindLog,
		Service:    "api",
		Provenance: "http",
		CreatedAt:  now,
	}
	evt2 := &models.Event{
		ID:         "evt-2",
		Timestamp:  now.Add(time.Second),
		Kind:       models.EventKindMetric,
		Service:    "db",
		Provenance: "http",
		CreatedAt:  now,
	}

	if err := stor.Events().Save(ctx, evt1, nil); err != nil {
		t.Fatalf("first Save: %v", err)
	}
	if err := stor.Events().Save(ctx, evt1, nil); err != nil {
		t.Fatalf("duplicate Save should be idempotent, got: %v", err)
	}

	if err := stor.Events().SaveBatch(ctx, []*models.Event{evt1, evt2}, nil); err != nil {
		t.Fatalf("SaveBatch with duplicate + new event: %v", err)
	}
	if err := stor.Events().SaveBatch(ctx, []*models.Event{evt1, evt2}, nil); err != nil {
		t.Fatalf("duplicate SaveBatch should be idempotent, got: %v", err)
	}

	all, err := stor.Events().List(ctx, 10, 0)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(all) != 2 {
		t.Fatalf("expected 2 events after duplicate saves, got %d", len(all))
	}
}

func TestDuckDBGraphStoreNodesExistEnsureNodeAndStubUpgradeWithEdges(t *testing.T) {
	ctx := context.Background()
	stor, err := NewDuckDBStorage(filepath.Join(t.TempDir(), "graph-stubs.duckdb"))
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	t.Cleanup(func() { _ = stor.Close() })
	if err := stor.Init(ctx); err != nil {
		t.Fatalf("init duckdb: %v", err)
	}

	graph := stor.Graph()
	now := time.Now().UTC().Truncate(time.Microsecond)

	// Empty lookup returns empty map without error.
	empty, err := graph.NodesExist(ctx, nil)
	if err != nil {
		t.Fatalf("NodesExist(nil): %v", err)
	}
	if len(empty) != 0 {
		t.Fatalf("NodesExist(nil) = %v, want empty", empty)
	}

	// Save source event node and ensure a placeholder target node.
	srcNode := &models.Node{
		ID:        "evt-src",
		Type:      models.NodeTypeLog,
		Label:     "log",
		CreatedAt: now,
	}
	if err := graph.SaveNode(ctx, srcNode); err != nil {
		t.Fatalf("SaveNode(src): %v", err)
	}

	stubNode := &models.Node{
		ID:    "evt-target",
		Type:  models.NodeTypeLog,
		Label: "evt-target",
		Attributes: map[string]any{
			"placeholder": true,
			"link_type":   "depends_on",
		},
		CreatedAt: now,
	}
	if err := stubNode.Validate(); err != nil {
		t.Fatalf("stub node failed Validate(): %v", err)
	}
	if err := graph.EnsureNode(ctx, stubNode); err != nil {
		t.Fatalf("EnsureNode(stub): %v", err)
	}

	// NodesExist returns both existing nodes and omits missing ones.
	exists, err := graph.NodesExist(ctx, []string{"evt-src", "evt-target", "evt-missing", "evt-src", ""})
	if err != nil {
		t.Fatalf("NodesExist: %v", err)
	}
	if !exists["evt-src"] || !exists["evt-target"] || exists["evt-missing"] {
		t.Fatalf("NodesExist = %v, want evt-src=true, evt-target=true, evt-missing=false", exists)
	}

	// Save an edge referencing the stub node (enforcing DuckDB FK constraints).
	edge := &models.Edge{
		ID:         "evt-src->evt-target:depends_on",
		FromNodeID: "evt-src",
		ToNodeID:   "evt-target",
		Type:       models.EdgeTypeDependsOn,
		Weight:     1.0,
		CreatedAt:  now,
	}
	if err := graph.SaveEdge(ctx, edge); err != nil {
		t.Fatalf("SaveEdge to stub node: %v", err)
	}

	// Now upgrade the stub node with a real metric event node via SaveNode.
	upgraded := &models.Node{
		ID:    "evt-target",
		Type:  models.NodeTypeMetric,
		Label: "metric",
		Attributes: map[string]any{
			"service":     "payments",
			"metric_name": "latency_ms",
		},
		CreatedAt: now,
	}
	if err := graph.SaveNode(ctx, upgraded); err != nil {
		t.Fatalf("SaveNode(upgrade stub): %v", err)
	}

	// Calling EnsureNode afterwards must NOT overwrite the upgraded real node.
	if err := graph.EnsureNode(ctx, stubNode); err != nil {
		t.Fatalf("EnsureNode after upgrade: %v", err)
	}

	gotNode, err := graph.GetNode(ctx, "evt-target")
	if err != nil {
		t.Fatalf("GetNode(evt-target): %v", err)
	}
	if gotNode.Type != models.NodeTypeMetric {
		t.Errorf("upgraded node type = %q, want %q", gotNode.Type, models.NodeTypeMetric)
	}
	if gotNode.Label != "metric" {
		t.Errorf("upgraded node label = %q, want %q", gotNode.Label, "metric")
	}
	if gotNode.Attributes["service"] != "payments" {
		t.Errorf("upgraded node attributes = %v, want service=payments", gotNode.Attributes)
	}
	if _, hasPlaceholder := gotNode.Attributes["placeholder"]; hasPlaceholder {
		t.Errorf("upgraded node should no longer have placeholder attribute: %v", gotNode.Attributes)
	}

	// Existing edge must still be intact.
	edges, err := graph.GetEdges(ctx, "evt-target", "")
	if err != nil {
		t.Fatalf("GetEdges(evt-target): %v", err)
	}
	if len(edges) != 1 || edges[0].ID != edge.ID {
		t.Fatalf("GetEdges(evt-target) = %+v, want [%s]", edges, edge.ID)
	}
}
