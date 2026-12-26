package storage

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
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

func TestDuckDBAnchorIDLookupsAndBatchAliasesAndGraphSaveBatch(t *testing.T) {
	ctx := context.Background()
	stor, err := NewDuckDBStorage(filepath.Join(t.TempDir(), "batch-ops.duckdb"))
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	t.Cleanup(func() { _ = stor.Close() })
	if err := stor.Init(ctx); err != nil {
		t.Fatalf("init duckdb: %v", err)
	}

	// 1. Anchor ID lookups project earliest event ID per group (timestamp ASC, id ASC).
	t0 := time.Date(2026, 3, 1, 10, 0, 0, 0, time.UTC)
	events := []*models.Event{
		{ID: "evt-t1-late", Timestamp: t0.Add(5 * time.Second), Kind: models.EventKindLog, Service: "svc-a", TraceID: "trace-1", IncidentID: "inc-1", Provenance: "http"},
		{ID: "evt-t1-early-b", Timestamp: t0, Kind: models.EventKindLog, Service: "svc-a", TraceID: "trace-1", IncidentID: "inc-1", Provenance: "http"},
		{ID: "evt-t1-early-a", Timestamp: t0, Kind: models.EventKindLog, Service: "svc-a", TraceID: "trace-1", IncidentID: "inc-1", Provenance: "http"},
		{ID: "evt-t2-only", Timestamp: t0.Add(2 * time.Second), Kind: models.EventKindLog, Service: "svc-b", TraceID: "trace-2", IncidentID: "inc-2", Provenance: "http"},
	}
	if err := stor.Events().SaveBatch(ctx, events, nil); err != nil {
		t.Fatalf("SaveBatch events: %v", err)
	}

	anchorStore, ok := stor.Events().(EventAnchorStore)
	if !ok {
		t.Fatal("DuckDBEventStore must implement EventAnchorStore")
	}
	traceAnchors, err := anchorStore.FindTraceAnchorIDs(ctx, []string{"trace-1", "trace-2", "missing"})
	if err != nil {
		t.Fatalf("FindTraceAnchorIDs: %v", err)
	}
	if traceAnchors["trace-1"] != "evt-t1-early-a" || traceAnchors["trace-2"] != "evt-t2-only" || len(traceAnchors) != 2 {
		t.Fatalf("FindTraceAnchorIDs = %+v, want {trace-1:evt-t1-early-a, trace-2:evt-t2-only}", traceAnchors)
	}
	incAnchors, err := anchorStore.FindIncidentAnchorIDs(ctx, []string{"inc-1", "inc-2"})
	if err != nil {
		t.Fatalf("FindIncidentAnchorIDs: %v", err)
	}
	if incAnchors["inc-1"] != "evt-t1-early-a" || incAnchors["inc-2"] != "evt-t2-only" {
		t.Fatalf("FindIncidentAnchorIDs = %+v, want {inc-1:evt-t1-early-a, inc-2:evt-t2-only}", incAnchors)
	}

	// 2. Batch alias resolution across overlapping time windows.
	validTo := t0.Add(2 * time.Hour)
	for _, alias := range []*models.ServiceAlias{
		{ID: "a1", Alias: "legacy", Canonical: "svc-v1", ValidFrom: t0, ValidTo: &validTo},
		{ID: "a2", Alias: "legacy", Canonical: "svc-v2", ValidFrom: t0.Add(time.Hour), ValidTo: nil},
		{ID: "a3", Alias: "other", Canonical: "other-canon", ValidFrom: t0, ValidTo: nil},
	} {
		if err := stor.Topology().SaveAlias(ctx, alias); err != nil {
			t.Fatalf("SaveAlias %s: %v", alias.ID, err)
		}
	}
	batchTopo, ok := stor.Topology().(BatchTopologyStore)
	if !ok {
		t.Fatal("DuckDBTopologyStore must implement BatchTopologyStore")
	}
	aliasesMap, err := batchTopo.GetAliasesBatch(ctx, []string{"legacy", "other", "unknown"})
	if err != nil {
		t.Fatalf("GetAliasesBatch: %v", err)
	}
	if len(aliasesMap["legacy"]) != 2 || aliasesMap["legacy"][0].Canonical != "svc-v2" || aliasesMap["legacy"][1].Canonical != "svc-v1" {
		t.Fatalf("GetAliasesBatch(legacy) = %+v, want [svc-v2, svc-v1] ordered by valid_from DESC", aliasesMap["legacy"])
	}
	if len(aliasesMap["other"]) != 1 || aliasesMap["other"][0].Canonical != "other-canon" {
		t.Fatalf("GetAliasesBatch(other) = %+v, want [other-canon]", aliasesMap["other"])
	}

	// 3. Transactional GraphStore.SaveBatch persists nodes before edges and deduplicates IDs.
	batchGraph, ok := stor.Graph().(BatchGraphStore)
	if !ok {
		t.Fatal("DuckDBGraphStore must implement BatchGraphStore")
	}
	nodes := []*models.Node{
		{ID: "svc-v2", Type: models.NodeTypeService, Label: "svc-v2-old", CreatedAt: t0},
		{ID: "svc-v2", Type: models.NodeTypeService, Label: "svc-v2", CreatedAt: t0}, // duplicate ID, last write wins
		{ID: "n1", Type: models.NodeTypeLog, Label: "log", CreatedAt: t0},
		{ID: "n2", Type: models.NodeTypeLog, Label: "log", CreatedAt: t0.Add(time.Second)},
	}
	edges := []*models.Edge{
		{ID: "n1->svc-v2", FromNodeID: "n1", ToNodeID: "svc-v2", Type: models.EdgeTypeDependsOn, Weight: 1, CreatedAt: t0},
		{ID: "n1->n2:same_incident", FromNodeID: "n1", ToNodeID: "n2", Type: models.EdgeTypeSameIncident, Weight: 1, CreatedAt: t0},
		{ID: "n2->n1:same_incident", FromNodeID: "n2", ToNodeID: "n1", Type: models.EdgeTypeSameIncident, Weight: 1, CreatedAt: t0},
		{ID: "n2->n1:same_incident", FromNodeID: "n2", ToNodeID: "n1", Type: models.EdgeTypeSameIncident, Weight: 1, CreatedAt: t0}, // duplicate edge ID
	}
	if err := batchGraph.SaveBatch(ctx, nodes, edges); err != nil {
		t.Fatalf("SaveBatch graph: %v", err)
	}

	svcNode, err := stor.Graph().GetNode(ctx, "svc-v2")
	if err != nil {
		t.Fatalf("GetNode svc-v2: %v", err)
	}
	if svcNode.Label != "svc-v2" {
		t.Fatalf("expected deduplicated node label svc-v2, got %q", svcNode.Label)
	}

	// Verify FK rollback: inserting a node + an edge referencing a missing node must roll back the node too.
	badErr := batchGraph.SaveBatch(ctx,
		[]*models.Node{{ID: "orphan-node", Type: models.NodeTypeLog, Label: "log", CreatedAt: t0}},
		[]*models.Edge{{ID: "bad-edge", FromNodeID: "orphan-node", ToNodeID: "does-not-exist", Type: models.EdgeTypeSameTrace, Weight: 1, CreatedAt: t0}},
	)
	if badErr == nil {
		t.Fatal("expected FK error for edge referencing missing node")
	}
	if _, err := stor.Graph().GetNode(ctx, "orphan-node"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected orphan-node to be rolled back on batch failure, got err=%v", err)
	}

	// 4. Verify 500-event SaveBatch commits cleanly.
	nodes500 := make([]*models.Node, 0, 501)
	edges500 := make([]*models.Edge, 0, 1498)
	nodes500 = append(nodes500, &models.Node{ID: "svc-500", Type: models.NodeTypeService, Label: "svc-500", CreatedAt: t0})
	for i := range 500 {
		id := fmt.Sprintf("bulk-%04d", i)
		nodes500 = append(nodes500, &models.Node{ID: id, Type: models.NodeTypeLog, Label: "log", CreatedAt: t0.Add(time.Duration(i) * time.Millisecond)})
		edges500 = append(edges500, &models.Edge{ID: id + "->svc-500", FromNodeID: id, ToNodeID: "svc-500", Type: models.EdgeTypeDependsOn, Weight: 1, CreatedAt: t0})
		if i > 0 {
			edges500 = append(edges500,
				&models.Edge{ID: "bulk-0000->" + id + ":same_incident", FromNodeID: "bulk-0000", ToNodeID: id, Type: models.EdgeTypeSameIncident, Weight: 1, CreatedAt: t0},
				&models.Edge{ID: id + "->bulk-0000:same_incident", FromNodeID: id, ToNodeID: "bulk-0000", Type: models.EdgeTypeSameIncident, Weight: 1, CreatedAt: t0},
			)
		}
	}
	if err := batchGraph.SaveBatch(ctx, nodes500, edges500); err != nil {
		t.Fatalf("SaveBatch 500 nodes / 1498 edges: %v", err)
	}
}

func TestDuckDBGraphStoreBatchReadParityAndChunking(t *testing.T) {
	ctx := context.Background()
	stor, err := NewDuckDBStorage(filepath.Join(t.TempDir(), "batch-read.duckdb"))
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	t.Cleanup(func() { _ = stor.Close() })
	if err := stor.Init(ctx); err != nil {
		t.Fatalf("init duckdb: %v", err)
	}

	batchGraph, ok := stor.Graph().(BatchGraphStore)
	if !ok {
		t.Fatal("DuckDBGraphStore must implement BatchGraphStore")
	}

	// Empty inputs return empty non-nil maps without error.
	emptyNodes, err := batchGraph.GetNodes(ctx, nil)
	if err != nil || len(emptyNodes) != 0 {
		t.Fatalf("GetNodes(nil) = %v, %v; want empty map, nil", emptyNodes, err)
	}
	emptyEdges, err := batchGraph.GetEdgesBatch(ctx, []string{"", ""}, "")
	if err != nil || len(emptyEdges) != 0 {
		t.Fatalf("GetEdgesBatch(empty) = %v, %v; want empty map, nil", emptyEdges, err)
	}

	// Build 620 nodes (> 500 chunk size) with self-loop, intra-chunk edges, and cross-chunk edges.
	const totalNodes = 620
	t0 := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	nodes := make([]*models.Node, 0, totalNodes)
	ids := make([]string, 0, totalNodes+2)
	for i := range totalNodes {
		id := fmt.Sprintf("n-%04d", i)
		nodes = append(nodes, &models.Node{
			ID:         id,
			Type:       models.NodeTypeService,
			Label:      "label-" + id,
			Attributes: map[string]any{"idx": float64(i)},
			CreatedAt:  t0.Add(time.Duration(i) * time.Second),
		})
		ids = append(ids, id)
	}
	// Include a missing ID and a duplicate ID to verify deduplication and missing-node handling.
	ids = append(ids, "n-0000", "does-not-exist")

	edges := []*models.Edge{
		// Self-loop on n-0000
		{ID: "self-0", FromNodeID: "n-0000", ToNodeID: "n-0000", Type: models.EdgeTypeDependsOn, Weight: 1, CreatedAt: t0},
		// Intra-chunk edge in chunk 1
		{ID: "intra-1", FromNodeID: "n-0001", ToNodeID: "n-0002", Type: models.EdgeTypeDependsOn, Weight: 2, CreatedAt: t0},
		// Cross-chunk edge from chunk 1 (n-0010) to chunk 2 (n-0550)
		{ID: "cross-1", FromNodeID: "n-0010", ToNodeID: "n-0550", Type: models.EdgeTypeSameIncident, Weight: 3, CreatedAt: t0},
		// Edge with only one endpoint in chunk 2
		{ID: "chunk2-1", FromNodeID: "n-0550", ToNodeID: "n-0600", Type: models.EdgeTypeDependsOn, Weight: 1, CreatedAt: t0},
	}
	if err := batchGraph.SaveBatch(ctx, nodes, edges); err != nil {
		t.Fatalf("SaveBatch: %v", err)
	}

	gotNodes, err := batchGraph.GetNodes(ctx, ids)
	if err != nil {
		t.Fatalf("GetNodes: %v", err)
	}
	if len(gotNodes) != totalNodes {
		t.Fatalf("GetNodes returned %d nodes, want %d", len(gotNodes), totalNodes)
	}
	for _, checkID := range []string{"n-0000", "n-0010", "n-0550", "n-0619"} {
		want, err := stor.Graph().GetNode(ctx, checkID)
		if err != nil {
			t.Fatalf("GetNode(%s): %v", checkID, err)
		}
		got := gotNodes[checkID]
		if got == nil || got.Label != want.Label || got.Type != want.Type {
			t.Fatalf("GetNodes[%s] = %+v, want %+v", checkID, got, want)
		}
	}

	// Verify GetEdgesBatch matches GetEdges for all edge types and filtered edge types.
	gotEdgesAll, err := batchGraph.GetEdgesBatch(ctx, ids, "")
	if err != nil {
		t.Fatalf("GetEdgesBatch all: %v", err)
	}
	for _, checkID := range []string{"n-0000", "n-0001", "n-0002", "n-0010", "n-0550", "n-0600", "n-0619"} {
		wantEdges, err := stor.Graph().GetEdges(ctx, checkID, "")
		if err != nil {
			t.Fatalf("GetEdges(%s): %v", checkID, err)
		}
		if len(gotEdgesAll[checkID]) != len(wantEdges) {
			t.Fatalf("GetEdgesBatch[%s] len=%d, want %d (no duplicates across chunks or self-loops)", checkID, len(gotEdgesAll[checkID]), len(wantEdges))
		}
	}

	gotEdgesSameIncident, err := batchGraph.GetEdgesBatch(ctx, ids, string(models.EdgeTypeSameIncident))
	if err != nil {
		t.Fatalf("GetEdgesBatch same_incident: %v", err)
	}
	if len(gotEdgesSameIncident["n-0010"]) != 1 || len(gotEdgesSameIncident["n-0550"]) != 1 {
		t.Fatalf("expected cross-chunk same_incident edge on both endpoints, got n-0010=%d n-0550=%d", len(gotEdgesSameIncident["n-0010"]), len(gotEdgesSameIncident["n-0550"]))
	}
	if len(gotEdgesSameIncident["n-0000"]) != 0 {
		t.Fatalf("expected 0 same_incident edges for n-0000, got %d", len(gotEdgesSameIncident["n-0000"]))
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

func TestDuckDBGraphStoreSaveNodeZeroCreatedAtAndBatchStubTypeUpgrade(t *testing.T) {
	ctx := context.Background()
	stor, err := NewDuckDBStorage(filepath.Join(t.TempDir(), "batch-upgrade.duckdb"))
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	t.Cleanup(func() { _ = stor.Close() })
	if err := stor.Init(ctx); err != nil {
		t.Fatalf("init duckdb: %v", err)
	}

	graph := stor.Graph()
	batchGraph, ok := graph.(BatchGraphStore)
	if !ok {
		t.Fatal("DuckDBGraphStore must implement BatchGraphStore")
	}

	// SaveNode with zero CreatedAt defaults to a non-zero timestamp.
	before := time.Now().Add(-time.Second)
	if err := graph.SaveNode(ctx, &models.Node{
		ID:    "evt-src",
		Type:  models.NodeTypeLog,
		Label: "src",
	}); err != nil {
		t.Fatalf("SaveNode(evt-src): %v", err)
	}
	srcGot, err := graph.GetNode(ctx, "evt-src")
	if err != nil {
		t.Fatalf("GetNode(evt-src): %v", err)
	}
	if srcGot.CreatedAt.IsZero() || srcGot.CreatedAt.Before(before) {
		t.Fatalf("SaveNode with zero CreatedAt stored %v, want recent non-zero timestamp", srcGot.CreatedAt)
	}

	// Create a stub node with both incoming and outgoing edges.
	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	if err := graph.SaveNode(ctx, &models.Node{
		ID:        "evt-dst",
		Type:      models.NodeTypeLog,
		Label:     "dst",
		CreatedAt: t0,
	}); err != nil {
		t.Fatalf("SaveNode(evt-dst): %v", err)
	}
	if err := graph.EnsureNode(ctx, &models.Node{
		ID:         "evt-stub",
		Type:       models.NodeTypeLog,
		Label:      "evt-stub",
		Attributes: map[string]any{"placeholder": true},
		CreatedAt:  t0,
	}); err != nil {
		t.Fatalf("EnsureNode(evt-stub): %v", err)
	}
	for _, edge := range []*models.Edge{
		{ID: "in-edge", FromNodeID: "evt-src", ToNodeID: "evt-stub", Type: models.EdgeTypeDependsOn, Weight: 1, CreatedAt: t0},
		{ID: "out-edge", FromNodeID: "evt-stub", ToNodeID: "evt-dst", Type: models.EdgeTypeDependsOn, Weight: 1, CreatedAt: t0},
	} {
		if err := graph.SaveEdge(ctx, edge); err != nil {
			t.Fatalf("SaveEdge(%s): %v", edge.ID, err)
		}
	}

	// Upgrade stub node type via SaveBatch while adding a new edge in the same transaction.
	if err := batchGraph.SaveBatch(ctx,
		[]*models.Node{
			{
				ID:         "evt-stub",
				Type:       models.NodeTypeMetric,
				Label:      "metric-upgraded",
				Attributes: map[string]any{"service": "billing"},
			},
			{
				ID:    "evt-extra",
				Type:  models.NodeTypeService,
				Label: "billing",
			},
		},
		[]*models.Edge{
			{ID: "batch-edge", FromNodeID: "evt-stub", ToNodeID: "evt-extra", Type: models.EdgeTypeDependsOn, Weight: 2, CreatedAt: t0},
		},
	); err != nil {
		t.Fatalf("SaveBatch(upgrade stub): %v", err)
	}

	got, err := graph.GetNode(ctx, "evt-stub")
	if err != nil {
		t.Fatalf("GetNode(evt-stub): %v", err)
	}
	if got.Type != models.NodeTypeMetric || got.Label != "metric-upgraded" || got.Attributes["service"] != "billing" {
		t.Fatalf("upgraded node = %+v, want type=%q label=%q service=billing", got, models.NodeTypeMetric, "metric-upgraded")
	}
	if !got.CreatedAt.Equal(t0) {
		t.Errorf("upgraded node CreatedAt = %v, want preserved %v", got.CreatedAt, t0)
	}

	// ListNodes filtered by type reflects the upgraded type.
	metricNodes, err := graph.ListNodes(ctx, string(models.NodeTypeMetric), 10)
	if err != nil {
		t.Fatalf("ListNodes(metric): %v", err)
	}
	if len(metricNodes) != 1 || metricNodes[0].ID != "evt-stub" {
		t.Fatalf("ListNodes(metric) = %+v, want [evt-stub]", metricNodes)
	}

	// All pre-existing and newly added edges remain intact.
	edges, err := graph.GetEdges(ctx, "evt-stub", "")
	if err != nil {
		t.Fatalf("GetEdges(evt-stub): %v", err)
	}
	if len(edges) != 3 {
		t.Fatalf("GetEdges(evt-stub) returned %d edges, want 3: %+v", len(edges), edges)
	}

	// Verify SaveBatch atomicity: a failed edge FK rolls back the node type change in the same batch.
	if err := batchGraph.SaveBatch(ctx,
		[]*models.Node{{ID: "evt-stub", Type: models.NodeTypeIncident, Label: "should-rollback", CreatedAt: t0}},
		[]*models.Edge{{ID: "bad-fk-edge", FromNodeID: "evt-stub", ToNodeID: "missing-target", Type: models.EdgeTypeDependsOn, Weight: 1, CreatedAt: t0}},
	); err == nil {
		t.Fatal("expected SaveBatch with missing FK target to fail")
	}
	afterRollback, err := graph.GetNode(ctx, "evt-stub")
	if err != nil {
		t.Fatalf("GetNode(evt-stub) after rollback: %v", err)
	}
	if afterRollback.Type != models.NodeTypeMetric || afterRollback.Label != "metric-upgraded" {
		t.Fatalf("node after failed SaveBatch = %+v, want unchanged type=%q label=%q", afterRollback, models.NodeTypeMetric, "metric-upgraded")
	}
}

func TestDuckDBInitDropsLegacyNodeTypeIndexForInPlaceUpgrades(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "legacy-index.duckdb")

	stor, err := NewDuckDBStorage(dbPath)
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	if err := stor.Init(ctx); err != nil {
		_ = stor.Close()
		t.Fatalf("initial Init: %v", err)
	}

	// Simulate an existing DuckDB file created before this change that still has idx_graph_nodes_type.
	if _, err := stor.db.ExecContext(ctx, "CREATE INDEX idx_graph_nodes_type ON graph_nodes(type)"); err != nil {
		_ = stor.Close()
		t.Fatalf("create legacy index: %v", err)
	}

	var indexCount int
	if err := stor.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM duckdb_indexes() WHERE index_name = 'idx_graph_nodes_type'").Scan(&indexCount); err != nil {
		_ = stor.Close()
		t.Fatalf("query duckdb_indexes: %v", err)
	}
	if indexCount != 1 {
		_ = stor.Close()
		t.Fatalf("legacy index count = %d, want 1", indexCount)
	}

	now := time.Now().UTC().Truncate(time.Microsecond)
	if err := stor.Graph().EnsureNode(ctx, &models.Node{ID: "n-src", Type: models.NodeTypeLog, Label: "src", CreatedAt: now}); err != nil {
		_ = stor.Close()
		t.Fatalf("EnsureNode(n-src): %v", err)
	}
	if err := stor.Graph().EnsureNode(ctx, &models.Node{ID: "n-target", Type: models.NodeTypeLog, Label: "stub", CreatedAt: now}); err != nil {
		_ = stor.Close()
		t.Fatalf("EnsureNode(n-target): %v", err)
	}
	if err := stor.Graph().SaveEdge(ctx, &models.Edge{ID: "e-legacy", FromNodeID: "n-src", ToNodeID: "n-target", Type: models.EdgeTypeDependsOn, Weight: 1, CreatedAt: now}); err != nil {
		_ = stor.Close()
		t.Fatalf("SaveEdge(e-legacy): %v", err)
	}
	if err := stor.Close(); err != nil {
		t.Fatalf("close duckdb before migration: %v", err)
	}

	// Reopen and run Init twice to verify migration and idempotency.
	migrated, err := NewDuckDBStorage(dbPath)
	if err != nil {
		t.Fatalf("reopen duckdb: %v", err)
	}
	t.Cleanup(func() { _ = migrated.Close() })
	if err := migrated.Init(ctx); err != nil {
		t.Fatalf("migration Init: %v", err)
	}
	if err := migrated.Init(ctx); err != nil {
		t.Fatalf("idempotent second Init: %v", err)
	}

	if err := migrated.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM duckdb_indexes() WHERE index_name = 'idx_graph_nodes_type'").Scan(&indexCount); err != nil {
		t.Fatalf("query duckdb_indexes after migration: %v", err)
	}
	if indexCount != 0 {
		t.Fatalf("idx_graph_nodes_type still exists after Init migration (count=%d)", indexCount)
	}

	// Type upgrades via both SaveNode and SaveBatch must succeed in place with existing edge intact.
	if err := migrated.Graph().SaveNode(ctx, &models.Node{ID: "n-target", Type: models.NodeTypeMetric, Label: "metric", CreatedAt: now}); err != nil {
		t.Fatalf("SaveNode upgrade after migration: %v", err)
	}
	batchGraph := migrated.Graph().(BatchGraphStore)
	if err := batchGraph.SaveBatch(ctx, []*models.Node{{ID: "n-target", Type: models.NodeTypeIncident, Label: "incident", CreatedAt: now}}, nil); err != nil {
		t.Fatalf("SaveBatch upgrade after migration: %v", err)
	}

	got, err := migrated.Graph().GetNode(ctx, "n-target")
	if err != nil {
		t.Fatalf("GetNode(n-target): %v", err)
	}
	if got.Type != models.NodeTypeIncident || got.Label != "incident" {
		t.Fatalf("migrated node = %+v, want type=%q label=%q", got, models.NodeTypeIncident, "incident")
	}
	edges, err := migrated.Graph().GetEdges(ctx, "n-target", "")
	if err != nil {
		t.Fatalf("GetEdges(n-target): %v", err)
	}
	if len(edges) != 1 || edges[0].ID != "e-legacy" {
		t.Fatalf("GetEdges(n-target) = %+v, want [e-legacy]", edges)
	}
}

func TestDuckDBGraphStoreCanceledContextPreservesNodeAndEdges(t *testing.T) {
	ctx := context.Background()
	stor, err := NewDuckDBStorage(filepath.Join(t.TempDir(), "canceled-ctx.duckdb"))
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	t.Cleanup(func() { _ = stor.Close() })
	if err := stor.Init(ctx); err != nil {
		t.Fatalf("init duckdb: %v", err)
	}

	graph := stor.Graph()
	batchGraph := graph.(BatchGraphStore)
	now := time.Now().UTC().Truncate(time.Microsecond)

	if err := graph.SaveNode(ctx, &models.Node{ID: "n-a", Type: models.NodeTypeLog, Label: "a", CreatedAt: now}); err != nil {
		t.Fatalf("SaveNode(n-a): %v", err)
	}
	if err := graph.SaveNode(ctx, &models.Node{ID: "n-b", Type: models.NodeTypeLog, Label: "stub-b", CreatedAt: now}); err != nil {
		t.Fatalf("SaveNode(n-b): %v", err)
	}
	if err := graph.SaveEdge(ctx, &models.Edge{ID: "e-ab", FromNodeID: "n-a", ToNodeID: "n-b", Type: models.EdgeTypeDependsOn, Weight: 1, CreatedAt: now}); err != nil {
		t.Fatalf("SaveEdge(e-ab): %v", err)
	}

	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()

	if err := graph.SaveNode(canceledCtx, &models.Node{ID: "n-b", Type: models.NodeTypeMetric, Label: "metric-b", CreatedAt: now}); !errors.Is(err, context.Canceled) {
		t.Fatalf("SaveNode with canceled ctx error = %v, want context.Canceled", err)
	}
	if err := batchGraph.SaveBatch(canceledCtx,
		[]*models.Node{{ID: "n-b", Type: models.NodeTypeMetric, Label: "metric-b", CreatedAt: now}},
		[]*models.Edge{{ID: "e-ba", FromNodeID: "n-b", ToNodeID: "n-a", Type: models.EdgeTypeDependsOn, Weight: 1, CreatedAt: now}},
	); !errors.Is(err, context.Canceled) {
		t.Fatalf("SaveBatch with canceled ctx error = %v, want context.Canceled", err)
	}

	// Original node and edge must be completely untouched.
	got, err := graph.GetNode(ctx, "n-b")
	if err != nil {
		t.Fatalf("GetNode(n-b): %v", err)
	}
	if got.Type != models.NodeTypeLog || got.Label != "stub-b" {
		t.Fatalf("node after canceled writes = %+v, want unchanged type=%q label=%q", got, models.NodeTypeLog, "stub-b")
	}
	edges, err := graph.GetEdges(ctx, "n-b", "")
	if err != nil {
		t.Fatalf("GetEdges(n-b): %v", err)
	}
	if len(edges) != 1 || edges[0].ID != "e-ab" {
		t.Fatalf("GetEdges(n-b) = %+v, want [e-ab]", edges)
	}
}

func TestDuckDBGraphStoreConcurrentSaveNodeAndSaveEdge(t *testing.T) {
	ctx := context.Background()
	stor, err := NewDuckDBStorage(filepath.Join(t.TempDir(), "concurrent-graph.duckdb"))
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	t.Cleanup(func() { _ = stor.Close() })
	if err := stor.Init(ctx); err != nil {
		t.Fatalf("init duckdb: %v", err)
	}

	graph := stor.Graph()
	now := time.Now().UTC().Truncate(time.Microsecond)

	if err := graph.SaveNode(ctx, &models.Node{ID: "node-src", Type: models.NodeTypeService, Label: "src", CreatedAt: now}); err != nil {
		t.Fatalf("SaveNode(node-src): %v", err)
	}
	if err := graph.SaveNode(ctx, &models.Node{ID: "node-target", Type: models.NodeTypeLog, Label: "stub", CreatedAt: now}); err != nil {
		t.Fatalf("SaveNode(node-target): %v", err)
	}
	if err := graph.SaveEdge(ctx, &models.Edge{ID: "edge-init", FromNodeID: "node-src", ToNodeID: "node-target", Type: models.EdgeTypeDependsOn, Weight: 1, CreatedAt: now}); err != nil {
		t.Fatalf("SaveEdge(edge-init): %v", err)
	}

	const (
		nodeIterations = 40
		edgeWorkers    = 3
		edgesPerWorker = 20
	)
	nodeTypes := []models.NodeType{
		models.NodeTypeMetric,
		models.NodeTypeIncident,
		models.NodeTypeLog,
		models.NodeTypeService,
	}

	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		errs []error
	)
	recordErr := func(err error) {
		mu.Lock()
		errs = append(errs, err)
		mu.Unlock()
	}

	// Continuously upgrade node-target's type via SaveNode.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := range nodeIterations {
			nt := nodeTypes[i%len(nodeTypes)]
			if err := graph.SaveNode(ctx, &models.Node{
				ID:         "node-target",
				Type:       nt,
				Label:      fmt.Sprintf("label-%d", i),
				Attributes: map[string]any{"iter": float64(i)},
				CreatedAt:  now,
			}); err != nil {
				recordErr(fmt.Errorf("SaveNode iter %d: %w", i, err))
			}
		}
	}()

	// Concurrently insert edges referencing node-target.
	for w := range edgeWorkers {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for i := range edgesPerWorker {
				edge := &models.Edge{
					ID:         fmt.Sprintf("edge-w%d-%d", workerID, i),
					FromNodeID: "node-src",
					ToNodeID:   "node-target",
					Type:       models.EdgeTypeDependsOn,
					Weight:     1,
					CreatedAt:  now,
				}
				if err := graph.SaveEdge(ctx, edge); err != nil {
					recordErr(fmt.Errorf("SaveEdge worker %d iter %d: %w", workerID, i, err))
				}
			}
		}(w)
	}

	wg.Wait()
	if len(errs) > 0 {
		t.Fatalf("concurrent SaveNode/SaveEdge produced %d errors (first: %v)", len(errs), errs[0])
	}

	gotNode, err := graph.GetNode(ctx, "node-target")
	if err != nil {
		t.Fatalf("GetNode(node-target): %v", err)
	}
	wantType := nodeTypes[(nodeIterations-1)%len(nodeTypes)]
	if gotNode.Type != wantType {
		t.Errorf("final node-target type = %q, want %q", gotNode.Type, wantType)
	}

	wantEdges := 1 + edgeWorkers*edgesPerWorker
	edges, err := graph.GetEdges(ctx, "node-target", "")
	if err != nil {
		t.Fatalf("GetEdges(node-target): %v", err)
	}
	if len(edges) != wantEdges {
		t.Fatalf("GetEdges(node-target) returned %d edges, want %d", len(edges), wantEdges)
	}
}
