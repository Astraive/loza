package graph

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/astraive/loza/cortex/internal/correlation"
	"github.com/astraive/loza/cortex/internal/models"
	"github.com/astraive/loza/cortex/internal/storage"
)

type fakeGraphStore struct {
	mu              sync.Mutex
	nodes           map[string]*models.Node
	edges           map[string][]*models.Edge
	savedNodes      []*models.Node
	savedEdges      []*models.Edge
	nodeErr         error
	edgeErr         error
	saveErr         error
	bidirectional   bool
	getEdgesCalls   int
	getEdgesByNode  map[string]int
	edgeSaved       chan struct{}
	nodeStarted     chan struct{}
	releaseNode     chan struct{}
	getEdgesStarted chan struct{}
	releaseGetEdges chan struct{}
	ioDelay         time.Duration
}

func (f *fakeGraphStore) SaveNode(_ context.Context, node *models.Node) error {
	if f.ioDelay > 0 {
		time.Sleep(f.ioDelay)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.saveErr != nil {
		return f.saveErr
	}
	f.savedNodes = append(f.savedNodes, node)
	f.nodes[node.ID] = node
	return nil
}

func (f *fakeGraphStore) GetNode(_ context.Context, id string) (*models.Node, error) {
	if f.ioDelay > 0 {
		time.Sleep(f.ioDelay)
	}
	f.mu.Lock()
	nodeErr := f.nodeErr
	started := f.nodeStarted
	release := f.releaseNode
	if started != nil {
		f.nodeStarted = nil
	}
	f.mu.Unlock()

	if nodeErr != nil {
		return nil, nodeErr
	}
	if started != nil {
		close(started)
		<-release
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	if node, ok := f.nodes[id]; ok {
		return node, nil
	}
	return nil, storage.ErrNotFound
}

func (f *fakeGraphStore) ListNodes(_ context.Context, nodeType string, limit int) ([]*models.Node, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []*models.Node
	for _, node := range f.nodes {
		if nodeType == "" || string(node.Type) == nodeType {
			out = append(out, node)
		}
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out, nil
}

func (f *fakeGraphStore) SaveEdge(_ context.Context, edge *models.Edge) error {
	if f.ioDelay > 0 {
		time.Sleep(f.ioDelay)
	}
	f.mu.Lock()
	if f.saveErr != nil {
		err := f.saveErr
		f.mu.Unlock()
		return err
	}
	f.savedEdges = append(f.savedEdges, edge)
	f.edges[edge.FromNodeID] = append(f.edges[edge.FromNodeID], edge)
	if f.bidirectional && edge.ToNodeID != edge.FromNodeID {
		f.edges[edge.ToNodeID] = append(f.edges[edge.ToNodeID], edge)
	}
	edgeSaved := f.edgeSaved
	f.mu.Unlock()

	if edgeSaved != nil {
		select {
		case edgeSaved <- struct{}{}:
		default:
		}
	}
	return nil
}

func (f *fakeGraphStore) GetEdges(_ context.Context, nodeID string, edgeType string) ([]*models.Edge, error) {
	if f.ioDelay > 0 {
		time.Sleep(f.ioDelay)
	}
	f.mu.Lock()
	f.getEdgesCalls++
	if f.getEdgesByNode != nil {
		f.getEdgesByNode[nodeID]++
	}
	edgeErr := f.edgeErr
	started := f.getEdgesStarted
	release := f.releaseGetEdges
	if started != nil {
		f.getEdgesStarted = nil
	}
	var out []*models.Edge
	if edgeErr == nil {
		for _, edge := range f.edges[nodeID] {
			if edgeType == "" || string(edge.Type) == edgeType {
				out = append(out, edge)
			}
		}
	}
	f.mu.Unlock()

	if edgeErr != nil {
		return nil, edgeErr
	}
	if started != nil {
		close(started)
		<-release
	}
	return out, nil
}

func (f *fakeGraphStore) EnsureNode(_ context.Context, node *models.Node) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, exists := f.nodes[node.ID]; !exists {
		f.nodes[node.ID] = node
	}
	return nil
}

func (f *fakeGraphStore) NodesExist(_ context.Context, ids []string) (map[string]bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	res := make(map[string]bool, len(ids))
	for _, id := range ids {
		if _, ok := f.nodes[id]; ok {
			res[id] = true
		}
	}
	return res, nil
}

func (f *fakeGraphStore) Traverse(ctx context.Context, startNodeID string, opts models.TraversalOptions) (*models.GraphView, error) {
	return nil, nil
}

func TestAddNodeAndEdge(t *testing.T) {
	store := &fakeGraphStore{nodes: map[string]*models.Node{}, edges: map[string][]*models.Edge{}}
	builder := NewBuilder(store)

	node := &models.Node{ID: "svc-a", Type: models.NodeTypeService, Label: "svc-a"}
	if err := builder.AddNode(context.Background(), node); err != nil {
		t.Fatalf("add node: %v", err)
	}
	if node.CreatedAt.IsZero() {
		t.Fatal("expected created_at to be set")
	}

	edge := &models.Edge{ID: "e1", FromNodeID: "svc-a", ToNodeID: "svc-a", Type: models.EdgeTypeDependsOn, Weight: 1}
	if err := builder.AddEdge(context.Background(), edge); err != nil {
		t.Fatalf("add edge: %v", err)
	}
	if edge.CreatedAt.IsZero() {
		t.Fatal("expected edge created_at to be set")
	}
}

func TestTraverseGraph(t *testing.T) {
	store := &fakeGraphStore{
		nodes: map[string]*models.Node{},
		edges: map[string][]*models.Edge{},
	}
	now := time.Now()
	store.nodes["n1"] = &models.Node{ID: "n1", Type: models.NodeTypeIncident, Label: "n1", CreatedAt: now}
	store.nodes["n2"] = &models.Node{ID: "n2", Type: models.NodeTypeMetric, Label: "n2", CreatedAt: now.Add(time.Second)}
	store.nodes["n3"] = &models.Node{ID: "n3", Type: models.NodeTypeLog, Label: "n3", CreatedAt: now.Add(2 * time.Second)}
	store.edges["n1"] = []*models.Edge{{ID: "e1", FromNodeID: "n1", ToNodeID: "n2", Type: models.EdgeTypeDependsOn, Weight: 1}}
	store.edges["n2"] = []*models.Edge{{ID: "e2", FromNodeID: "n2", ToNodeID: "n3", Type: models.EdgeTypeDependsOn, Weight: 1}}

	view, err := NewBuilder(store).TraverseGraph(context.Background(), "n1", models.TraversalOptions{
		MaxDepth:  2,
		EdgeTypes: []models.EdgeType{models.EdgeTypeDependsOn},
	})
	if err != nil {
		t.Fatalf("traverse: %v", err)
	}
	if len(view.Nodes) != 2 {
		t.Fatalf("expected 2 nodes, got %d", len(view.Nodes))
	}
	// e2 targets n3, which is beyond MaxDepth and therefore not in the view;
	// returning it would leave a dangling edge reference.
	if len(view.Edges) != 1 {
		t.Fatalf("expected 1 edge, got %d", len(view.Edges))
	}
	if view.Edges[0].ID != "e1" {
		t.Fatalf("expected edge e1, got %s", view.Edges[0].ID)
	}
	assertEdgesResolveToNodes(t, view)
}

// assertEdgesResolveToNodes verifies that every edge in a view references
// nodes that are also present in that view.
func assertEdgesResolveToNodes(t *testing.T, view *models.GraphView) {
	t.Helper()
	nodeIDs := make(map[string]struct{}, len(view.Nodes))
	for _, node := range view.Nodes {
		nodeIDs[node.ID] = struct{}{}
	}
	for _, edge := range view.Edges {
		for _, endpoint := range []string{edge.FromNodeID, edge.ToNodeID} {
			if _, ok := nodeIDs[endpoint]; !ok {
				t.Errorf("edge %q references node %q which is not in the view", edge.ID, endpoint)
			}
		}
	}
}

func TestTraverseGraphOmitsDanglingEdges(t *testing.T) {
	now := time.Now()
	windowMin := now.Add(-time.Minute)
	store := &fakeGraphStore{
		nodes: map[string]*models.Node{
			"n1":  {ID: "n1", Type: models.NodeTypeIncident, Label: "n1", CreatedAt: now},
			"n2":  {ID: "n2", Type: models.NodeTypeMetric, Label: "n2", CreatedAt: now.Add(time.Second)},
			"n3":  {ID: "n3", Type: models.NodeTypeLog, Label: "n3", CreatedAt: now.Add(2 * time.Second)},
			"old": {ID: "old", Type: models.NodeTypeLog, Label: "old", CreatedAt: now.Add(-time.Hour)},
		},
		edges: map[string][]*models.Edge{
			"n1": {
				{ID: "e1", FromNodeID: "n1", ToNodeID: "n2", Type: models.EdgeTypeDependsOn, Weight: 1},
				{ID: "e-old", FromNodeID: "n1", ToNodeID: "old", Type: models.EdgeTypeDependsOn, Weight: 1},
				{ID: "e-missing", FromNodeID: "n1", ToNodeID: "missing", Type: models.EdgeTypeDependsOn, Weight: 1},
			},
			"n2": {
				{ID: "e2", FromNodeID: "n2", ToNodeID: "n3", Type: models.EdgeTypeDependsOn, Weight: 1},
			},
		},
	}

	view, err := NewBuilder(store).TraverseGraph(context.Background(), "n1", models.TraversalOptions{
		MaxDepth:      2,
		TimeWindowMin: &windowMin,
	})
	if err != nil {
		t.Fatalf("traverse: %v", err)
	}

	if len(view.Nodes) != 2 {
		t.Fatalf("expected 2 nodes, got %d", len(view.Nodes))
	}
	if len(view.Edges) != 1 {
		t.Fatalf("expected 1 edge, got %d", len(view.Edges))
	}
	if view.Edges[0].ID != "e1" {
		t.Fatalf("expected edge e1, got %s", view.Edges[0].ID)
	}
	assertEdgesResolveToNodes(t, view)
}

func TestGraphLookupPreservesNotFoundAndStorageErrors(t *testing.T) {
	notFound := NewBuilder(&fakeGraphStore{
		nodes: map[string]*models.Node{},
		edges: map[string][]*models.Edge{},
	})
	if _, err := notFound.GetServiceGraph(context.Background(), "missing", 3); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("expected typed not-found error, got %v", err)
	}

	storageFailure := errors.New("graph database unavailable")
	failing := NewBuilder(&fakeGraphStore{
		nodes:   map[string]*models.Node{},
		edges:   map[string][]*models.Edge{},
		nodeErr: storageFailure,
	})
	if _, err := failing.GetIncidentGraph(context.Background(), "inc-1", 3); !errors.Is(err, storageFailure) {
		t.Fatalf("expected storage error propagation, got %v", err)
	}
}

// Regression test: a traversal performed after AddEdge must observe the new
// edge instead of the edge list cached by an earlier traversal.
func TestTraverseGraphSeesEdgesAddedAfterFirstTraversal(t *testing.T) {
	store := &fakeGraphStore{
		nodes: map[string]*models.Node{},
		edges: map[string][]*models.Edge{},
	}
	store.nodes["n1"] = &models.Node{ID: "n1", Type: models.NodeTypeService, Label: "n1"}
	store.nodes["n2"] = &models.Node{ID: "n2", Type: models.NodeTypeService, Label: "n2"}
	store.nodes["n3"] = &models.Node{ID: "n3", Type: models.NodeTypeService, Label: "n3"}
	store.edges["n1"] = []*models.Edge{{ID: "e1", FromNodeID: "n1", ToNodeID: "n2", Type: models.EdgeTypeDependsOn, Weight: 1}}

	builder := NewBuilder(store)
	// Depth 2 keeps both endpoints of each edge in the view. With the
	// dangling-edge filter, a depth-1 traversal would drop edges pointing past
	// the view before the cache behavior could be observed.
	opts := models.TraversalOptions{MaxDepth: 2}

	first, err := builder.TraverseGraph(context.Background(), "n1", opts)
	if err != nil {
		t.Fatalf("first traverse: %v", err)
	}
	if len(first.Edges) != 1 {
		t.Fatalf("first traverse: expected 1 edge, got %d", len(first.Edges))
	}
	if got, ok := builder.adjCache.GetEdges("n1"); !ok || len(got) != 1 {
		t.Fatalf("expected n1 edges to be cached after first traverse, ok=%v got %d", ok, len(got))
	}

	newEdge := &models.Edge{ID: "e2", FromNodeID: "n1", ToNodeID: "n3", Type: models.EdgeTypeDependsOn, Weight: 1}
	if err := builder.AddEdge(context.Background(), newEdge); err != nil {
		t.Fatalf("add edge: %v", err)
	}

	second, err := builder.TraverseGraph(context.Background(), "n1", opts)
	if err != nil {
		t.Fatalf("second traverse: %v", err)
	}
	if len(second.Edges) != 2 {
		t.Fatalf("second traverse: expected 2 edges after AddEdge, got %d (stale adjacency cache)", len(second.Edges))
	}
}

type analyzerEventStore struct {
	storage.EventStore
	events []*models.Event
}

func (s *analyzerEventStore) List(context.Context, int, int) ([]*models.Event, error) {
	return s.events, nil
}

// TestAnalyzerWritesRefreshExistingBuilder primes a reader's adjacency cache,
// persists a correlated edge through the real analyzer, and verifies that the
// existing reader sees the new topology on its next traversal.
func TestAnalyzerWritesRefreshExistingBuilder(t *testing.T) {
	ctx := context.Background()
	now := time.Now()
	store := &fakeGraphStore{
		nodes: map[string]*models.Node{
			"event-a": {ID: "event-a", Type: models.NodeTypeIncident, Label: "event-a", CreatedAt: now},
			"event-b": {ID: "event-b", Type: models.NodeTypeIncident, Label: "event-b", CreatedAt: now},
		},
		edges:     map[string][]*models.Edge{},
		edgeSaved: make(chan struct{}, 1),
	}
	builder := NewBuilder(store)
	opts := models.TraversalOptions{MaxDepth: 2}

	before, err := builder.TraverseGraph(ctx, "event-a", opts)
	if err != nil {
		t.Fatalf("prime traversal: %v", err)
	}
	if len(before.Nodes) != 1 {
		t.Fatalf("prime traversal: expected only root node, got %d nodes", len(before.Nodes))
	}

	events := &analyzerEventStore{events: []*models.Event{
		{ID: "event-a", Service: "service-a", Kind: models.EventKindIncidentSignal, Timestamp: now},
		{ID: "event-b", Service: "service-b", Kind: models.EventKindIncidentSignal, Timestamp: now.Add(time.Second)},
	}}
	cfg := correlation.DefaultConfig()
	// This fixture has one qualifying pair, so it must opt out of the default
	// three-pair co-occurrence threshold.
	cfg.MinCoOccurrenceCount = 1
	cfg.Enabled = true
	analyzer := correlation.NewAnalyzer(cfg, events, builder.GraphStore())
	analyzerCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		analyzer.Run(analyzerCtx)
		close(done)
	}()
	select {
	case <-store.edgeSaved:
	case <-time.After(time.Second):
		cancel()
		<-done
		t.Fatal("analyzer did not persist a graph edge")
	}
	cancel()
	<-done

	persisted, err := builder.GraphStore().GetEdges(ctx, "event-a", "")
	if err != nil {
		t.Fatalf("read persisted edges: %v", err)
	}
	if len(persisted) == 0 {
		t.Fatal("analyzer did not persist a graph edge")
	}

	after, err := builder.TraverseGraph(ctx, "event-a", opts)
	if err != nil {
		t.Fatalf("traverse after analysis: %v", err)
	}
	if len(after.Nodes) != 2 {
		t.Fatalf("traverse after analysis: expected both connected nodes, got %d", len(after.Nodes))
	}
	if len(after.Edges) == 0 {
		t.Fatal("traverse after analysis did not include the analyzer's edge")
	}
}

// Regression test: SaveEdge invalidates both endpoints without wiping
// unaffected cached nodes, SaveNode bumps Version without wiping cached
// adjacency, and failed writes leave Version and AdjacencyCache untouched.
func TestGraphWritesInvalidateAdjacencyCache(t *testing.T) {
	ctx := context.Background()
	store := &fakeGraphStore{
		nodes:         map[string]*models.Node{},
		edges:         map[string][]*models.Edge{},
		bidirectional: true,
	}
	store.nodes["n1"] = &models.Node{ID: "n1", Type: models.NodeTypeService, Label: "n1"}
	store.nodes["n2"] = &models.Node{ID: "n2", Type: models.NodeTypeService, Label: "n2"}
	store.nodes["other"] = &models.Node{ID: "other", Type: models.NodeTypeService, Label: "other"}
	store.edges["n1"] = []*models.Edge{{ID: "e1", FromNodeID: "n1", ToNodeID: "n2", Type: models.EdgeTypeDependsOn, Weight: 1}}
	store.edges["n2"] = []*models.Edge{{ID: "e1", FromNodeID: "n1", ToNodeID: "n2", Type: models.EdgeTypeDependsOn, Weight: 1}}
	builder := NewBuilder(store)

	populate := func(nodeID string, expected int) {
		t.Helper()
		if _, err := builder.TraverseGraph(ctx, nodeID, models.TraversalOptions{MaxDepth: 1}); err != nil {
			t.Fatalf("traverse %s: %v", nodeID, err)
		}
		if got, ok := builder.adjCache.GetEdges(nodeID); !ok || len(got) != expected {
			t.Fatalf("expected populated adjacency cache for %s with %d edges, ok=%v got %d", nodeID, expected, ok, len(got))
		}
	}

	populate("n1", 1)
	populate("n2", 1)
	populate("other", 0)

	revBefore := builder.versionedStore.Version()
	if err := builder.AddNode(ctx, &models.Node{ID: "n3", Type: models.NodeTypeService, Label: "n3"}); err != nil {
		t.Fatalf("add node: %v", err)
	}
	if builder.versionedStore.Version() != revBefore+1 {
		t.Fatalf("expected AddNode to advance revision from %d to %d, got %d", revBefore, revBefore+1, builder.versionedStore.Version())
	}
	if got, ok := builder.adjCache.GetEdges("n1"); !ok || len(got) != 1 {
		t.Fatalf("expected AddNode to preserve cached adjacency for n1, ok=%v got %d edges", ok, len(got))
	}

	revBefore = builder.versionedStore.Version()
	if err := builder.AddEdge(ctx, &models.Edge{ID: "e2", FromNodeID: "n1", ToNodeID: "n2", Type: models.EdgeTypeDependsOn, Weight: 1}); err != nil {
		t.Fatalf("add edge: %v", err)
	}
	if builder.versionedStore.Version() != revBefore+1 {
		t.Fatalf("expected AddEdge to advance revision from %d to %d, got %d", revBefore, revBefore+1, builder.versionedStore.Version())
	}
	if got, ok := builder.adjCache.GetEdges("n1"); ok || got != nil {
		t.Fatalf("expected AddEdge to invalidate FromNodeID n1, ok=%v got %d edges", ok, len(got))
	}
	if got, ok := builder.adjCache.GetEdges("n2"); ok || got != nil {
		t.Fatalf("expected AddEdge to invalidate ToNodeID n2, ok=%v got %d edges", ok, len(got))
	}
	if _, ok := builder.adjCache.GetEdges("other"); !ok {
		t.Fatal("expected AddEdge to preserve unaffected cached node 'other'")
	}

	populate("n1", 2)
	populate("n2", 2)
	revBefore = builder.versionedStore.Version()
	store.saveErr = errors.New("graph store write failed")

	if err := builder.AddNode(ctx, &models.Node{ID: "n4", Type: models.NodeTypeService, Label: "n4"}); err == nil {
		t.Fatal("expected AddNode to propagate the storage error")
	}
	if builder.versionedStore.Version() != revBefore {
		t.Fatalf("expected failed AddNode to leave Version unchanged at %d, got %d", revBefore, builder.versionedStore.Version())
	}
	if got, ok := builder.adjCache.GetEdges("n1"); !ok || len(got) != 2 {
		t.Fatalf("expected failed AddNode to preserve adjacency cache, ok=%v got %d edges", ok, len(got))
	}

	if err := builder.AddEdge(ctx, &models.Edge{ID: "e3", FromNodeID: "n1", ToNodeID: "n2", Type: models.EdgeTypeDependsOn, Weight: 1}); err == nil {
		t.Fatal("expected AddEdge to propagate the storage error")
	}
	if builder.versionedStore.Version() != revBefore {
		t.Fatalf("expected failed AddEdge to leave Version unchanged at %d, got %d", revBefore, builder.versionedStore.Version())
	}
	if got, ok := builder.adjCache.GetEdges("n1"); !ok || len(got) != 2 {
		t.Fatalf("expected failed AddEdge to preserve adjacency cache for n1, ok=%v got %d edges", ok, len(got))
	}
	if got, ok := builder.adjCache.GetEdges("n2"); !ok || len(got) != 2 {
		t.Fatalf("expected failed AddEdge to preserve adjacency cache for n2, ok=%v got %d edges", ok, len(got))
	}
}

// TestAdjacencyCacheLoadSentinel verifies that the cache reports whether a
// node has been loaded independently of whether its cached edge slice is nil,
// so "unloaded" is distinguishable from "loaded with zero edges".
func TestAdjacencyCacheLoadSentinel(t *testing.T) {
	c := NewAdjacencyCache()

	if _, ok := c.GetEdges("missing"); ok {
		t.Fatal("unloaded node must not be reported as loaded")
	}

	c.SetEdges("empty", nil)
	if edges, ok := c.GetEdges("empty"); !ok {
		t.Fatal("node cached with nil edges must still be reported as loaded")
	} else if edges != nil {
		t.Fatalf("expected nil edges, got %v", edges)
	}

	c.SetEdges("populated", []*models.Edge{{ID: "e1"}})
	if edges, ok := c.GetEdges("populated"); !ok || len(edges) != 1 {
		t.Fatalf("expected 1 cached edge, got ok=%v edges=%v", ok, edges)
	}

	c.Invalidate()
	if _, ok := c.GetEdges("empty"); ok {
		t.Fatal("invalidated node must not be reported as loaded")
	}
}

// TestTraverseGraphCachesEmptyEdgeResults reproduces the reported defect: a
// node whose store returns a nil/empty edge slice was re-fetched on every
// traversal because the old "edges == nil" check could not distinguish a cache
// miss from a cached empty result. With the load sentinel, the store is hit
// only once across repeated traversals using the same builder.
func TestTraverseGraphCachesEmptyEdgeResults(t *testing.T) {
	store := &fakeGraphStore{
		nodes: map[string]*models.Node{},
		edges: map[string][]*models.Edge{},
	}
	now := time.Now()
	store.nodes["n1"] = &models.Node{ID: "n1", Type: models.NodeTypeService, Label: "n1", CreatedAt: now}
	// Intentionally no edges for "n1": GetEdges returns a nil slice.

	builder := NewBuilder(store)
	for i := 0; i < 2; i++ {
		view, err := builder.TraverseGraph(context.Background(), "n1", models.TraversalOptions{MaxDepth: 1})
		if err != nil {
			t.Fatalf("traverse #%d: %v", i+1, err)
		}
		if len(view.Nodes) != 1 {
			t.Fatalf("traverse #%d: expected 1 node, got %d", i+1, len(view.Nodes))
		}
		if len(view.Edges) != 0 {
			t.Fatalf("traverse #%d: expected 0 edges, got %d", i+1, len(view.Edges))
		}
	}
	if store.getEdgesCalls != 1 {
		t.Fatalf("expected empty edge result to be cached after the first traversal (1 store call), got %d", store.getEdgesCalls)
	}
}

// TestTraverseSerializesCachedAdjacencyWithSharedWrites verifies that shared
// store writes do not block behind an in-flight traversal's storage I/O and
// that targeted invalidation refreshes affected nodes while keeping unrelated
// cached nodes warm.
func TestTraverseSerializesCachedAdjacencyWithSharedWrites(t *testing.T) {
	nodeStarted := make(chan struct{})
	releaseNode := make(chan struct{})
	store := &fakeGraphStore{
		nodes: map[string]*models.Node{
			"n1":    {ID: "n1", Type: models.NodeTypeService},
			"other": {ID: "other", Type: models.NodeTypeService},
		},
		edges:          map[string][]*models.Edge{},
		getEdgesByNode: map[string]int{},
		nodeStarted:    nodeStarted,
		releaseNode:    releaseNode,
	}
	builder := NewBuilder(store)
	builder.adjCache.SetEdges("n1", nil)
	builder.adjCache.SetEdges("other", nil)

	type traversalResult struct {
		view *models.GraphView
		err  error
	}
	done := make(chan traversalResult, 1)
	go func() {
		view, err := builder.TraverseGraph(context.Background(), "n1", models.TraversalOptions{MaxDepth: 1})
		done <- traversalResult{view: view, err: err}
	}()

	<-nodeStarted

	// SaveEdge must complete without waiting for the paused traversal's GetNode I/O.
	writeDone := make(chan error, 1)
	go func() {
		writeDone <- builder.versionedStore.SaveEdge(context.Background(), &models.Edge{
			ID: "e1", FromNodeID: "n1", ToNodeID: "n1", Type: models.EdgeTypeDependsOn, Weight: 1,
		})
	}()

	select {
	case err := <-writeDone:
		if err != nil {
			close(releaseNode)
			t.Fatalf("concurrent SaveEdge failed: %v", err)
		}
	case <-time.After(time.Second):
		close(releaseNode)
		t.Fatal("SaveEdge stalled while traversal was blocked in GetNode I/O")
	}

	close(releaseNode)
	result := <-done
	if result.err != nil {
		t.Fatal(result.err)
	}

	// After SaveEdge completed, both the paused traversal (which reads edges
	// after GetNode resumes) and a subsequent traversal must observe e1.
	if len(result.view.Edges) != 1 || result.view.Edges[0].ID != "e1" {
		t.Fatalf("expected traversal to observe fresh edge e1 after concurrent write, got %#v", result.view.Edges)
	}

	view, err := builder.TraverseGraph(context.Background(), "n1", models.TraversalOptions{MaxDepth: 1})
	if err != nil {
		t.Fatal(err)
	}
	if len(view.Edges) != 1 || view.Edges[0].ID != "e1" {
		t.Fatalf("subsequent traversal did not observe shared-store mutation: %#v", view.Edges)
	}

	// Unaffected cached node 'other' must remain cached with zero GetEdges calls.
	otherView, err := builder.TraverseGraph(context.Background(), "other", models.TraversalOptions{MaxDepth: 1})
	if err != nil {
		t.Fatal(err)
	}
	if len(otherView.Nodes) != 1 {
		t.Fatalf("expected 1 node for 'other', got %d", len(otherView.Nodes))
	}
	store.mu.Lock()
	n1Calls := store.getEdgesByNode["n1"]
	otherCalls := store.getEdgesByNode["other"]
	store.mu.Unlock()
	if n1Calls != 1 {
		t.Fatalf("expected targeted refresh for n1 once, got %d calls", n1Calls)
	}
	if otherCalls != 0 {
		t.Fatalf("expected unaffected node 'other' to stay cached (0 GetEdges calls), got %d", otherCalls)
	}
}

func hasEdgeID(edges []*models.Edge, id string) bool {
	for _, edge := range edges {
		if edge.ID == id {
			return true
		}
	}
	return false
}

// TestOptimisticCacheSkipsStaleWriteOnConcurrentSaveEdge verifies that if a
// reader fetches edges before a concurrent SaveEdge commits and finishes its
// GetEdges call afterward, the optimistic revision check prevents storing the
// stale edge slice in AdjacencyCache.
func TestOptimisticCacheSkipsStaleWriteOnConcurrentSaveEdge(t *testing.T) {
	ctx := context.Background()
	getEdgesStarted := make(chan struct{})
	releaseGetEdges := make(chan struct{})
	store := &fakeGraphStore{
		nodes: map[string]*models.Node{
			"n1": {ID: "n1", Type: models.NodeTypeService, Label: "n1"},
			"n2": {ID: "n2", Type: models.NodeTypeService, Label: "n2"},
		},
		edges:           map[string][]*models.Edge{},
		bidirectional:   true,
		getEdgesStarted: getEdgesStarted,
		releaseGetEdges: releaseGetEdges,
	}
	builder := NewBuilder(store)

	type res struct {
		view *models.GraphView
		err  error
	}
	done := make(chan res, 1)
	go func() {
		view, err := builder.TraverseGraph(ctx, "n1", models.TraversalOptions{MaxDepth: 2})
		done <- res{view: view, err: err}
	}()

	// Wait until the reader has already read empty edges from storage and is paused.
	<-getEdgesStarted

	// Commit a concurrent SaveEdge while the reader's GetEdges call is still in flight.
	if err := builder.versionedStore.SaveEdge(ctx, &models.Edge{
		ID: "e1", FromNodeID: "n1", ToNodeID: "n2", Type: models.EdgeTypeDependsOn, Weight: 1,
	}); err != nil {
		close(releaseGetEdges)
		t.Fatalf("concurrent SaveEdge: %v", err)
	}

	// Let the reader finish with its pre-write (stale) empty edge slice.
	close(releaseGetEdges)
	r := <-done
	if r.err != nil {
		t.Fatalf("in-flight traversal failed: %v", r.err)
	}

	// The stale empty result must NOT have been cached.
	if _, ok := builder.adjCache.GetEdges("n1"); ok {
		t.Fatal("optimistic revision check failed: stale pre-write edges were stored in AdjacencyCache")
	}

	// The next traversal must fetch the newly written edge and cache it.
	fresh, err := builder.TraverseGraph(ctx, "n1", models.TraversalOptions{MaxDepth: 2})
	if err != nil {
		t.Fatalf("fresh traversal: %v", err)
	}
	if !hasEdgeID(fresh.Edges, "e1") {
		t.Fatalf("expected fresh traversal to return e1, got %#v", fresh.Edges)
	}
	if cached, ok := builder.adjCache.GetEdges("n1"); !ok || len(cached) != 1 {
		t.Fatalf("expected fresh edges to be cached, ok=%v len=%d", ok, len(cached))
	}
}

// TestBidirectionalEndpointInvalidation verifies that SaveEdge invalidates both
// FromNodeID and ToNodeID (matching Postgres/DuckDB bidirectional GetEdges)
// while leaving unrelated cached nodes untouched.
func TestBidirectionalEndpointInvalidation(t *testing.T) {
	ctx := context.Background()
	store := &fakeGraphStore{
		nodes: map[string]*models.Node{
			"a": {ID: "a", Type: models.NodeTypeService, Label: "a"},
			"b": {ID: "b", Type: models.NodeTypeService, Label: "b"},
			"c": {ID: "c", Type: models.NodeTypeService, Label: "c"},
		},
		edges:          map[string][]*models.Edge{},
		bidirectional:  true,
		getEdgesByNode: map[string]int{},
	}
	builder := NewBuilder(store)

	for _, id := range []string{"a", "b", "c"} {
		if _, err := builder.TraverseGraph(ctx, id, models.TraversalOptions{MaxDepth: 1}); err != nil {
			t.Fatalf("prime %s: %v", id, err)
		}
	}

	if err := builder.versionedStore.SaveEdge(ctx, &models.Edge{
		ID: "e-ab", FromNodeID: "a", ToNodeID: "b", Type: models.EdgeTypeDependsOn, Weight: 1,
	}); err != nil {
		t.Fatalf("SaveEdge: %v", err)
	}

	viewA, err := builder.TraverseGraph(ctx, "a", models.TraversalOptions{MaxDepth: 2})
	if err != nil {
		t.Fatalf("traverse a: %v", err)
	}
	if !hasEdgeID(viewA.Edges, "e-ab") {
		t.Fatalf("expected a to observe e-ab, got %#v", viewA.Edges)
	}

	// b was also invalidated by SaveEdge(a -> b), so loading b's edges observes both edges.
	if err := builder.versionedStore.SaveEdge(ctx, &models.Edge{
		ID: "e-ab-2", FromNodeID: "a", ToNodeID: "b", Type: models.EdgeTypeDependsOn, Weight: 1,
	}); err != nil {
		t.Fatalf("SaveEdge 2: %v", err)
	}
	edgesB, err := builder.loadNodeEdges(ctx, "b")
	if err != nil {
		t.Fatalf("loadNodeEdges b: %v", err)
	}
	if len(edgesB) != 2 {
		t.Fatalf("expected ToNodeID b to observe both edges, got %d", len(edgesB))
	}

	// Unaffected node c must still be served from cache without another GetEdges call.
	if _, err := builder.TraverseGraph(ctx, "c", models.TraversalOptions{MaxDepth: 1}); err != nil {
		t.Fatalf("traverse c: %v", err)
	}
	store.mu.Lock()
	cCalls := store.getEdgesByNode["c"]
	store.mu.Unlock()
	if cCalls != 1 {
		t.Fatalf("expected unaffected node c to be queried only once (during prime), got %d", cCalls)
	}
}

// TestInvalidationHistoryOverflowFallsBackToFullReset verifies that when more
// edge writes occur than the bounded invalidation history retains, a lagging
// builder safely falls back to a full cache invalidation.
func TestInvalidationHistoryOverflowFallsBackToFullReset(t *testing.T) {
	ctx := context.Background()
	store := &fakeGraphStore{
		nodes: map[string]*models.Node{
			"n0": {ID: "n0", Type: models.NodeTypeService, Label: "n0"},
			"n1": {ID: "n1", Type: models.NodeTypeService, Label: "n1"},
		},
		edges:         map[string][]*models.Edge{},
		bidirectional: true,
	}
	vs := NewVersionedGraphStore(store)
	vs.maxHistoryEntries = 4
	builder := NewBuilder(vs)

	if _, err := builder.TraverseGraph(ctx, "n0", models.TraversalOptions{MaxDepth: 2}); err != nil {
		t.Fatalf("prime n0: %v", err)
	}

	// First edge affects n0; subsequent edges push n0's invalidation out of the history window.
	if err := vs.SaveEdge(ctx, &models.Edge{
		ID: "e0", FromNodeID: "n0", ToNodeID: "n1", Type: models.EdgeTypeDependsOn, Weight: 1,
	}); err != nil {
		t.Fatalf("SaveEdge e0: %v", err)
	}
	for i := 1; i <= 6; i++ {
		if err := vs.SaveEdge(ctx, &models.Edge{
			ID: fmt.Sprintf("e-other-%d", i), FromNodeID: "x", ToNodeID: "y", Type: models.EdgeTypeDependsOn, Weight: 1,
		}); err != nil {
			t.Fatalf("SaveEdge %d: %v", i, err)
		}
	}

	view, err := builder.TraverseGraph(ctx, "n0", models.TraversalOptions{MaxDepth: 2})
	if err != nil {
		t.Fatalf("traverse n0 after overflow: %v", err)
	}
	if !hasEdgeID(view.Edges, "e0") {
		t.Fatalf("expected full-reset fallback to observe e0, got %#v", view.Edges)
	}
}

// TestConcurrentWritersAndTraversalNonBlocking verifies that 8 concurrent
// writers execute storage I/O concurrently rather than serializing, and that
// waiting writes and single-node reads do not stall behind an active 25-node
// traversal.
func TestConcurrentWritersAndTraversalNonBlocking(t *testing.T) {
	ctx := context.Background()
	const ioLatency = 5 * time.Millisecond

	store := &fakeGraphStore{
		nodes:         map[string]*models.Node{},
		edges:         map[string][]*models.Edge{},
		bidirectional: true,
		ioDelay:       ioLatency,
	}
	for i := 0; i < 25; i++ {
		id := fmt.Sprintf("chain-%d", i)
		store.nodes[id] = &models.Node{ID: id, Type: models.NodeTypeService, Label: id}
		if i > 0 {
			prev := fmt.Sprintf("chain-%d", i-1)
			edge := &models.Edge{
				ID: fmt.Sprintf("chain-e-%d", i), FromNodeID: prev, ToNodeID: id,
				Type: models.EdgeTypeDependsOn, Weight: 1,
			}
			store.edges[prev] = append(store.edges[prev], edge)
			store.edges[id] = append(store.edges[id], edge)
		}
	}
	store.nodes["solo"] = &models.Node{ID: "solo", Type: models.NodeTypeService, Label: "solo"}

	vs := NewVersionedGraphStore(store)
	builder := NewBuilder(vs)

	// 1. Verify 8 concurrent writers execute concurrently (well under serialized 8 * 4 * ioLatency).
	const writers = 8
	const writesPerWriter = 4
	start := time.Now()
	var wg sync.WaitGroup
	errs := make(chan error, writers*writesPerWriter)
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for j := 0; j < writesPerWriter; j++ {
				err := vs.SaveEdge(ctx, &models.Edge{
					ID:         fmt.Sprintf("w-%d-%d", worker, j),
					FromNodeID: fmt.Sprintf("w-from-%d", worker),
					ToNodeID:   fmt.Sprintf("w-to-%d", worker),
					Type:       models.EdgeTypeDependsOn,
					Weight:     1,
				})
				if err != nil {
					errs <- err
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent SaveEdge error: %v", err)
	}
	parallelElapsed := time.Since(start)
	serializedLowerBound := time.Duration(writers*writesPerWriter) * ioLatency
	if parallelElapsed >= serializedLowerBound/2 {
		t.Fatalf("expected 8 concurrent writers to run in parallel (< %v), took %v (serialized lower bound %v)",
			serializedLowerBound/2, parallelElapsed, serializedLowerBound)
	}

	// 2. Start a 25-node traversal (takes ~25 * 2 * 5ms = ~250ms) and verify
	//    that a SaveEdge and a single-node TraverseGraph complete quickly without
	//    stalling behind the deep traversal.
	travDone := make(chan error, 1)
	go func() {
		_, err := builder.TraverseGraph(ctx, "chain-0", models.TraversalOptions{MaxDepth: 25})
		travDone <- err
	}()
	time.Sleep(15 * time.Millisecond) // let deep traversal get underway

	writeStart := time.Now()
	if err := vs.SaveEdge(ctx, &models.Edge{
		ID: "concurrent-e", FromNodeID: "solo", ToNodeID: "solo", Type: models.EdgeTypeDependsOn, Weight: 1,
	}); err != nil {
		t.Fatalf("SaveEdge during traversal: %v", err)
	}
	writeDur := time.Since(writeStart)

	readStart := time.Now()
	soloView, err := builder.TraverseGraph(ctx, "solo", models.TraversalOptions{MaxDepth: 1})
	if err != nil {
		t.Fatalf("single-node TraverseGraph during traversal: %v", err)
	}
	readDur := time.Since(readStart)

	if len(soloView.Edges) != 1 || soloView.Edges[0].ID != "concurrent-e" {
		t.Fatalf("expected solo traversal to see concurrent-e, got %#v", soloView.Edges)
	}

	if err := <-travDone; err != nil {
		t.Fatalf("25-node traversal failed: %v", err)
	}

	if writeDur > 100*time.Millisecond {
		t.Fatalf("SaveEdge stalled behind 25-node traversal: took %v", writeDur)
	}
	if readDur > 100*time.Millisecond {
		t.Fatalf("single-node TraverseGraph stalled behind 25-node traversal: took %v", readDur)
	}
}

type batchFakeGraphStore struct {
	fakeGraphStore
	saveBatchCalls int
	batchStarted   chan struct{}
	releaseBatch   chan struct{}
}

func (b *batchFakeGraphStore) SaveBatch(_ context.Context, nodes []*models.Node, edges []*models.Edge) error {
	b.saveBatchCalls++
	if b.batchStarted != nil {
		close(b.batchStarted)
		<-b.releaseBatch
	}
	if b.saveErr != nil {
		return b.saveErr
	}
	for _, n := range nodes {
		b.savedNodes = append(b.savedNodes, n)
		b.nodes[n.ID] = n
	}
	for _, e := range edges {
		b.savedEdges = append(b.savedEdges, e)
		b.edges[e.FromNodeID] = append(b.edges[e.FromNodeID], e)
	}
	return nil
}

func TestVersionedGraphStoreSaveBatchIncrementsRevisionOnce(t *testing.T) {
	store := &batchFakeGraphStore{
		fakeGraphStore: fakeGraphStore{
			nodes: map[string]*models.Node{},
			edges: map[string][]*models.Edge{},
		},
	}
	vstore := NewVersionedGraphStore(store)
	builder := NewBuilder(vstore)

	nodes := []*models.Node{
		{ID: "svc-a", Type: models.NodeTypeService, Label: "svc-a"},
		{ID: "e1", Type: models.NodeTypeLog, Label: "log"},
		{ID: "e2", Type: models.NodeTypeLog, Label: "log"},
		{ID: "e3", Type: models.NodeTypeLog, Label: "log"},
	}
	edges := []*models.Edge{
		{ID: "e1->e2:same_incident", FromNodeID: "e1", ToNodeID: "e2", Type: models.EdgeTypeSameIncident, Weight: 1},
		{ID: "e2->e1:same_incident", FromNodeID: "e2", ToNodeID: "e1", Type: models.EdgeTypeSameIncident, Weight: 1},
		{ID: "e1->e3:same_incident", FromNodeID: "e1", ToNodeID: "e3", Type: models.EdgeTypeSameIncident, Weight: 1},
		{ID: "e3->e1:same_incident", FromNodeID: "e3", ToNodeID: "e1", Type: models.EdgeTypeSameIncident, Weight: 1},
	}

	if err := vstore.SaveBatch(context.Background(), nodes, edges); err != nil {
		t.Fatalf("SaveBatch failed: %v", err)
	}
	if store.saveBatchCalls != 1 {
		t.Fatalf("expected underlying SaveBatch to be called once, got %d", store.saveBatchCalls)
	}
	if got := vstore.Version(); got != 1 {
		t.Fatalf("expected revision to increment once for the entire batch, got %d", got)
	}

	// Verify 2-hop outgoing traversal from e3 reaches e1 and e2 within fastDepth=3.
	view, err := builder.TraverseGraph(context.Background(), "e3", models.TraversalOptions{
		MaxDepth:  3,
		EdgeTypes: []models.EdgeType{models.EdgeTypeSameIncident},
	})
	if err != nil {
		t.Fatalf("TraverseGraph: %v", err)
	}
	if len(view.Nodes) != 3 {
		t.Fatalf("expected 3 nodes reachable within depth 3, got %d", len(view.Nodes))
	}
}

func TestVersionedGraphStoreSaveBatchFallbackIncrementsRevisionOnce(t *testing.T) {
	// fakeGraphStore does NOT implement storage.BatchGraphStore.
	store := &fakeGraphStore{
		nodes: map[string]*models.Node{},
		edges: map[string][]*models.Edge{},
	}
	vstore := NewVersionedGraphStore(store)

	nodes := []*models.Node{
		{ID: "n1", Type: models.NodeTypeLog, Label: "log"},
		{ID: "n2", Type: models.NodeTypeLog, Label: "log"},
	}
	edges := []*models.Edge{
		{ID: "n1->n2:same_trace", FromNodeID: "n1", ToNodeID: "n2", Type: models.EdgeTypeSameTrace, Weight: 1},
	}

	if err := vstore.SaveBatch(context.Background(), nodes, edges); err != nil {
		t.Fatalf("SaveBatch fallback failed: %v", err)
	}
	if got := vstore.Version(); got != 1 {
		t.Fatalf("expected fallback SaveBatch to increment revision once, got %d", got)
	}
	if len(store.savedNodes) != 2 || len(store.savedEdges) != 1 {
		t.Fatalf("expected 2 nodes and 1 edge saved, got nodes=%d edges=%d", len(store.savedNodes), len(store.savedEdges))
	}
}

func TestVersionedGraphStoreSaveBatchAllowsConcurrentReadsAndInvalidatesCache(t *testing.T) {
	ctx := context.Background()
	store := &batchFakeGraphStore{
		fakeGraphStore: fakeGraphStore{
			nodes: map[string]*models.Node{
				"n1": {ID: "n1", Type: models.NodeTypeLog, Label: "log"},
			},
			edges: map[string][]*models.Edge{},
		},
		batchStarted: make(chan struct{}),
		releaseBatch: make(chan struct{}),
	}
	vstore := NewVersionedGraphStore(store)
	builder := NewBuilder(vstore)

	// Prime the adjacency cache for n1 with no edges.
	initialView, err := builder.TraverseGraph(ctx, "n1", models.TraversalOptions{MaxDepth: 2})
	if err != nil {
		t.Fatalf("prime TraverseGraph: %v", err)
	}
	if len(initialView.Edges) != 0 {
		t.Fatalf("expected 0 initial edges, got %d", len(initialView.Edges))
	}

	writeDone := make(chan error, 1)
	go func() {
		writeDone <- vstore.SaveBatch(ctx,
			[]*models.Node{{ID: "n2", Type: models.NodeTypeLog, Label: "log"}},
			[]*models.Edge{{ID: "n1->n2", FromNodeID: "n1", ToNodeID: "n2", Type: models.EdgeTypeSameIncident, Weight: 1}},
		)
	}()

	<-store.batchStarted
	// Concurrent read must not block while SaveBatch storage I/O is in flight.
	if rev := vstore.Version(); rev != 0 {
		t.Fatalf("expected revision 0 while SaveBatch I/O is in flight, got %d", rev)
	}

	// Release SaveBatch; revision must increment once and cached adjacency for n1 must invalidate.
	close(store.releaseBatch)
	if err := <-writeDone; err != nil {
		t.Fatalf("SaveBatch error: %v", err)
	}
	if rev := vstore.Version(); rev != 1 {
		t.Fatalf("expected revision 1 after batch commit, got %d", rev)
	}

	updatedView, err := builder.TraverseGraph(ctx, "n1", models.TraversalOptions{MaxDepth: 2})
	if err != nil {
		t.Fatalf("TraverseGraph after SaveBatch: %v", err)
	}
	if !hasEdgeID(updatedView.Edges, "n1->n2") {
		t.Fatalf("expected TraverseGraph to observe n1->n2 after SaveBatch invalidation, got %#v", updatedView.Edges)
	}
}

type countingBatchGraphStore struct {
	fakeGraphStore
	getNodeCalls       int
	getNodesCalls      int
	getEdgesBatchCalls int
	batchEdgesStarted  chan struct{}
	releaseBatchEdges  chan struct{}
}

func (c *countingBatchGraphStore) GetNode(ctx context.Context, id string) (*models.Node, error) {
	c.mu.Lock()
	c.getNodeCalls++
	c.mu.Unlock()
	return c.fakeGraphStore.GetNode(ctx, id)
}

func (c *countingBatchGraphStore) GetNodes(_ context.Context, ids []string) (map[string]*models.Node, error) {
	if c.ioDelay > 0 {
		time.Sleep(c.ioDelay)
	}
	c.mu.Lock()
	c.getNodesCalls++
	nodeErr := c.nodeErr
	out := make(map[string]*models.Node, len(ids))
	if nodeErr == nil {
		for _, id := range ids {
			if node, ok := c.nodes[id]; ok {
				out[id] = node
			}
		}
	}
	c.mu.Unlock()
	if nodeErr != nil {
		return nil, nodeErr
	}
	return out, nil
}

func (c *countingBatchGraphStore) GetEdgesBatch(_ context.Context, nodeIDs []string, edgeType string) (map[string][]*models.Edge, error) {
	if c.ioDelay > 0 {
		time.Sleep(c.ioDelay)
	}
	c.mu.Lock()
	c.getEdgesBatchCalls++
	edgeErr := c.edgeErr
	started := c.batchEdgesStarted
	release := c.releaseBatchEdges
	if started != nil {
		c.batchEdgesStarted = nil
	}
	out := make(map[string][]*models.Edge, len(nodeIDs))
	if edgeErr == nil {
		for _, id := range nodeIDs {
			for _, edge := range c.edges[id] {
				if edgeType == "" || string(edge.Type) == edgeType {
					out[id] = append(out[id], edge)
				}
			}
		}
	}
	c.mu.Unlock()

	if edgeErr != nil {
		return nil, edgeErr
	}
	if started != nil {
		close(started)
		<-release
	}
	return out, nil
}

// buildDepth3Graph20Nodes creates a 20-node depth-3 tree:
// depth 0: 1 root (n0)
// depth 1: 4 nodes (n1..n4)
// depth 2: 15 nodes (n5..n19)
func buildDepth3Graph20Nodes(base time.Time) (map[string]*models.Node, map[string][]*models.Edge) {
	nodes := make(map[string]*models.Node, 20)
	edges := make(map[string][]*models.Edge, 20)
	for i := range 20 {
		id := fmt.Sprintf("n%d", i)
		nodes[id] = &models.Node{
			ID:        id,
			Type:      models.NodeTypeService,
			Label:     id,
			CreatedAt: base.Add(time.Duration(i) * time.Second),
		}
	}
	addEdge := func(from, to string) {
		e := &models.Edge{
			ID:         from + "->" + to,
			FromNodeID: from,
			ToNodeID:   to,
			Type:       models.EdgeTypeDependsOn,
			Weight:     1,
		}
		edges[from] = append(edges[from], e)
		if from != to {
			edges[to] = append(edges[to], e)
		}
	}
	for i := 1; i <= 4; i++ {
		addEdge("n0", fmt.Sprintf("n%d", i))
	}
	for i := 5; i < 20; i++ {
		parent := fmt.Sprintf("n%d", 1+(i-5)%4)
		addEdge(parent, fmt.Sprintf("n%d", i))
	}
	return nodes, edges
}

func TestTraverseGraphBatchQueryCount(t *testing.T) {
	ctx := context.Background()
	nodes, edges := buildDepth3Graph20Nodes(time.Now().Add(-time.Minute))
	store := &countingBatchGraphStore{
		fakeGraphStore: fakeGraphStore{
			nodes:         nodes,
			edges:         edges,
			bidirectional: true,
		},
	}
	builder := NewBuilder(store)

	// Cold traversal of 20-node depth-3 graph: <= 3 GetNodes, <= 3 GetEdgesBatch, 0 per-node calls.
	view, err := builder.TraverseGraph(ctx, "n0", models.TraversalOptions{MaxDepth: 3})
	if err != nil {
		t.Fatalf("cold TraverseGraph: %v", err)
	}
	if len(view.Nodes) != 20 {
		t.Fatalf("expected 20 nodes, got %d", len(view.Nodes))
	}
	if store.getNodeCalls != 0 || store.getEdgesCalls != 0 {
		t.Fatalf("expected 0 per-node calls, got GetNode=%d GetEdges=%d", store.getNodeCalls, store.getEdgesCalls)
	}
	if store.getNodesCalls > 3 {
		t.Fatalf("expected <= 3 GetNodes calls when cold, got %d", store.getNodesCalls)
	}
	if store.getEdgesBatchCalls > 3 {
		t.Fatalf("expected <= 3 GetEdgesBatch calls when cold, got %d", store.getEdgesBatchCalls)
	}

	// Warm traversal: 0 GetEdgesBatch calls, <= 3 GetNodes calls.
	store.getNodesCalls = 0
	store.getEdgesBatchCalls = 0
	warmView, err := builder.TraverseGraph(ctx, "n0", models.TraversalOptions{MaxDepth: 3})
	if err != nil {
		t.Fatalf("warm TraverseGraph: %v", err)
	}
	if len(warmView.Nodes) != 20 {
		t.Fatalf("expected 20 nodes when warm, got %d", len(warmView.Nodes))
	}
	if store.getEdgesBatchCalls != 0 {
		t.Fatalf("expected 0 GetEdgesBatch calls when warm, got %d", store.getEdgesBatchCalls)
	}
	if store.getNodesCalls > 3 {
		t.Fatalf("expected <= 3 GetNodes calls when warm, got %d", store.getNodesCalls)
	}

	// GetServiceGraph and GetIncidentGraph must not duplicate the root-node query.
	store.getNodesCalls = 0
	store.getNodeCalls = 0
	store.getEdgesBatchCalls = 0
	if _, err := builder.GetServiceGraph(ctx, "n0", 3); err != nil {
		t.Fatalf("GetServiceGraph: %v", err)
	}
	if store.getNodeCalls != 0 || store.getNodesCalls > 3 {
		t.Fatalf("GetServiceGraph duplicated root lookup: GetNode=%d GetNodes=%d", store.getNodeCalls, store.getNodesCalls)
	}

	store.getNodesCalls = 0
	store.getNodeCalls = 0
	if _, err := builder.GetIncidentGraph(ctx, "n0", 3); err != nil {
		t.Fatalf("GetIncidentGraph: %v", err)
	}
	if store.getNodeCalls != 0 || store.getNodesCalls > 3 {
		t.Fatalf("GetIncidentGraph duplicated root lookup: GetNode=%d GetNodes=%d", store.getNodeCalls, store.getNodesCalls)
	}

	// Missing root still returns wrapped storage.ErrNotFound.
	if _, err := builder.GetServiceGraph(ctx, "missing", 3); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("expected ErrNotFound for missing service root, got %v", err)
	}
	if _, err := builder.GetIncidentGraph(ctx, "missing", 3); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("expected ErrNotFound for missing incident root, got %v", err)
	}
}

func TestTraverseGraphBatchParity(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 5, 1, 10, 0, 0, 0, time.UTC)

	makeStore := func() *countingBatchGraphStore {
		e12 := &models.Edge{ID: "e12", FromNodeID: "n1", ToNodeID: "n2", Type: models.EdgeTypeDependsOn, Weight: 1}
		e21 := &models.Edge{ID: "e21", FromNodeID: "n2", ToNodeID: "n1", Type: models.EdgeTypeDependsOn, Weight: 1}
		e23 := &models.Edge{ID: "e23", FromNodeID: "n2", ToNodeID: "n3", Type: models.EdgeTypeSameIncident, Weight: 1}
		e2Miss := &models.Edge{ID: "e2m", FromNodeID: "n2", ToNodeID: "missing", Type: models.EdgeTypeDependsOn, Weight: 1}
		e1Old := &models.Edge{ID: "e1old", FromNodeID: "n1", ToNodeID: "old", Type: models.EdgeTypeDependsOn, Weight: 1}
		eOldLeaf := &models.Edge{ID: "eoldleaf", FromNodeID: "old", ToNodeID: "leaf", Type: models.EdgeTypeDependsOn, Weight: 1}
		return &countingBatchGraphStore{
			fakeGraphStore: fakeGraphStore{
				nodes: map[string]*models.Node{
					"n1":   {ID: "n1", Type: models.NodeTypeService, Label: "n1", CreatedAt: t0},
					"n2":   {ID: "n2", Type: models.NodeTypeService, Label: "n2", CreatedAt: t0.Add(time.Minute)},
					"n3":   {ID: "n3", Type: models.NodeTypeService, Label: "n3", CreatedAt: t0.Add(2 * time.Minute)},
					"old":  {ID: "old", Type: models.NodeTypeService, Label: "old", CreatedAt: t0.Add(-10 * time.Minute)},
					"leaf": {ID: "leaf", Type: models.NodeTypeService, Label: "leaf", CreatedAt: t0.Add(time.Minute)},
				},
				edges: map[string][]*models.Edge{
					"n1":   {e12, e21, e1Old},
					"n2":   {e12, e21, e23, e2Miss},
					"n3":   {e23},
					"old":  {e1Old, eOldLeaf},
					"leaf": {eOldLeaf},
				},
				bidirectional: true,
			},
		}
	}

	// MaxDepth = 1 visits only root node.
	view1, err := NewBuilder(makeStore()).TraverseGraph(ctx, "n1", models.TraversalOptions{MaxDepth: 1})
	if err != nil {
		t.Fatalf("MaxDepth=1: %v", err)
	}
	if len(view1.Nodes) != 1 || view1.Nodes[0].ID != "n1" || len(view1.Edges) != 0 {
		t.Fatalf("MaxDepth=1 unexpected result: nodes=%d edges=%d", len(view1.Nodes), len(view1.Edges))
	}

	// TimeWindow + EdgeTypes + cycles + missing node + dangling edges.
	minT := t0.Add(-time.Minute)
	maxT := t0.Add(90 * time.Second)
	view, err := NewBuilder(makeStore()).TraverseGraph(ctx, "n1", models.TraversalOptions{
		MaxDepth:      4,
		EdgeTypes:     []models.EdgeType{models.EdgeTypeDependsOn},
		TimeWindowMin: &minT,
		TimeWindowMax: &maxT,
	})
	if err != nil {
		t.Fatalf("filtered traverse: %v", err)
	}
	if len(view.Nodes) != 2 {
		t.Fatalf("expected 2 nodes (n1, n2; old and leaf excluded by time window, n3 excluded by EdgeTypes/MaxTime), got %d", len(view.Nodes))
	}
	assertEdgesResolveToNodes(t, view)
	for _, e := range view.Edges {
		if e.Type != models.EdgeTypeDependsOn {
			t.Fatalf("unexpected edge type %q", e.Type)
		}
	}
}

func TestBatchOptimisticRevisionCheckDoesNotCacheStaleEdges(t *testing.T) {
	ctx := context.Background()
	started := make(chan struct{})
	release := make(chan struct{})
	store := &countingBatchGraphStore{
		fakeGraphStore: fakeGraphStore{
			nodes: map[string]*models.Node{
				"n1": {ID: "n1", Type: models.NodeTypeService, Label: "n1"},
				"n2": {ID: "n2", Type: models.NodeTypeService, Label: "n2"},
			},
			edges:         map[string][]*models.Edge{},
			bidirectional: true,
		},
		batchEdgesStarted: started,
		releaseBatchEdges: release,
	}
	builder := NewBuilder(store)

	done := make(chan error, 1)
	go func() {
		_, err := builder.TraverseGraph(ctx, "n1", models.TraversalOptions{MaxDepth: 2})
		done <- err
	}()

	<-started
	if err := builder.versionedStore.SaveEdge(ctx, &models.Edge{
		ID: "e1", FromNodeID: "n1", ToNodeID: "n2", Type: models.EdgeTypeDependsOn, Weight: 1,
	}); err != nil {
		close(release)
		t.Fatalf("concurrent SaveEdge: %v", err)
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatalf("in-flight traversal failed: %v", err)
	}

	if _, ok := builder.AdjacencyCache().GetEdges("n1"); ok {
		t.Fatal("stale batch-loaded empty edges must not be cached after concurrent write")
	}

	fresh, err := builder.TraverseGraph(ctx, "n1", models.TraversalOptions{MaxDepth: 2})
	if err != nil {
		t.Fatalf("fresh traversal: %v", err)
	}
	if !hasEdgeID(fresh.Edges, "e1") {
		t.Fatalf("expected fresh traversal to observe e1, got %#v", fresh.Edges)
	}
}

func TestBuildersShareAdjacencyCacheViaVersionedGraphStore(t *testing.T) {
	ctx := context.Background()
	nodes, edges := buildDepth3Graph20Nodes(time.Now())
	store := &countingBatchGraphStore{
		fakeGraphStore: fakeGraphStore{
			nodes:         nodes,
			edges:         edges,
			bidirectional: true,
		},
	}
	vs := NewVersionedGraphStore(store)
	b1 := NewBuilder(vs)
	b2 := NewBuilder(vs)

	if b1.AdjacencyCache() != b2.AdjacencyCache() {
		t.Fatal("expected builders sharing a VersionedGraphStore to share the same AdjacencyCache instance")
	}

	if _, err := b1.TraverseGraph(ctx, "n0", models.TraversalOptions{MaxDepth: 3}); err != nil {
		t.Fatalf("b1 traverse: %v", err)
	}
	store.getEdgesBatchCalls = 0

	if _, err := b2.TraverseGraph(ctx, "n0", models.TraversalOptions{MaxDepth: 3}); err != nil {
		t.Fatalf("b2 traverse: %v", err)
	}
	if store.getEdgesBatchCalls != 0 {
		t.Fatalf("expected b2 to hit shared AdjacencyCache with 0 GetEdgesBatch calls, got %d", store.getEdgesBatchCalls)
	}
}
