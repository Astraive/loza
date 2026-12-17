package api

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/astraive/loza/cortex/internal/config"
	"github.com/astraive/loza/cortex/internal/graph"
	"github.com/astraive/loza/cortex/internal/models"
	"github.com/astraive/loza/cortex/internal/storage"
)

type sharedCacheTestGraphStore struct {
	mu                 sync.Mutex
	nodes              map[string]*models.Node
	edges              map[string][]*models.Edge
	getEdgesBatchCalls int
}

func (s *sharedCacheTestGraphStore) SaveNode(_ context.Context, node *models.Node) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.nodes[node.ID] = node
	return nil
}

func (s *sharedCacheTestGraphStore) EnsureNode(_ context.Context, node *models.Node) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.nodes[node.ID]; !ok {
		s.nodes[node.ID] = node
	}
	return nil
}

func (s *sharedCacheTestGraphStore) GetNode(_ context.Context, id string) (*models.Node, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if n, ok := s.nodes[id]; ok {
		return n, nil
	}
	return nil, storage.ErrNotFound
}

func (s *sharedCacheTestGraphStore) GetNodes(_ context.Context, ids []string) (map[string]*models.Node, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]*models.Node, len(ids))
	for _, id := range ids {
		if n, ok := s.nodes[id]; ok {
			out[id] = n
		}
	}
	return out, nil
}

func (s *sharedCacheTestGraphStore) ListNodes(_ context.Context, _ string, _ int) ([]*models.Node, error) {
	return nil, nil
}

func (s *sharedCacheTestGraphStore) NodesExist(_ context.Context, ids []string) (map[string]bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]bool, len(ids))
	for _, id := range ids {
		if _, ok := s.nodes[id]; ok {
			out[id] = true
		}
	}
	return out, nil
}

func (s *sharedCacheTestGraphStore) SaveEdge(_ context.Context, edge *models.Edge) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.edges[edge.FromNodeID] = append(s.edges[edge.FromNodeID], edge)
	if edge.ToNodeID != edge.FromNodeID {
		s.edges[edge.ToNodeID] = append(s.edges[edge.ToNodeID], edge)
	}
	return nil
}

func (s *sharedCacheTestGraphStore) GetEdges(_ context.Context, nodeID string, _ string) ([]*models.Edge, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.edges[nodeID], nil
}

func (s *sharedCacheTestGraphStore) GetEdgesBatch(_ context.Context, nodeIDs []string, _ string) (map[string][]*models.Edge, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.getEdgesBatchCalls++
	out := make(map[string][]*models.Edge, len(nodeIDs))
	for _, id := range nodeIDs {
		out[id] = s.edges[id]
	}
	return out, nil
}

func (s *sharedCacheTestGraphStore) Traverse(_ context.Context, _ string, _ models.TraversalOptions) (*models.GraphView, error) {
	return &models.GraphView{}, nil
}

func TestHTTPGraphQLAndGRPCShareAdjacencyCache(t *testing.T) {
	ctx := context.Background()
	now := time.Now()
	e1 := &models.Edge{ID: "svc-a->svc-b", FromNodeID: "svc-a", ToNodeID: "svc-b", Type: models.EdgeTypeDependsOn, Weight: 1}
	graphStore := &sharedCacheTestGraphStore{
		nodes: map[string]*models.Node{
			"svc-a": {ID: "svc-a", Type: models.NodeTypeService, Label: "svc-a", CreatedAt: now},
			"svc-b": {ID: "svc-b", Type: models.NodeTypeService, Label: "svc-b", CreatedAt: now},
		},
		edges: map[string][]*models.Edge{
			"svc-a": {e1},
			"svc-b": {e1},
		},
	}

	stor := newRedactionTestStorage(&redactionTestEventStore{})
	cfg, err := config.Default()
	if err != nil {
		t.Fatalf("config.Default: %v", err)
	}

	sharedVersioned := graph.NewVersionedGraphStore(graphStore)
	httpSrv := NewServer(cfg, stor, sharedVersioned)
	t.Cleanup(httpSrv.Stop)
	grpcSrv := NewGRPCServer(cfg, stor, sharedVersioned)

	httpCache := httpSrv.graph.AdjacencyCache()
	graphqlCache := httpSrv.graphql.graph.AdjacencyCache()
	grpcCache := grpcSrv.graph.AdjacencyCache()

	if httpCache == nil {
		t.Fatal("expected non-nil AdjacencyCache")
	}
	if httpCache != graphqlCache {
		t.Fatal("expected HTTP and GraphQL servers to share the exact same AdjacencyCache instance")
	}
	if httpCache != grpcCache {
		t.Fatal("expected HTTP and gRPC servers to share the exact same AdjacencyCache instance")
	}
	if httpSrv.graph != httpSrv.graphql.graph {
		t.Fatal("expected HTTP and GraphQL servers to share the same graph.Builder instance")
	}

	// Warm the cache via HTTP graph builder; GraphQL and gRPC must hit the warm cache with 0 edge batch queries.
	if _, err := httpSrv.graph.GetServiceGraph(ctx, "svc-a", 2); err != nil {
		t.Fatalf("HTTP GetServiceGraph: %v", err)
	}
	graphStore.mu.Lock()
	coldCalls := graphStore.getEdgesBatchCalls
	graphStore.getEdgesBatchCalls = 0
	graphStore.mu.Unlock()
	if coldCalls == 0 {
		t.Fatal("expected cold HTTP traversal to query GetEdgesBatch")
	}

	if _, err := httpSrv.graphql.graph.GetServiceGraph(ctx, "svc-a", 2); err != nil {
		t.Fatalf("GraphQL GetServiceGraph: %v", err)
	}
	if _, err := grpcSrv.graph.GetServiceGraph(ctx, "svc-a", 2); err != nil {
		t.Fatalf("gRPC GetServiceGraph: %v", err)
	}

	graphStore.mu.Lock()
	warmCalls := graphStore.getEdgesBatchCalls
	graphStore.mu.Unlock()
	if warmCalls != 0 {
		t.Fatalf("expected GraphQL and gRPC traversals to hit shared warm cache (0 GetEdgesBatch calls), got %d", warmCalls)
	}
}
