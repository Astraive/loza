package graph

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/astraive/loza/cortex/internal/models"
	"github.com/astraive/loza/cortex/internal/storage"
)

// perNodeOnlyGraphStore wraps a storage.GraphStore without exposing
// storage.BatchGraphReadStore so benchmarks can directly compare per-node
// SQL round-trips (before) against batched frontier queries (after) on the
// exact same DuckDB dataset.
type perNodeOnlyGraphStore struct {
	inner storage.GraphStore
}

func (p perNodeOnlyGraphStore) SaveNode(ctx context.Context, node *models.Node) error {
	return p.inner.SaveNode(ctx, node)
}
func (p perNodeOnlyGraphStore) EnsureNode(ctx context.Context, node *models.Node) error {
	return p.inner.EnsureNode(ctx, node)
}
func (p perNodeOnlyGraphStore) GetNode(ctx context.Context, id string) (*models.Node, error) {
	return p.inner.GetNode(ctx, id)
}
func (p perNodeOnlyGraphStore) ListNodes(ctx context.Context, nodeType string, limit int) ([]*models.Node, error) {
	return p.inner.ListNodes(ctx, nodeType, limit)
}
func (p perNodeOnlyGraphStore) NodesExist(ctx context.Context, ids []string) (map[string]bool, error) {
	return p.inner.NodesExist(ctx, ids)
}
func (p perNodeOnlyGraphStore) SaveEdge(ctx context.Context, edge *models.Edge) error {
	return p.inner.SaveEdge(ctx, edge)
}
func (p perNodeOnlyGraphStore) GetEdges(ctx context.Context, nodeID string, edgeType string) ([]*models.Edge, error) {
	return p.inner.GetEdges(ctx, nodeID, edgeType)
}
func (p perNodeOnlyGraphStore) Traverse(ctx context.Context, startNodeID string, opts models.TraversalOptions) (*models.GraphView, error) {
	return p.inner.Traverse(ctx, startNodeID, opts)
}

func seedBenchmarkDuckDBGraph(b *testing.B, levels, branching int) storage.GraphStore {
	b.Helper()
	ctx := context.Background()
	stor, err := storage.NewDuckDBStorage(filepath.Join(b.TempDir(), "bench.duckdb"))
	if err != nil {
		b.Fatalf("open duckdb: %v", err)
	}
	b.Cleanup(func() { _ = stor.Close() })
	if err := stor.Init(ctx); err != nil {
		b.Fatalf("init duckdb: %v", err)
	}

	batchStore, ok := stor.Graph().(storage.BatchGraphStore)
	if !ok {
		b.Fatal("DuckDBGraphStore must implement BatchGraphStore")
	}

	t0 := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	nodes := []*models.Node{
		{ID: "n-0", Type: models.NodeTypeService, Label: "n-0", CreatedAt: t0},
	}
	var edges []*models.Edge
	frontier := []string{"n-0"}
	nextID := 1
	for level := 1; level < levels; level++ {
		var nextFrontier []string
		// Cap frontier width per level so depth-10 graphs stay realistic (~100 nodes).
		maxPerLevel := 12
		for _, parent := range frontier {
			for range branching {
				if len(nextFrontier) >= maxPerLevel {
					break
				}
				id := fmt.Sprintf("n-%d", nextID)
				nextID++
				nodes = append(nodes, &models.Node{
					ID:        id,
					Type:      models.NodeTypeService,
					Label:     id,
					CreatedAt: t0.Add(time.Duration(nextID) * time.Millisecond),
				})
				edges = append(edges, &models.Edge{
					ID:         parent + "->" + id,
					FromNodeID: parent,
					ToNodeID:   id,
					Type:       models.EdgeTypeDependsOn,
					Weight:     1,
					CreatedAt:  t0,
				})
				nextFrontier = append(nextFrontier, id)
			}
			if len(nextFrontier) >= maxPerLevel {
				break
			}
		}
		frontier = nextFrontier
	}

	if err := batchStore.SaveBatch(ctx, nodes, edges); err != nil {
		b.Fatalf("SaveBatch: %v", err)
	}
	return stor.Graph()
}

func BenchmarkTraverseGraph(b *testing.B) {
	ctx := context.Background()
	cases := []struct {
		name      string
		depth     int
		branching int
	}{
		{name: "Depth3_Fast", depth: 3, branching: 4},
		{name: "Depth10_Deep", depth: 10, branching: 2},
	}

	for _, tc := range cases {
		store := seedBenchmarkDuckDBGraph(b, tc.depth, tc.branching)
		perNode := perNodeOnlyGraphStore{inner: store}
		opts := models.TraversalOptions{MaxDepth: tc.depth}

		b.Run(tc.name+"/Cold_PerNode", func(b *testing.B) {
			b.ResetTimer()
			for range b.N {
				builder := NewBuilder(perNode)
				if _, err := builder.TraverseGraph(ctx, "n-0", opts); err != nil {
					b.Fatalf("TraverseGraph: %v", err)
				}
			}
		})

		b.Run(tc.name+"/Cold_Batched", func(b *testing.B) {
			b.ResetTimer()
			for range b.N {
				builder := NewBuilder(store)
				if _, err := builder.TraverseGraph(ctx, "n-0", opts); err != nil {
					b.Fatalf("TraverseGraph: %v", err)
				}
			}
		})

		b.Run(tc.name+"/Warm_PerNode", func(b *testing.B) {
			builder := NewBuilder(perNode)
			if _, err := builder.TraverseGraph(ctx, "n-0", opts); err != nil {
				b.Fatalf("prime: %v", err)
			}
			b.ResetTimer()
			for range b.N {
				if _, err := builder.TraverseGraph(ctx, "n-0", opts); err != nil {
					b.Fatalf("TraverseGraph: %v", err)
				}
			}
		})

		b.Run(tc.name+"/Warm_Batched", func(b *testing.B) {
			builder := NewBuilder(store)
			if _, err := builder.TraverseGraph(ctx, "n-0", opts); err != nil {
				b.Fatalf("prime: %v", err)
			}
			b.ResetTimer()
			for range b.N {
				if _, err := builder.TraverseGraph(ctx, "n-0", opts); err != nil {
					b.Fatalf("TraverseGraph: %v", err)
				}
			}
		})
	}
}
