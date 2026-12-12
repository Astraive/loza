package graph

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/astraive/loza/cortex/internal/models"
	"github.com/astraive/loza/cortex/internal/storage"
)

// AdjacencyCache preloads edges into memory for fast in-memory BFS.
type AdjacencyCache struct {
	edges map[string][]*models.Edge // nodeID -> edges
	mu    sync.RWMutex
}

func NewAdjacencyCache() *AdjacencyCache {
	return &AdjacencyCache{
		edges: make(map[string][]*models.Edge),
	}
}

// GetEdges returns the cached edges for nodeID and whether the node has been
// loaded into the cache. The boolean is the load sentinel: it distinguishes a
// node that was never cached from one cached with no (or nil) edges, which a
// nil-slice check alone cannot do.
func (c *AdjacencyCache) GetEdges(nodeID string) ([]*models.Edge, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	edges, ok := c.edges[nodeID]
	return edges, ok
}

func (c *AdjacencyCache) SetEdges(nodeID string, edges []*models.Edge) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.edges[nodeID] = edges
}

func (c *AdjacencyCache) InvalidateNodes(nodeIDs ...string) {
	if len(nodeIDs) == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, nodeID := range nodeIDs {
		delete(c.edges, nodeID)
	}
}

func (c *AdjacencyCache) Invalidate() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.edges = make(map[string][]*models.Edge)
}

type Builder struct {
	graphStore      storage.GraphStore
	versionedStore  *VersionedGraphStore
	adjCache        *AdjacencyCache
	cacheMu         sync.RWMutex
	cacheRevision   uint64
	defaultMaxDepth int
}

func NewBuilder(store storage.GraphStore) *Builder {
	versionedStore, ok := store.(*VersionedGraphStore)
	if !ok {
		versionedStore = NewVersionedGraphStore(store)
	}
	return &Builder{
		graphStore:      versionedStore,
		versionedStore:  versionedStore,
		adjCache:        NewAdjacencyCache(),
		cacheRevision:   versionedStore.Version(),
		defaultMaxDepth: 3,
	}
}

func (b *Builder) syncCacheLocked() uint64 {
	currentRev, invalidatedNodes, fullReset := b.versionedStore.invalidationsSince(b.cacheRevision)
	if currentRev != b.cacheRevision {
		if fullReset {
			b.adjCache.Invalidate()
		} else if len(invalidatedNodes) > 0 {
			b.adjCache.InvalidateNodes(invalidatedNodes...)
		}
		b.cacheRevision = currentRev
	}
	return b.cacheRevision
}

func (b *Builder) syncCache() uint64 {
	b.cacheMu.Lock()
	defer b.cacheMu.Unlock()
	return b.syncCacheLocked()
}

// loadNodeEdges returns edges for nodeID using targeted invalidation and an
// optimistic revision check so no lock is held across storage I/O and stale
// results fetched concurrently with a write are never stored in the cache.
func (b *Builder) loadNodeEdges(ctx context.Context, nodeID string) ([]*models.Edge, error) {
	storeRev := b.versionedStore.Version()

	b.cacheMu.RLock()
	if b.cacheRevision == storeRev {
		edges, ok := b.adjCache.GetEdges(nodeID)
		b.cacheMu.RUnlock()
		if ok {
			return edges, nil
		}
		return b.fetchAndCacheEdges(ctx, nodeID, storeRev)
	}
	b.cacheMu.RUnlock()

	b.cacheMu.Lock()
	revBefore := b.syncCacheLocked()
	edges, ok := b.adjCache.GetEdges(nodeID)
	b.cacheMu.Unlock()
	if ok {
		return edges, nil
	}

	return b.fetchAndCacheEdges(ctx, nodeID, revBefore)
}

func (b *Builder) fetchAndCacheEdges(ctx context.Context, nodeID string, revBefore uint64) ([]*models.Edge, error) {
	edges, err := b.versionedStore.GetEdges(ctx, nodeID, "")
	if err != nil {
		return nil, fmt.Errorf("load graph edges for %q: %w", nodeID, err)
	}

	b.cacheMu.Lock()
	if b.versionedStore.Version() == revBefore && b.cacheRevision == revBefore {
		b.adjCache.SetEdges(nodeID, edges)
	}
	b.cacheMu.Unlock()
	return edges, nil
}

// WithDefaultMaxDepth sets the default traversal depth.
func (b *Builder) WithDefaultMaxDepth(depth int) *Builder {
	if depth > 0 {
		b.defaultMaxDepth = depth
	}
	return b
}

func (b *Builder) GraphStore() storage.GraphStore {
	return b.graphStore
}

func (b *Builder) AddNode(ctx context.Context, node *models.Node) error {
	if err := node.Validate(); err != nil {
		return fmt.Errorf("node validation failed: %w", err)
	}
	node.CreatedAt = time.Now()
	if err := b.graphStore.SaveNode(ctx, node); err != nil {
		return err
	}
	b.syncCache()
	return nil
}

func (b *Builder) AddEdge(ctx context.Context, edge *models.Edge) error {
	if err := edge.Validate(); err != nil {
		return fmt.Errorf("edge validation failed: %w", err)
	}

	_, err := b.graphStore.GetNode(ctx, edge.FromNodeID)
	if err != nil {
		return fmt.Errorf("from_node_id %s does not exist: %w", edge.FromNodeID, err)
	}

	_, err = b.graphStore.GetNode(ctx, edge.ToNodeID)
	if err != nil {
		return fmt.Errorf("to_node_id %s does not exist: %w", edge.ToNodeID, err)
	}

	edge.CreatedAt = time.Now()
	if err := b.graphStore.SaveEdge(ctx, edge); err != nil {
		return err
	}
	b.syncCache()
	return nil
}

func (b *Builder) GetNode(ctx context.Context, nodeID string) (*models.Node, error) {
	return b.graphStore.GetNode(ctx, nodeID)
}

func (b *Builder) GetEdges(ctx context.Context, nodeID string, edgeType string) ([]*models.Edge, error) {
	return b.graphStore.GetEdges(ctx, nodeID, edgeType)
}

func (b *Builder) TraverseGraph(ctx context.Context, startNodeID string, opts models.TraversalOptions) (*models.GraphView, error) {
	if opts.MaxDepth == 0 {
		opts.MaxDepth = b.defaultMaxDepth
	}
	return b.traverseGraph(ctx, startNodeID, opts)
}

func (b *Builder) traverseGraph(ctx context.Context, startNodeID string, opts models.TraversalOptions) (*models.GraphView, error) {
	visited := make(map[string]bool)
	var queue []string
	queue = append(queue, startNodeID)

	allNodes := make([]*models.Node, 0)
	// Candidate edges are collected during traversal and filtered against the
	// final node set below, so an edge is never returned unless both of its
	// endpoints are part of the view.
	var candidateEdges []*models.Edge

	currentDepth := 0
	for len(queue) > 0 && currentDepth < opts.MaxDepth {
		levelSize := len(queue)
		for i := range levelSize {
			nodeID := queue[i]
			if visited[nodeID] {
				continue
			}
			visited[nodeID] = true

			node, err := b.versionedStore.GetNode(ctx, nodeID)
			if err != nil {
				if errors.Is(err, storage.ErrNotFound) {
					continue
				}
				return nil, fmt.Errorf("load graph node %q: %w", nodeID, err)
			}

			if opts.TimeWindowMin != nil && node.CreatedAt.Before(*opts.TimeWindowMin) {
				continue
			}
			if opts.TimeWindowMax != nil && node.CreatedAt.After(*opts.TimeWindowMax) {
				continue
			}

			allNodes = append(allNodes, node)

			// Use adjacency cache for edges with targeted invalidation and an
			// optimistic revision check. The boolean load sentinel tells an
			// unloaded node apart from one cached with zero edges.
			edges, err := b.loadNodeEdges(ctx, nodeID)
			if err != nil {
				return nil, err
			}

			for _, edge := range edges {
				if len(opts.EdgeTypes) > 0 {
					found := false
					for _, t := range opts.EdgeTypes {
						if edge.Type == t {
							found = true
							break
						}
					}
					if !found {
						continue
					}
				}

				candidateEdges = append(candidateEdges, edge)

				if !visited[edge.ToNodeID] {
					queue = append(queue, edge.ToNodeID)
				}
			}
		}
		queue = queue[levelSize:]
		currentDepth++
	}

	// An edge can point at a node that is absent from the view: beyond MaxDepth,
	// excluded by the time window, or missing from the store. Drop those dangling
	// references so every returned edge resolves to a node in the view.
	nodeIDs := make(map[string]struct{}, len(allNodes))
	for _, node := range allNodes {
		nodeIDs[node.ID] = struct{}{}
	}
	allEdges := make([]*models.Edge, 0)
	for _, edge := range candidateEdges {
		if _, ok := nodeIDs[edge.FromNodeID]; !ok {
			continue
		}
		if _, ok := nodeIDs[edge.ToNodeID]; !ok {
			continue
		}
		allEdges = append(allEdges, edge)
	}

	return &models.GraphView{Nodes: allNodes, Edges: allEdges}, nil
}

func (b *Builder) GetServiceGraph(ctx context.Context, service string, depth int) (*models.GraphView, error) {
	if _, err := b.graphStore.GetNode(ctx, service); err != nil {
		return nil, fmt.Errorf("service graph root: %w", err)
	}
	opts := models.TraversalOptions{
		MaxDepth: depth,
	}
	return b.TraverseGraph(ctx, service, opts)
}

func (b *Builder) GetIncidentGraph(ctx context.Context, incidentID string, depth int) (*models.GraphView, error) {
	_, err := b.graphStore.GetNode(ctx, incidentID)
	if err != nil {
		return nil, fmt.Errorf("incident node not found: %w", err)
	}

	opts := models.TraversalOptions{
		MaxDepth: depth,
	}
	return b.TraverseGraph(ctx, incidentID, opts)
}

func init() {
	_ = models.NodeTypeService
}
