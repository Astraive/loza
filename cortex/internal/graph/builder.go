package graph

import (
	"context"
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

// GetEdgesBatch retrieves cached edges for nodeIDs in a single read-lock
// acquisition, returning the hit map and the ordered list of cache-miss IDs.
func (c *AdjacencyCache) GetEdgesBatch(nodeIDs []string) (map[string][]*models.Edge, []string) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	hits := make(map[string][]*models.Edge, len(nodeIDs))
	var misses []string
	for _, nodeID := range nodeIDs {
		if edges, ok := c.edges[nodeID]; ok {
			hits[nodeID] = edges
		} else {
			misses = append(misses, nodeID)
		}
	}
	return hits, misses
}

// SetEdgesBatch stores adjacency entries for every nodeID in nodeIDs (including
// empty/nil slices so the load sentinel distinguishes cached empty nodes from
// unloaded nodes) in a single write-lock acquisition.
func (c *AdjacencyCache) SetEdgesBatch(nodeIDs []string, fetched map[string][]*models.Edge) {
	if len(nodeIDs) == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, nodeID := range nodeIDs {
		c.edges[nodeID] = fetched[nodeID]
	}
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
	sharedCache     *sharedAdjacencyCache
	defaultMaxDepth int
}

func NewBuilder(store storage.GraphStore) *Builder {
	versionedStore, ok := store.(*VersionedGraphStore)
	if !ok {
		versionedStore = NewVersionedGraphStore(store)
	}
	shared := versionedStore.adjacencyCache()
	return &Builder{
		graphStore:      versionedStore,
		versionedStore:  versionedStore,
		adjCache:        shared.cache,
		sharedCache:     shared,
		defaultMaxDepth: 3,
	}
}

// AdjacencyCache returns the underlying shared AdjacencyCache used by this builder.
func (b *Builder) AdjacencyCache() *AdjacencyCache {
	return b.adjCache
}

func (b *Builder) syncCacheLocked() uint64 {
	currentRev, invalidatedNodes, fullReset := b.versionedStore.invalidationsSince(b.sharedCache.revision)
	if currentRev != b.sharedCache.revision {
		if fullReset {
			b.adjCache.Invalidate()
		} else if len(invalidatedNodes) > 0 {
			b.adjCache.InvalidateNodes(invalidatedNodes...)
		}
		b.sharedCache.revision = currentRev
	}
	return b.sharedCache.revision
}

func (b *Builder) syncCache() uint64 {
	b.sharedCache.mu.Lock()
	defer b.sharedCache.mu.Unlock()
	return b.syncCacheLocked()
}

// loadNodeEdges returns edges for nodeID using targeted invalidation and an
// optimistic revision check so no lock is held across storage I/O and stale
// results fetched concurrently with a write are never stored in the cache.
func (b *Builder) loadNodeEdges(ctx context.Context, nodeID string) ([]*models.Edge, error) {
	edgesByNode, err := b.loadFrontierEdges(ctx, []string{nodeID})
	if err != nil {
		return nil, err
	}
	return edgesByNode[nodeID], nil
}

// loadFrontierEdges loads adjacency for all nodeIDs in a BFS frontier: it
// synchronizes the shared AdjacencyCache once, fetches all cache misses in a
// single GetEdgesBatch call without holding any lock across storage I/O, and
// stores the fetched entries (including empty slices) only if no concurrent
// write advanced the store revision.
func (b *Builder) loadFrontierEdges(ctx context.Context, nodeIDs []string) (map[string][]*models.Edge, error) {
	if len(nodeIDs) == 0 {
		return make(map[string][]*models.Edge), nil
	}

	storeRev := b.versionedStore.Version()
	var (
		result    map[string][]*models.Edge
		missing   []string
		revBefore uint64
	)

	b.sharedCache.mu.RLock()
	if b.sharedCache.revision == storeRev {
		revBefore = storeRev
		result, missing = b.adjCache.GetEdgesBatch(nodeIDs)
		b.sharedCache.mu.RUnlock()
	} else {
		b.sharedCache.mu.RUnlock()

		b.sharedCache.mu.Lock()
		revBefore = b.syncCacheLocked()
		result, missing = b.adjCache.GetEdgesBatch(nodeIDs)
		b.sharedCache.mu.Unlock()
	}

	if len(missing) == 0 {
		return result, nil
	}

	fetched, err := b.versionedStore.GetEdgesBatch(ctx, missing, "")
	if err != nil {
		return nil, fmt.Errorf("load graph edges batch: %w", err)
	}

	b.sharedCache.mu.Lock()
	if b.versionedStore.Version() == revBefore && b.sharedCache.revision == revBefore {
		b.adjCache.SetEdgesBatch(missing, fetched)
	}
	b.sharedCache.mu.Unlock()

	for _, nodeID := range missing {
		result[nodeID] = fetched[nodeID]
	}
	return result, nil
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
	return b.traverseGraphWithRoot(ctx, startNodeID, opts, nil)
}

func (b *Builder) traverseGraph(ctx context.Context, startNodeID string, opts models.TraversalOptions) (*models.GraphView, error) {
	return b.traverseGraphWithRoot(ctx, startNodeID, opts, nil)
}

func (b *Builder) traverseGraphWithRoot(ctx context.Context, startNodeID string, opts models.TraversalOptions, preloadedRoot *models.Node) (*models.GraphView, error) {
	visited := make(map[string]bool)
	frontier := []string{startNodeID}

	var edgeTypeFilter map[models.EdgeType]struct{}
	if len(opts.EdgeTypes) > 0 {
		edgeTypeFilter = make(map[models.EdgeType]struct{}, len(opts.EdgeTypes))
		for _, t := range opts.EdgeTypes {
			edgeTypeFilter[t] = struct{}{}
		}
	}

	allNodes := make([]*models.Node, 0)
	// Candidate edges are collected during traversal and filtered against the
	// final node set below, so an edge is never returned unless both of its
	// endpoints are part of the view.
	var candidateEdges []*models.Edge

	currentDepth := 0
	for len(frontier) > 0 && currentDepth < opts.MaxDepth {
		levelIDs := make([]string, 0, len(frontier))
		for _, nodeID := range frontier {
			if visited[nodeID] {
				continue
			}
			visited[nodeID] = true
			levelIDs = append(levelIDs, nodeID)
		}
		if len(levelIDs) == 0 {
			break
		}

		var (
			nodesByID map[string]*models.Node
			err       error
		)
		if currentDepth == 0 && preloadedRoot != nil && len(levelIDs) == 1 && levelIDs[0] == preloadedRoot.ID {
			nodesByID = map[string]*models.Node{preloadedRoot.ID: preloadedRoot}
		} else {
			nodesByID, err = b.versionedStore.GetNodes(ctx, levelIDs)
			if err != nil {
				return nil, fmt.Errorf("load graph nodes: %w", err)
			}
		}

		expandIDs := make([]string, 0, len(levelIDs))
		for _, nodeID := range levelIDs {
			node, ok := nodesByID[nodeID]
			if !ok || node == nil {
				continue
			}

			if opts.TimeWindowMin != nil && node.CreatedAt.Before(*opts.TimeWindowMin) {
				continue
			}
			if opts.TimeWindowMax != nil && node.CreatedAt.After(*opts.TimeWindowMax) {
				continue
			}

			allNodes = append(allNodes, node)
			expandIDs = append(expandIDs, nodeID)
		}

		if len(expandIDs) == 0 {
			break
		}

		// Sync the shared adjacency cache once for the entire frontier and
		// fetch all cache misses in a single GetEdgesBatch call.
		edgesByNode, err := b.loadFrontierEdges(ctx, expandIDs)
		if err != nil {
			return nil, err
		}

		var nextFrontier []string
		for _, nodeID := range expandIDs {
			for _, edge := range edgesByNode[nodeID] {
				if edgeTypeFilter != nil {
					if _, ok := edgeTypeFilter[edge.Type]; !ok {
						continue
					}
				}

				candidateEdges = append(candidateEdges, edge)

				if !visited[edge.ToNodeID] {
					nextFrontier = append(nextFrontier, edge.ToNodeID)
				}
			}
		}

		frontier = nextFrontier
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

func (b *Builder) loadRootNode(ctx context.Context, nodeID string) (*models.Node, error) {
	nodes, err := b.versionedStore.GetNodes(ctx, []string{nodeID})
	if err != nil {
		return nil, err
	}
	node, ok := nodes[nodeID]
	if !ok || node == nil {
		return nil, fmt.Errorf("%w: graph node %q", storage.ErrNotFound, nodeID)
	}
	return node, nil
}

func (b *Builder) GetServiceGraph(ctx context.Context, service string, depth int) (*models.GraphView, error) {
	rootNode, err := b.loadRootNode(ctx, service)
	if err != nil {
		return nil, fmt.Errorf("service graph root: %w", err)
	}
	opts := models.TraversalOptions{
		MaxDepth: depth,
	}
	if opts.MaxDepth == 0 {
		opts.MaxDepth = b.defaultMaxDepth
	}
	return b.traverseGraphWithRoot(ctx, service, opts, rootNode)
}

func (b *Builder) GetIncidentGraph(ctx context.Context, incidentID string, depth int) (*models.GraphView, error) {
	rootNode, err := b.loadRootNode(ctx, incidentID)
	if err != nil {
		return nil, fmt.Errorf("incident node not found: %w", err)
	}

	opts := models.TraversalOptions{
		MaxDepth: depth,
	}
	if opts.MaxDepth == 0 {
		opts.MaxDepth = b.defaultMaxDepth
	}
	return b.traverseGraphWithRoot(ctx, incidentID, opts, rootNode)
}

func init() {
	_ = models.NodeTypeService
}
