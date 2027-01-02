package graph

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/astraive/loza/cortex/internal/models"
	"github.com/astraive/loza/cortex/internal/storage"
)

const defaultInvalidationHistoryLimit = 4096

type edgeInvalidation struct {
	revision   uint64
	fromNodeID string
	toNodeID   string
}

type sharedAdjacencyCache struct {
	mu       sync.RWMutex
	cache    *AdjacencyCache
	revision uint64
}

// VersionedGraphStore tracks successful graph mutations so readers with cached
// adjacency can detect writes made through any holder of this shared store
// without holding locks across storage I/O.
type VersionedGraphStore struct {
	store             storage.GraphStore
	revision          atomic.Uint64
	mu                sync.Mutex
	invalidations     []edgeInvalidation
	minTrackedRev     uint64
	maxHistoryEntries int
	sharedCache       *sharedAdjacencyCache
}

func NewVersionedGraphStore(store storage.GraphStore) *VersionedGraphStore {
	return &VersionedGraphStore{
		store:             store,
		maxHistoryEntries: defaultInvalidationHistoryLimit,
		sharedCache: &sharedAdjacencyCache{
			cache: NewAdjacencyCache(),
		},
	}
}

func (s *VersionedGraphStore) adjacencyCache() *sharedAdjacencyCache {
	if s.sharedCache != nil {
		return s.sharedCache
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.sharedCache == nil {
		s.sharedCache = &sharedAdjacencyCache{
			cache:    NewAdjacencyCache(),
			revision: s.revision.Load(),
		}
	}
	return s.sharedCache
}

// Version returns the number of successful mutations observed through this store.
func (s *VersionedGraphStore) Version() uint64 {
	return s.revision.Load()
}

func (s *VersionedGraphStore) SaveNode(ctx context.Context, node *models.Node) error {
	if err := s.store.SaveNode(ctx, node); err != nil {
		return err
	}
	s.mu.Lock()
	nextRev := s.revision.Load() + 1
	s.revision.Store(nextRev)
	s.mu.Unlock()
	return nil
}

func (s *VersionedGraphStore) EnsureNode(ctx context.Context, node *models.Node) error {
	if err := s.store.EnsureNode(ctx, node); err != nil {
		return err
	}
	s.mu.Lock()
	nextRev := s.revision.Load() + 1
	s.revision.Store(nextRev)
	s.mu.Unlock()
	return nil
}

func (s *VersionedGraphStore) EnsureNodes(ctx context.Context, nodes []*models.Node) error {
	if len(nodes) == 0 {
		return nil
	}
	if ensureStore, ok := s.store.(storage.BatchGraphEnsureStore); ok {
		if err := ensureStore.EnsureNodes(ctx, nodes); err != nil {
			return err
		}
		s.mu.Lock()
		nextRev := s.revision.Load() + 1
		s.revision.Store(nextRev)
		s.mu.Unlock()
		return nil
	}

	mutated := false
	for _, node := range nodes {
		if err := s.store.EnsureNode(ctx, node); err != nil {
			if mutated {
				s.mu.Lock()
				nextRev := s.revision.Load() + 1
				s.revision.Store(nextRev)
				s.mu.Unlock()
			}
			return err
		}
		mutated = true
	}
	if mutated {
		s.mu.Lock()
		nextRev := s.revision.Load() + 1
		s.revision.Store(nextRev)
		s.mu.Unlock()
	}
	return nil
}

func (s *VersionedGraphStore) GetNode(ctx context.Context, id string) (*models.Node, error) {
	return s.store.GetNode(ctx, id)
}

func (s *VersionedGraphStore) GetNodes(ctx context.Context, ids []string) (map[string]*models.Node, error) {
	if len(ids) == 0 {
		return make(map[string]*models.Node), nil
	}
	if batchStore, ok := s.store.(storage.BatchGraphReadStore); ok {
		return batchStore.GetNodes(ctx, ids)
	}

	seen := make(map[string]struct{}, len(ids))
	result := make(map[string]*models.Node, len(ids))
	for _, id := range ids {
		if id == "" {
			continue
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		node, err := s.store.GetNode(ctx, id)
		if err != nil {
			if errors.Is(err, storage.ErrNotFound) {
				continue
			}
			return nil, fmt.Errorf("load graph node %q: %w", id, err)
		}
		if node != nil {
			result[node.ID] = node
		}
	}
	return result, nil
}

func (s *VersionedGraphStore) ListNodes(ctx context.Context, nodeType string, limit int) ([]*models.Node, error) {
	return s.store.ListNodes(ctx, nodeType, limit)
}

func (s *VersionedGraphStore) NodesExist(ctx context.Context, ids []string) (map[string]bool, error) {
	return s.store.NodesExist(ctx, ids)
}

func (s *VersionedGraphStore) SaveEdge(ctx context.Context, edge *models.Edge) error {
	if err := s.store.SaveEdge(ctx, edge); err != nil {
		return err
	}
	s.mu.Lock()
	nextRev := s.revision.Load() + 1
	if edge != nil {
		s.recordInvalidationLocked(nextRev, edge.FromNodeID, edge.ToNodeID)
	}
	s.revision.Store(nextRev)
	s.mu.Unlock()
	return nil
}

// SaveBatch persists nodes and edges without holding locks across storage I/O,
// then records edge invalidations and increments the graph revision once.
func (s *VersionedGraphStore) SaveBatch(ctx context.Context, nodes []*models.Node, edges []*models.Edge) error {
	if len(nodes) == 0 && len(edges) == 0 {
		return nil
	}
	if batchStore, ok := s.store.(storage.BatchGraphWriteStore); ok {
		if err := batchStore.SaveBatch(ctx, nodes, edges); err != nil {
			return err
		}
		s.commitBatchInvalidations(edges)
		return nil
	}

	mutated := false
	savedEdges := make([]*models.Edge, 0, len(edges))
	for _, node := range nodes {
		if err := s.store.SaveNode(ctx, node); err != nil {
			if mutated {
				s.commitBatchInvalidations(savedEdges)
			}
			return err
		}
		mutated = true
	}
	for _, edge := range edges {
		if err := s.store.SaveEdge(ctx, edge); err != nil {
			if mutated {
				s.commitBatchInvalidations(savedEdges)
			}
			return err
		}
		mutated = true
		if edge != nil {
			savedEdges = append(savedEdges, edge)
		}
	}
	if mutated {
		s.commitBatchInvalidations(savedEdges)
	}
	return nil
}

func (s *VersionedGraphStore) commitBatchInvalidations(edges []*models.Edge) {
	s.mu.Lock()
	defer s.mu.Unlock()

	nextRev := s.revision.Load() + 1
	limit := s.maxHistoryEntries
	if limit <= 0 {
		limit = defaultInvalidationHistoryLimit
	}
	nonNilCount := 0
	for _, edge := range edges {
		if edge != nil {
			nonNilCount++
		}
	}
	if nonNilCount >= limit {
		s.minTrackedRev = nextRev
		clear(s.invalidations)
		s.invalidations = s.invalidations[:0]
	} else {
		for _, edge := range edges {
			if edge != nil {
				s.recordInvalidationLocked(nextRev, edge.FromNodeID, edge.ToNodeID)
			}
		}
	}
	s.revision.Store(nextRev)
}

func (s *VersionedGraphStore) recordInvalidationLocked(revision uint64, fromNodeID, toNodeID string) {
	limit := s.maxHistoryEntries
	if limit <= 0 {
		limit = defaultInvalidationHistoryLimit
	}
	if len(s.invalidations) >= limit {
		drop := len(s.invalidations) / 2
		if drop == 0 {
			drop = 1
		}
		s.minTrackedRev = s.invalidations[drop-1].revision
		remaining := copy(s.invalidations, s.invalidations[drop:])
		clear(s.invalidations[remaining:])
		s.invalidations = s.invalidations[:remaining]
	}
	s.invalidations = append(s.invalidations, edgeInvalidation{
		revision:   revision,
		fromNodeID: fromNodeID,
		toNodeID:   toNodeID,
	})
}

// invalidationsSince returns the current store revision and the node IDs whose
// adjacency was invalidated after sinceRev. If sinceRev predates the retained
// invalidation history, fullReset is true and callers must clear their cache.
func (s *VersionedGraphStore) invalidationsSince(sinceRev uint64) (currentRev uint64, nodeIDs []string, fullReset bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	currentRev = s.revision.Load()
	if sinceRev == currentRev {
		return currentRev, nil, false
	}
	if sinceRev < s.minTrackedRev || sinceRev > currentRev {
		return currentRev, nil, true
	}

	idx := sort.Search(len(s.invalidations), func(i int) bool {
		return s.invalidations[i].revision > sinceRev
	})
	if idx >= len(s.invalidations) {
		return currentRev, nil, false
	}

	nodeIDs = make([]string, 0, (len(s.invalidations)-idx)*2)
	for _, inv := range s.invalidations[idx:] {
		nodeIDs = append(nodeIDs, inv.fromNodeID)
		if inv.toNodeID != inv.fromNodeID {
			nodeIDs = append(nodeIDs, inv.toNodeID)
		}
	}
	return currentRev, nodeIDs, false
}

func (s *VersionedGraphStore) GetEdges(ctx context.Context, nodeID string, edgeType string) ([]*models.Edge, error) {
	return s.store.GetEdges(ctx, nodeID, edgeType)
}

func (s *VersionedGraphStore) GetEdgesBatch(ctx context.Context, nodeIDs []string, edgeType string) (map[string][]*models.Edge, error) {
	if len(nodeIDs) == 0 {
		return make(map[string][]*models.Edge), nil
	}
	if batchStore, ok := s.store.(storage.BatchGraphReadStore); ok {
		return batchStore.GetEdgesBatch(ctx, nodeIDs, edgeType)
	}

	seen := make(map[string]struct{}, len(nodeIDs))
	result := make(map[string][]*models.Edge, len(nodeIDs))
	for _, nodeID := range nodeIDs {
		if nodeID == "" {
			continue
		}
		if _, dup := seen[nodeID]; dup {
			continue
		}
		seen[nodeID] = struct{}{}
		edges, err := s.store.GetEdges(ctx, nodeID, edgeType)
		if err != nil {
			return nil, fmt.Errorf("load graph edges for %q: %w", nodeID, err)
		}
		result[nodeID] = edges
	}
	return result, nil
}

func (s *VersionedGraphStore) Traverse(ctx context.Context, startNodeID string, opts models.TraversalOptions) (*models.GraphView, error) {
	return s.store.Traverse(ctx, startNodeID, opts)
}
