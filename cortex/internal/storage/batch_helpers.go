package storage

import "github.com/astraive/loza/cortex/internal/models"

const (
	eventBatchChunkSize       = 500
	duckDBEventBatchChunkSize = 25
	graphBatchChunkSize       = 1000
	duckDBGraphBatchChunkSize = 250
	graphReadBatchChunkSize   = 500
	anchorLookupChunkSize     = 1000
)

// appendBatchEdge groups edge under FromNodeID and ToNodeID whenever each
// endpoint belongs to chunkSet. Because chunkSet comes from a disjoint chunk
// of deduplicated node IDs, cross-chunk edges are never duplicated and
// self-loops are recorded once, matching per-node GetEdges semantics.
func appendBatchEdge(result map[string][]*models.Edge, chunkSet map[string]struct{}, edge *models.Edge) {
	if _, ok := chunkSet[edge.FromNodeID]; ok {
		result[edge.FromNodeID] = append(result[edge.FromNodeID], edge)
	}
	if edge.ToNodeID != edge.FromNodeID {
		if _, ok := chunkSet[edge.ToNodeID]; ok {
			result[edge.ToNodeID] = append(result[edge.ToNodeID], edge)
		}
	}
}

// deduplicateNonEmptyStrings returns unique non-empty strings preserving order.
func deduplicateNonEmptyStrings(values []string) []string {
	if len(values) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(values))
	out := make([]string, 0, len(values))
	for _, v := range values {
		if v == "" {
			continue
		}
		if _, ok := seen[v]; ok {
			continue
		}
		seen[v] = struct{}{}
		out = append(out, v)
	}
	return out
}

// deduplicateNodesByID removes nil entries and duplicate node IDs, keeping the
// last occurrence for each ID so multi-row ON CONFLICT DO UPDATE statements
// never target the same row twice within one statement.
func deduplicateNodesByID(nodes []*models.Node) []*models.Node {
	if len(nodes) == 0 {
		return nil
	}
	indexByID := make(map[string]int, len(nodes))
	out := make([]*models.Node, 0, len(nodes))
	for _, node := range nodes {
		if node == nil || node.ID == "" {
			continue
		}
		if idx, ok := indexByID[node.ID]; ok {
			out[idx] = node
			continue
		}
		indexByID[node.ID] = len(out)
		out = append(out, node)
	}
	return out
}

// deduplicateNodesByIDFirst removes nil entries and duplicate node IDs,
// preserving the first occurrence for each ID so multi-row ON CONFLICT DO
// NOTHING statements match sequential EnsureNode semantics.
func deduplicateNodesByIDFirst(nodes []*models.Node) []*models.Node {
	if len(nodes) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(nodes))
	out := make([]*models.Node, 0, len(nodes))
	for _, node := range nodes {
		if node == nil || node.ID == "" {
			continue
		}
		if _, ok := seen[node.ID]; ok {
			continue
		}
		seen[node.ID] = struct{}{}
		out = append(out, node)
	}
	return out
}

// deduplicateEdgesByID removes nil entries and duplicate edge IDs, preserving
// the first occurrence for each ID.
func deduplicateEdgesByID(edges []*models.Edge) []*models.Edge {
	if len(edges) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(edges))
	out := make([]*models.Edge, 0, len(edges))
	for _, edge := range edges {
		if edge == nil || edge.ID == "" {
			continue
		}
		if _, ok := seen[edge.ID]; ok {
			continue
		}
		seen[edge.ID] = struct{}{}
		out = append(out, edge)
	}
	return out
}
