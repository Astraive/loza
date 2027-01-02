package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"

	"github.com/astraive/loza/sdks/go/src/cortex"
)

type scenarioResult struct {
	OK    bool   `json:"ok"`
	Value any    `json:"value,omitempty"`
	Error string `json:"error,omitempty"`
}

func runScenario(fn func() (any, error)) scenarioResult {
	val, err := fn()
	if err != nil {
		return scenarioResult{OK: false, Error: err.Error()}
	}
	return scenarioResult{OK: true, Value: val}
}

func main() {
	url := flag.String("url", "", "healthy mock cortex url")
	unhealthyURL := flag.String("unhealthy-url", "", "unhealthy mock cortex url")
	malformedURL := flag.String("malformed-url", "", "malformed mock cortex url")
	apiKey := flag.String("api-key", "", "api key")
	flag.Parse()

	ctx := context.Background()
	client := cortex.NewClient(*url).WithAPIKey(*apiKey)
	unauthClient := cortex.NewClient(*url)
	bearerClient := cortex.NewClient(*url).WithAuthHeader("Authorization").WithAPIKey(*apiKey)
	unhealthyClient := cortex.NewClient(*unhealthyURL).WithAPIKey(*apiKey)
	malformedClient := cortex.NewClient(*malformedURL).WithAPIKey(*apiKey)

	results := map[string]scenarioResult{
		"health_ok":              {OK: true, Value: client.Health(ctx)},
		"ready_ok":               {OK: true, Value: client.Ready(ctx)},
		"health_unhealthy_503":   {OK: true, Value: unhealthyClient.Health(ctx)},
		"ready_unhealthy_503":    {OK: true, Value: unhealthyClient.Ready(ctx)},
		"health_malformed_json":  {OK: true, Value: malformedClient.Health(ctx)},
		"ready_malformed_legacy": {OK: true, Value: malformedClient.Ready(ctx)},
		"metrics_authenticated": runScenario(func() (any, error) {
			return client.Metrics(ctx)
		}),
		"metrics_unauthenticated": runScenario(func() (any, error) {
			return unauthClient.Metrics(ctx)
		}),
		"bearer_auth_health": {OK: true, Value: bearerClient.Health(ctx)},
		"reconstruct": runScenario(func() (any, error) {
			res, err := client.Reconstruct(ctx, "inc-100", "fast")
			if err != nil {
				return nil, err
			}
			return map[string]any{"incident_id": res.IncidentID, "confidence": res.Confidence}, nil
		}),
		"reconstruct_incident_mode": runScenario(func() (any, error) {
			res, err := client.ReconstructIncident(ctx, "inc-100", "deep")
			if err != nil {
				return nil, err
			}
			return map[string]any{"incident_id": res.IncidentID, "confidence": res.Confidence}, nil
		}),
		"similar_incidents_limit": runScenario(func() (any, error) {
			items, err := client.SimilarIncidents(ctx, "inc-100", 2)
			if err != nil {
				return nil, err
			}
			return map[string]any{"count": len(items)}, nil
		}),
		"service_graph_canonical": runScenario(func() (any, error) {
			g, err := client.ServiceGraph(ctx, "checkout", 2)
			if err != nil {
				return nil, err
			}
			return map[string]any{"nodes": len(g.Nodes), "edges": len(g.Edges)}, nil
		}),
		"incident_graph_canonical": runScenario(func() (any, error) {
			g, err := client.IncidentGraph(ctx, "inc-100", 3)
			if err != nil {
				return nil, err
			}
			return map[string]any{"nodes": len(g.Nodes), "edges": len(g.Edges)}, nil
		}),
		"record_remediation_204": runScenario(func() (any, error) {
			err := client.RecordRemediation(ctx, &cortex.Remediation{
				IncidentID: "inc-100",
				Action:     "rollback",
			})
			return err == nil, err
		}),
		"record_feedback_200_empty": runScenario(func() (any, error) {
			err := client.RecordFeedback(ctx, &cortex.RemediationFeedback{
				RemediationID: "rem-1",
				IncidentID:    "inc-100",
				Outcome:       "success",
			})
			return err == nil, err
		}),
		"ingest_batch_202": runScenario(func() (any, error) {
			err := client.IngestBatch(ctx, []map[string]any{
				{"event_id": "e1", "event": "test", "kind": "event", "service": "checkout"},
			})
			return err == nil, err
		}),
		"reject_insecure_http_with_key": {
			OK:    true,
			Value: cortex.NewClient("http://cortex.example:9308").WithAPIKey(*apiKey).Validate() != nil,
		},
		"reject_non_http_scheme": {
			OK:    true,
			Value: cortex.NewClient("ftp://cortex.example").Validate() != nil,
		},
		"reject_embedded_credentials": {
			OK:    true,
			Value: cortex.NewClient("https://user:pass@cortex.example").Validate() != nil,
		},
	}

	enc := json.NewEncoder(os.Stdout)
	if err := enc.Encode(results); err != nil {
		fmt.Fprintf(os.Stderr, "encode error: %v\n", err)
		os.Exit(1)
	}
}
