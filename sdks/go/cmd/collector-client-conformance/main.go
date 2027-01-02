package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os"

	"github.com/astraive/loza/sdks/go/src/core"
)

func must(label string, err error) {
	if err != nil {
		fmt.Fprintf(os.Stderr, "go conformance failed at %s: %v\n", label, err)
		os.Exit(1)
	}
}

func triggerFailNext(base string) {
	req, err := http.NewRequest(http.MethodPost, base+"/__conformance/fail-next?status=500", nil)
	must("fail-next request", err)
	resp, err := http.DefaultClient.Do(req)
	must("fail-next do", err)
	_ = resp.Body.Close()
}

func main() {
	urlFlag := flag.String("url", "", "conformance router base url")
	collectorFlag := flag.String("collector", "", "optional collector name")
	flag.Parse()

	if *urlFlag == "" {
		fmt.Fprintln(os.Stderr, "missing --url")
		os.Exit(2)
	}

	ctx := context.Background()
	client := core.NewCollectorClient(core.CollectorClientConfig{
		Endpoint:      *urlFlag,
		CollectorName: *collectorFlag,
		Service:       "conformance",
	})

	// Public routes
	must("Health", client.Health(ctx))
	must("Ready", client.Ready(ctx))
	_, err := client.Version(ctx)
	must("Version", err)

	// Data routes
	_, err = client.Status(ctx)
	must("Status", err)
	rawEvent := json.RawMessage(`{"schema_version":"v1","event_version":"v1","event_id":"evt_1","timestamp":"2026-05-24T00:00:00Z","service":"conformance","event":"conformance.event","kind":"event","level":"info","outcome":"success","event_state":"finished"}`)
	_, err = client.Ingest(ctx, []json.RawMessage{rawEvent})
	must("Ingest", err)
	_, err = client.Validate(ctx, json.RawMessage(`{"event":"conformance.event"}`))
	must("Validate", err)
	_, err = client.Query(ctx, json.RawMessage(`{"query":"select 1"}`))
	must("Query", err)
	_, err = client.QueryLQL(ctx, "service = 'conformance'", core.LQLQueryOptions{Limit: 10})
	must("QueryLQL", err)
	_, err = client.Tail(ctx, json.RawMessage(`{"limit":5}`))
	must("Tail", err)
	_, err = client.Delete(ctx, json.RawMessage(`{"event_id":"evt_1"}`))
	must("Delete(event_id)", err)
	_, err = client.DeleteByTenant(ctx, "ten_1")
	must("DeleteByTenant", err)
	_, err = client.DeleteByUser(ctx, "usr_1")
	must("DeleteByUser", err)
	_, err = client.KeysCreate(ctx, json.RawMessage(`{"name":"conformance-key"}`))
	must("KeysCreate", err)
	_, err = client.KeysRevoke(ctx, "key_1")
	must("KeysRevoke", err)
	_, err = client.KeysRotate(ctx, "key_1")
	must("KeysRotate", err)
	_, err = client.SinksList(ctx)
	must("SinksList", err)
	_, err = client.PolicyValidate(ctx, json.RawMessage(`{"sample_rate":1.0}`))
	must("PolicyValidate", err)
	_, err = client.SchemaCheck(ctx, json.RawMessage(`{"event":"conformance.event"}`))
	must("SchemaCheck", err)

	// Global routes
	_, err = client.Replay(ctx, json.RawMessage(`{"event_ids":["evt_1"]}`))
	must("Replay", err)
	_, err = client.DLQList(ctx, json.RawMessage(`{"limit":5}`))
	must("DLQList", err)
	_, err = client.DLQRead(ctx, "dlq_1")
	must("DLQRead", err)
	_, err = client.DLQReplay(ctx, "dlq_1")
	must("DLQReplay", err)
	_, err = client.DLQReplayAll(ctx)
	must("DLQReplayAll", err)
	_, err = client.SinksTest(ctx, "stdout")
	must("SinksTest", err)
	_, err = client.SchemaPublish(ctx, json.RawMessage(`{"schema":"v1"}`))
	must("SchemaPublish", err)
	_, err = client.RetentionApply(ctx, json.RawMessage(`{"days":7}`))
	must("RetentionApply", err)

	// Verify 5xx error is surfaced (not swallowed)
	triggerFailNext(*urlFlag)
	if _, err := client.Query(ctx, json.RawMessage(`{"query":"select 1"}`)); err == nil {
		must("5xx error check", fmt.Errorf("expected error on HTTP 500, got nil"))
	}
}
