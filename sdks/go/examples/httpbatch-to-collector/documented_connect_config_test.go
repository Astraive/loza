package main

import (
	loza "github.com/astraive/loza/sdks/go"
	"github.com/astraive/loza/sdks/go/src/sinks/httpbatch"
)

// documentedConnectConfig compiles the example in collector/docs/connect-go-sdk.md.
// It is intentionally not called: httpbatch.New starts a ticker and goroutine.
func documentedConnectConfig() (loza.Config, error) {
	cfg := loza.Production().WithService("checkout")
	sink, err := httpbatch.New(httpbatch.Config{
		URL: "http://localhost:9308/ingest",
	})
	if err != nil {
		return loza.Config{}, err
	}
	cfg.Sinks = []loza.Sink{sink}
	return cfg, nil
}
