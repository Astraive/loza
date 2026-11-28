# Connect Go SDK

Use the SDK HTTP batch sink to emit spec-compatible events to the collector:

```go
package main

import (
	loza "github.com/astraive/loza/sdks/go"
	"github.com/astraive/loza/sdks/go/src/sinks/httpbatch"
)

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
```
