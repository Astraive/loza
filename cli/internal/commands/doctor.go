package commands

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/astraive/loza/cli/internal/client"
	"github.com/astraive/loza/cli/internal/config"
	"github.com/astraive/loza/cli/internal/version"
	speccontract "github.com/astraive/loza/spec/generated/go/contract"
)

type doctorCheck struct {
	name       string
	skipReason string
	fn         func() error
}

func buildDoctorEnvelope() ([]byte, error) {
	event := map[string]any{
		"schema_version": speccontract.LOZASpecVersion,
		"event_version":  speccontract.LOZAEventVersion,
		"event_id":       fmt.Sprintf("evt_doctor_%d", time.Now().UnixNano()),
		"timestamp":      time.Now().UTC().Format(time.RFC3339Nano),
		"service":        "loza-doctor",
		"event":          "doctor.check",
		"kind":           "cli",
		"level":          "info",
		"event_state":    "finished",
	}
	rawEvent, err := json.Marshal(event)
	if err != nil {
		return nil, err
	}
	return speccontract.MarshalIngestEnvelope("loza-cli", version.Version, "loza-doctor", []json.RawMessage{rawEvent})
}

func isCortexConfigured(cfg config.Config) bool {
	if cfg.Cortex != nil && strings.TrimSpace(cfg.Cortex.URL) != "" {
		return true
	}
	if strings.TrimSpace(cfg.CortexRepoPath) != "" {
		return true
	}
	if strings.TrimSpace(os.Getenv("LOZA_CORTEX_URL")) != "" {
		return true
	}
	return false
}

func DoctorCommand(ctx context.Context, cfg config.Config, args []string) error {
	fs := flag.NewFlagSet("doctor", flag.ContinueOnError)
	checkMetrics := fs.Bool("metrics", true, "check metrics endpoint")
	checkCortex := fs.Bool("cortex", false, "run Cortex checks even when Cortex is not configured")
	probeIngest := fs.Bool("probe-ingest", false, "send a synthetic event to POST /events to probe live ingest")
	monorepo := fs.Bool("monorepo", false, "run monorepo repository path checks even in standalone mode")
	if err := fs.Parse(args); err != nil {
		return err
	}

	fmt.Println("Running LOZA health checks...")
	fmt.Println()

	var checks []doctorCheck

	collectorRepoPath := strings.TrimSpace(cfg.CollectorRepoPath)
	if collectorRepoPath != "" || *monorepo {
		path := collectorRepoPath
		if path == "" {
			path = "./collector"
		}
		checks = append(checks, doctorCheck{
			name: "collector repo",
			fn: func() error {
				_, err := os.Stat(path)
				return err
			},
		})
	} else {
		checks = append(checks, doctorCheck{
			name:       "collector repo",
			skipReason: "standalone mode",
		})
	}

	specRepoPath := strings.TrimSpace(cfg.SpecRepoPath)
	if specRepoPath != "" || *monorepo {
		path := specRepoPath
		if path == "" {
			path = "./spec"
		}
		checks = append(checks, doctorCheck{
			name: "spec repo",
			fn: func() error {
				_, err := os.Stat(path)
				return err
			},
		})
	} else {
		checks = append(checks, doctorCheck{
			name:       "spec repo",
			skipReason: "standalone mode",
		})
	}

	checks = append(checks,
		doctorCheck{
			name: "collector health",
			fn: func() error {
				return client.CheckHealthContext(ctx, cfg.CollectorURL)
			},
		},
		doctorCheck{
			name: "collector ready",
			fn: func() error {
				return client.CheckReadyContext(ctx, cfg.CollectorURL)
			},
		},
		doctorCheck{
			name: "collector status",
			fn: func() error {
				_, err := client.FetchStatusContext(ctx, cfg.CollectorURL)
				return err
			},
		},
		doctorCheck{
			name: "collector validate",
			fn: func() error {
				raw, err := buildDoctorEnvelope()
				if err != nil {
					return err
				}
				_, err = client.ValidateCollectorPayload(ctx, cfg.CollectorURL, raw)
				return err
			},
		},
		doctorCheck{
			name: "collector query",
			fn: func() error {
				_, err := client.QueryScopedContext(collectorScopeContext(ctx, cfg), cfg.CollectorURL, client.ScopedQueryRequest{Limit: 1})
				return err
			},
		},
	)

	if *probeIngest {
		checks = append(checks, doctorCheck{
			name: "collector ingest probe",
			fn: func() error {
				raw, err := buildDoctorEnvelope()
				if err != nil {
					return err
				}
				return client.PostIngestContext(ctx, cfg.CollectorURL, "application/json", raw)
			},
		})
	}

	runCortex := *checkCortex || isCortexConfigured(cfg)
	if runCortex {
		if strings.TrimSpace(cfg.CortexRepoPath) != "" {
			checks = append(checks, doctorCheck{
				name: "cortex repo",
				fn: func() error {
					_, err := os.Stat(cfg.CortexRepoPath)
					return err
				},
			})
		}
		checks = append(checks,
			doctorCheck{
				name: "cortex health",
				fn: func() error {
					return client.CheckCortexHealthContext(ctx, getCortexURL(cfg))
				},
			},
			doctorCheck{
				name: "cortex ready",
				fn: func() error {
					return client.CheckCortexReadyContext(ctx, getCortexURL(cfg))
				},
			},
		)
	} else {
		checks = append(checks,
			doctorCheck{name: "cortex repo", skipReason: "not configured"},
			doctorCheck{name: "cortex health", skipReason: "not configured"},
			doctorCheck{name: "cortex ready", skipReason: "not configured"},
		)
	}

	if *checkMetrics {
		checks = append(checks, doctorCheck{
			name: "metrics",
			fn: func() error {
				_, err := client.FetchMetricsContext(ctx, cfg.CollectorURL)
				return err
			},
		})
		if runCortex {
			checks = append(checks, doctorCheck{
				name: "cortex metrics",
				fn: func() error {
					_, err := client.FetchCortexMetricsContext(ctx, getCortexURL(cfg))
					return err
				},
			})
		} else {
			checks = append(checks, doctorCheck{
				name:       "cortex metrics",
				skipReason: "not configured",
			})
		}
	}

	allPassed := true
	for _, check := range checks {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("doctor canceled: %w", err)
		}
		if check.skipReason != "" {
			fmt.Printf("  SKIP  %s (%s)\n", check.name, check.skipReason)
			continue
		}
		if err := check.fn(); err != nil {
			fmt.Printf("  FAIL  %s: %v\n", check.name, err)
			allPassed = false
			continue
		}
		fmt.Printf("  OK    %s\n", check.name)
	}

	fmt.Println()
	if allPassed {
		fmt.Println("All checks passed.")
		return nil
	}
	return fmt.Errorf("some checks failed")
}
