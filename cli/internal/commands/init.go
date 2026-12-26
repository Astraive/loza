package commands

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/astraive/loza/cli/internal/config"
)

func isMonorepoDir(baseDir string) bool {
	collectorMain := filepath.Join(baseDir, "collector", "cmd", "loza-collector", "main.go")
	collectorInfo, err := os.Stat(collectorMain)
	if err != nil || collectorInfo.IsDir() {
		return false
	}
	specDir := filepath.Join(baseDir, "spec")
	specInfo, err := os.Stat(specDir)
	if err != nil || !specInfo.IsDir() {
		return false
	}
	return true
}

func normalizeInitSDK(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "":
		return "", nil
	case "go":
		return "go", nil
	case "py", "python":
		return "python", nil
	case "rust", "rs":
		return "rust", nil
	case "js", "ts", "javascript", "typescript":
		return "js", nil
	default:
		return "", fmt.Errorf("unsupported --sdk %q (expected one of: go, python, py, rust, js)", raw)
	}
}

func sdkSnippet(sdk string, collectorURL string) string {
	endpoint := strings.TrimSpace(collectorURL)
	if endpoint == "" {
		endpoint = "http://127.0.0.1:9308"
	}
	switch sdk {
	case "go":
		return fmt.Sprintf(`Go SDK quickstart:
  go get github.com/astraive/loza/sdks/go

  package main

  import (
      "context"
      "fmt"

      "github.com/astraive/loza/sdks/go"
  )

  func main() {
      loza.Configure(loza.Dev("my-service").WithCollectorEndpoint(%q))
      defer loza.Shutdown(context.Background())

      ctx := loza.StartEvent(context.Background(), loza.Params{Event: "order.created"})
      loza.Enrich(ctx, loza.String("order_id", "ORD-12345"))
      loza.Finish(ctx, "success")
      if err := loza.Emit(ctx); err != nil {
          fmt.Printf("emit error: %%v\n", err)
      }
  }
`, endpoint)
	case "python":
		return fmt.Sprintf(`Python SDK quickstart:
  pip install loza

  import loza

  loza.configure(loza.dev("my-service").with_collector_endpoint(%q))

  ctx = loza.start_event(event="order.created")
  loza.enrich(ctx, loza.String("order_id", "ORD-12345"))
  loza.finish(ctx, "success")
  loza.emit(ctx)
  loza.shutdown()
`, endpoint)
	case "rust":
		return fmt.Sprintf(`Rust SDK quickstart:
  cargo add loza

  fn main() -> Result<(), Box<dyn std::error::Error>> {
      loza::configure(
          loza::Config::dev("my-service").with_collector_endpoint(%q),
      )?;

      let mut ctx = loza::start_event(None, loza::Params::new("order.created"));
      loza::enrich(&mut ctx, [loza::String("order_id", "ORD-12345")]);
      loza::finish(&mut ctx);
      loza::emit(&mut ctx)?;
      loza::shutdown();
      Ok(())
  }
`, endpoint)
	case "js":
		return fmt.Sprintf(`JavaScript/TypeScript SDK quickstart:
  npm install @astraive/loza

  import { loza } from "@astraive/loza";

  loza.configure(loza.dev("my-service").withCollectorEndpoint(%q));

  const ctx = loza.startEvent({ event: "order.created" });
  loza.enrich(ctx, loza.string("order_id", "ORD-12345"));
  loza.finish(ctx, "success");
  await loza.emit(ctx);
  await loza.shutdown();
`, endpoint)
	default:
		return ""
	}
}

func checkInitTargetWritable(path string, force bool) error {
	cleanPath := filepath.Clean(path)
	if _, err := os.Stat(path); err == nil {
		if !force {
			return fmt.Errorf("target %s already exists; use --force to overwrite", cleanPath)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("check target %s: %w", cleanPath, err)
	}
	return nil
}

func InitCommand(cfg config.Config, args []string) error {
	fs := flag.NewFlagSet("init", flag.ContinueOnError)
	valMode := fs.String("validation-mode", "", "validation mode: off, warn, enforce, quarantine")
	force := fs.Bool("force", false, "overwrite the target file if it already exists")
	collectorConfig := fs.String("collector-config", "", "path to write a minimal local collector config (default: loza.local.yaml in standalone mode; \"none\" to skip)")
	sdkFlag := fs.String("sdk", "", "print a copy-pasteable SDK snippet (go, python, py, rust, js)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	set := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { set[f.Name] = true })

	if *valMode != "" {
		cfg.ValidationMode = strings.ToLower(strings.TrimSpace(*valMode))
	}
	sdk, err := normalizeInitSDK(*sdkFlag)
	if err != nil {
		return err
	}
	target := ".loza-cli.yaml"
	if fs.NArg() > 0 && fs.Arg(0) != "" {
		target = fs.Arg(0)
	}
	if err := config.ValidateValidationMode(cfg.ValidationMode); err != nil {
		return err
	}
	cleanTarget := filepath.Clean(target)
	if err := checkInitTargetWritable(target, *force); err != nil {
		return err
	}

	baseDir := filepath.Dir(cleanTarget)
	monorepo := isMonorepoDir(baseDir)
	if monorepo {
		if strings.TrimSpace(cfg.CollectorRepoPath) == "" || filepath.Clean(cfg.CollectorRepoPath) == "collector" {
			cfg.CollectorRepoPath = "./collector"
		}
		if strings.TrimSpace(cfg.SpecRepoPath) == "" || filepath.Clean(cfg.SpecRepoPath) == "spec" {
			cfg.SpecRepoPath = "./spec"
		}
	} else {
		cfg.CollectorRepoPath = ""
		cfg.SpecRepoPath = ""
	}

	collectorCfgPath := ""
	if set["collector-config"] {
		trimmed := strings.TrimSpace(*collectorConfig)
		if trimmed != "" && !strings.EqualFold(trimmed, "none") {
			collectorCfgPath = trimmed
		}
	} else if !monorepo {
		collectorCfgPath = filepath.Join(baseDir, "loza.local.yaml")
	}

	if collectorCfgPath != "" {
		if err := checkInitTargetWritable(collectorCfgPath, *force); err != nil {
			return err
		}
	}

	if err := config.Generate(target, cfg); err != nil {
		return err
	}
	fmt.Printf("initialized %s\n", cleanTarget)

	if collectorCfgPath != "" {
		if err := config.GenerateLocalCollectorConfig(collectorCfgPath); err != nil {
			return err
		}
		fmt.Printf("initialized %s\n", filepath.Clean(collectorCfgPath))
	}

	if snippet := sdkSnippet(sdk, cfg.CollectorURL); snippet != "" {
		fmt.Println()
		fmt.Print(snippet)
	}

	if !monorepo {
		fmt.Println()
		fmt.Println("Next steps:")
		fmt.Println("  1. Start the local collector:")
		fmt.Println("       loza dev")
		if collectorCfgPath != "" {
			fmt.Printf("     Or run loza-collector directly:\n       loza-collector --config %s\n", filepath.Clean(collectorCfgPath))
		}
		fmt.Println("  2. Verify ingestion and queries:")
		fmt.Println("       loza doctor --probe-ingest")
	}
	return nil
}
