package cli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"

	"github.com/astraive/loza/cli/internal/client"
	"github.com/astraive/loza/cli/internal/commands"
	"github.com/astraive/loza/cli/internal/config"
	"github.com/astraive/loza/cli/internal/output"
	"github.com/astraive/loza/cli/internal/version"
)

// validOutputFormats is the set of formats accepted by the global --output
// flag. csv is included because QueryCommand reads the format from the
// context and supports it; yaml is included because isGlobalOutputFormat
// recognises it as a global display format.
var validOutputFormats = map[string]struct{}{
	"text":  {},
	"json":  {},
	"table": {},
	"csv":   {},
	"yaml":  {},
}

func validateOutputFormat(format string) error {
	if _, ok := validOutputFormats[format]; !ok {
		return fmt.Errorf("invalid output format %q (expected one of: csv, json, table, text, yaml)", format)
	}
	return nil
}

// commandUsesOutputPath reports whether the command being invoked reuses
// --output for a file path (for example `emit sample --output envelope.json`
// or `export --output events.json`). For those commands a value that is not a
// recognised global display format is left in place for the subcommand's own
// flag set instead of being validated as a global format.
func commandUsesOutputPath(filtered []string) bool {
	for _, tok := range filtered {
		if strings.HasPrefix(tok, "-") {
			continue
		}
		switch tok {
		case "emit", "export", "schema":
			return true
		default:
			return false
		}
	}
	return false
}

type globalFlagValues struct {
	verbose   bool
	outputFmt string
	dsn       string
	collector string
	env       string
}

// parseFlags is the shared global-flag parser. Global --output values are
// validated in both the space and equals forms wherever they occur. A
// subcommand's own --output <path> flag is preserved once a command has been
// seen when its value is not a recognised global format.
//
// Global connection flags (--dsn, --collector, --env) are accepted anywhere in
// args, while plain --api-key and --password flags are rejected to avoid
// leaking secrets in shell history.
//
// A leading --output followed by the command name is treated as an invalid
// value rather than consuming the command and dispatching without it.
func parseFlagsWithConnection(args []string) (globalFlagValues, []string, error) {
	vals := globalFlagValues{outputFmt: "text"}
	var filtered []string
	commandSeen := false
	for i := 0; i < len(args); i++ {
		arg := args[i]
		switch {
		case arg == "--api-key" || strings.HasPrefix(arg, "--api-key="):
			return globalFlagValues{}, nil, fmt.Errorf("plain --api-key is not supported; use LOZA_API_KEY instead")
		case arg == "--password" || strings.HasPrefix(arg, "--password="):
			return globalFlagValues{}, nil, fmt.Errorf("plain --password is not supported; use a DSN or environment variable instead")
		case arg == "--verbose":
			vals.verbose = true
		case arg == "--dsn":
			if i+1 >= len(args) || strings.HasPrefix(args[i+1], "-") {
				return globalFlagValues{}, nil, fmt.Errorf("--dsn requires a value")
			}
			i++
			vals.dsn = args[i]
		case strings.HasPrefix(arg, "--dsn="):
			vals.dsn = strings.TrimPrefix(arg, "--dsn=")
		case arg == "--collector":
			if i+1 >= len(args) || strings.HasPrefix(args[i+1], "-") {
				return globalFlagValues{}, nil, fmt.Errorf("--collector requires a value")
			}
			i++
			vals.collector = args[i]
		case strings.HasPrefix(arg, "--collector="):
			vals.collector = strings.TrimPrefix(arg, "--collector=")
		case arg == "--env":
			if i+1 >= len(args) || strings.HasPrefix(args[i+1], "-") {
				return globalFlagValues{}, nil, fmt.Errorf("--env requires a value")
			}
			i++
			vals.env = args[i]
		case strings.HasPrefix(arg, "--env="):
			vals.env = strings.TrimPrefix(arg, "--env=")
		case arg == "--output":
			if i+1 >= len(args) {
				if commandSeen && commandUsesOutputPath(filtered) {
					filtered = append(filtered, arg)
					continue
				}
				return globalFlagValues{}, nil, fmt.Errorf("--output requires a value (expected one of: csv, json, table, text, yaml)")
			}
			value := args[i+1]
			if strings.HasPrefix(value, "-") {
				return globalFlagValues{}, nil, fmt.Errorf("--output requires a value, got flag %q", value)
			}
			switch {
			case isGlobalOutputFormat(value):
				i++
				vals.outputFmt = value
			case commandSeen && commandUsesOutputPath(filtered):
				filtered = append(filtered, arg, value)
				i++
			default:
				return globalFlagValues{}, nil, validateOutputFormat(value)
			}
		case strings.HasPrefix(arg, "--output="):
			value := strings.TrimPrefix(arg, "--output=")
			switch {
			case isGlobalOutputFormat(value):
				vals.outputFmt = value
			case commandSeen && commandUsesOutputPath(filtered):
				filtered = append(filtered, arg)
			default:
				return globalFlagValues{}, nil, validateOutputFormat(value)
			}
		default:
			filtered = append(filtered, arg)
			commandSeen = true
		}
	}
	return vals, filtered, nil
}

func parseFlags(args []string) (verbose bool, outputFmt string, filtered []string, err error) {
	vals, filtered, err := parseFlagsWithConnection(args)
	if err != nil {
		return false, "", nil, err
	}
	return vals.verbose, vals.outputFmt, filtered, nil
}

// parseGlobalFlags consumes the global flags from args and returns the
// remaining arguments, the verbose setting, and the validated output format.
func parseGlobalFlags(args []string) ([]string, bool, string, error) {
	verbose, outputFmt, filtered, err := parseFlags(args)
	return filtered, verbose, outputFmt, err
}

const (
	categoryDataPlane    = "Data Plane (collector)"
	categoryControlPlane = "Control Plane (cortex)"
	categoryOperations   = "Operations"
)

var categoryOrder = []string{
	categoryDataPlane,
	categoryControlPlane,
	categoryOperations,
}

type CommandHandler func(ctx context.Context, cfg config.Config, args []string) error

type SubcommandSpec struct {
	Name    string
	Summary string
	Usage   string
}

type CommandSpec struct {
	Name        string
	Category    string
	Maturity    string
	Summary     string
	Usage       string
	Flags       []string
	Subcommands []SubcommandSpec
	Notes       string
	Hidden      bool
	Handler     CommandHandler
}

var commandRegistry = []CommandSpec{
	// Data Plane (collector)
	{
		Name:     "emit",
		Category: categoryDataPlane,
		Maturity: "stable",
		Summary:  "Emit events to collector",
		Usage:    "loza emit sample [flags]",
		Subcommands: []SubcommandSpec{
			{
				Name:    "sample",
				Summary: "Generate and send (or print/save) a sample event envelope",
				Usage:   "loza emit sample [--service NAME] [--event NAME] [--kind KIND] [--outcome OUTCOME] [--level LEVEL] [--attrs JSON] [--print] [--output PATH]",
			},
		},
		Handler: func(_ context.Context, cfg config.Config, args []string) error {
			return commands.EmitCommand(cfg, args)
		},
	},
	{
		Name:     "query",
		Category: categoryDataPlane,
		Maturity: "stable",
		Summary:  "Query events via LQL",
		Usage:    "loza query -q <query> [flags]",
		Flags: []string{
			"-q QUERY                  LQL query source",
			"--dsn DSN                 Collector loza:// DSN (overrides LOZA_DSN and config)",
			"--endpoint URL            Collector HTTP(S) endpoint URL",
			"--collector SLUG          Target collector slug (default: default)",
			"--env ENV                 Target environment for X-Loza-Env (default: default)",
			"--service NAME            Optional service name for X-Loza-Service",
			"--database-connection ID  Optional Collector database connection name",
			"--format FORMAT           Output format: table, json, csv",
			"--limit N                 Limit rows (0 = collector default)",
			"--param K=V               Typed LQL parameter (repeatable)",
			"--param-string K=V        String LQL parameter (repeatable)",
		},
		Handler: commands.QueryCommand,
	},
	{
		Name:     "tail",
		Category: categoryDataPlane,
		Maturity: "stable",
		Summary:  "Stream events from collector",
		Usage:    "loza tail [flags]",
		Flags: []string{
			"--kind KIND       Filter by event kind",
			"--service NAME    Filter by service name",
			"--level LEVEL     Filter by level (debug, info, warn, error)",
		},
		Handler: commands.TailCommand,
	},
	{
		Name:     "watch",
		Category: categoryDataPlane,
		Maturity: "deprecated",
		Summary:  "Deprecated alias for 'loza tail'",
		Usage:    "loza watch [flags]",
		Flags: []string{
			"--kind KIND       Filter by event kind",
			"--service NAME    Filter by service name",
			"--level LEVEL     Filter by level (debug, info, warn, error)",
		},
		Notes:   "Deprecated: use 'loza tail' instead. 'loza watch' forwards all flags to 'loza tail'.",
		Hidden:  true,
		Handler: commands.WatchCommand,
	},
	{
		Name:     "status",
		Category: categoryDataPlane,
		Maturity: "stable",
		Summary:  "Show collector status",
		Usage:    "loza status",
		Handler:  commands.StatusCommand,
	},
	{
		Name:     "sinks",
		Category: categoryDataPlane,
		Maturity: "beta",
		Summary:  "Inspect sink health",
		Usage:    "loza sinks [list|show|test] [args...]",
		Subcommands: []SubcommandSpec{
			{Name: "list", Summary: "List configured sinks and their health (default)", Usage: "loza sinks [list]"},
			{Name: "show", Summary: "Show health details for a specific sink", Usage: "loza sinks show <name>"},
			{Name: "test", Summary: "Run a health check against a sink", Usage: "loza sinks test <name>"},
		},
		Handler: commands.SinksCommand,
	},
	{
		Name:     "dlq",
		Category: categoryDataPlane,
		Maturity: "beta",
		Summary:  "Dead letter queue management",
		Usage:    "loza dlq <subcommand> [args...]",
		Subcommands: []SubcommandSpec{
			{Name: "list", Summary: "List events in the dead letter queue", Usage: "loza dlq list"},
			{Name: "show", Summary: "Show details of a DLQ item", Usage: "loza dlq show <id>"},
			{Name: "delete", Summary: "Delete a DLQ item", Usage: "loza dlq delete <id>"},
			{Name: "replay", Summary: "Replay a single DLQ item", Usage: "loza dlq replay <id>"},
			{Name: "replay-all", Summary: "Replay all DLQ items", Usage: "loza dlq replay-all"},
		},
		Handler: commands.DLQCommand,
	},
	{
		Name:     "export",
		Category: categoryDataPlane,
		Maturity: "experimental",
		Summary:  "Export events to file (ndjson)",
		Usage:    "loza export [flags]",
		Flags: []string{
			"--output, -o PATH   Output file path (default: export.ndjson)",
			"--format FORMAT     Output format: ndjson (default: ndjson)",
			"--table NAME        Table name to query (default: events)",
			"--engine NAME       Query engine (default: duckdb)",
		},
		Handler: func(_ context.Context, cfg config.Config, args []string) error {
			return commands.ExportCommand(cfg, args)
		},
	},
	{
		Name:     "replay",
		Category: categoryDataPlane,
		Maturity: "beta",
		Summary:  "Replay events from file or DLQ",
		Usage:    "loza replay [flags]",
		Flags: []string{
			"--source PATH   NDJSON source file path (defaults to configured DLQ file)",
		},
		Handler: func(_ context.Context, cfg config.Config, args []string) error {
			return commands.ReplayCommand(cfg, args)
		},
	},
	{
		Name:     "delete",
		Category: categoryDataPlane,
		Maturity: "beta",
		Summary:  "GDPR event deletion",
		Usage:    "loza delete <tenant|user|event> <id> [--reason TEXT]",
		Subcommands: []SubcommandSpec{
			{Name: "tenant", Summary: "Delete all events for a tenant ID", Usage: "loza delete tenant <tenant_id> [--reason TEXT]"},
			{Name: "user", Summary: "Delete all events for a user ID", Usage: "loza delete user <user_id> [--reason TEXT]"},
			{Name: "event", Summary: "Delete a single event by ID", Usage: "loza delete event <event_id> [--reason TEXT]"},
		},
		Flags: []string{
			"--reason TEXT   Optional audit reason for the deletion",
		},
		Handler: commands.DeleteCommand,
	},
	{
		Name:     "audit",
		Category: categoryDataPlane,
		Maturity: "beta",
		Summary:  "PII audit scanning",
		Usage:    "loza audit pii [--limit N]",
		Subcommands: []SubcommandSpec{
			{Name: "pii", Summary: "Scan stored events for PII findings", Usage: "loza audit pii [--limit N]"},
		},
		Flags: []string{
			"--limit N   Maximum events to scan (1-5000, default: 500)",
		},
		Handler: commands.AuditCommand,
	},
	{
		Name:     "schema",
		Category: categoryDataPlane,
		Maturity: "stable",
		Summary:  "Schema validation and governance",
		Usage:    "loza schema <subcommand> [args...]",
		Subcommands: []SubcommandSpec{
			{Name: "validate", Summary: "Validate spec assets or an event file", Usage: "loza schema validate [--strict] [file]"},
			{Name: "fetch", Summary: "Verify local spec assets", Usage: "loza schema fetch"},
			{Name: "list", Summary: "List registered schemas from collector", Usage: "loza schema list"},
			{Name: "diff", Summary: "Diff a schema against collector registry", Usage: "loza schema diff <file>"},
			{Name: "publish", Summary: "Publish a schema to collector registry", Usage: "loza schema publish <file>"},
			{Name: "blueprint", Summary: "Manage schema blueprints (add, list)", Usage: "loza schema blueprint <add|list> [flags]"},
		},
		Handler: func(_ context.Context, cfg config.Config, args []string) error {
			return commands.SchemaCommand(cfg, args)
		},
	},

	// Control Plane (cortex)
	{
		Name:     "cortex",
		Category: categoryControlPlane,
		Maturity: "beta",
		Summary:  "Cortex operational memory commands",
		Usage:    "loza cortex <subcommand> [args...]",
		Subcommands: []SubcommandSpec{
			{Name: "run", Summary: "Start the Cortex server", Usage: "loza cortex run [--config PATH]"},
			{Name: "ingest", Summary: "Ingest events into Cortex", Usage: "loza cortex ingest (--file PATH | --url URL)"},
			{Name: "reconstruct", Summary: "Reconstruct an incident", Usage: "loza cortex reconstruct --incident ID [--mode fast|deep]"},
			{Name: "similar", Summary: "Find similar incidents", Usage: "loza cortex similar --incident ID"},
			{Name: "remediation", Summary: "Show remediation suggestions", Usage: "loza cortex remediation --incident ID"},
			{Name: "feedback", Summary: "Submit remediation feedback", Usage: "loza cortex feedback [flags]"},
			{Name: "graph", Summary: "Query Cortex dependency graph", Usage: "loza cortex graph (--service NAME | --incident ID)"},
			{Name: "replay", Summary: "Replay events through Cortex", Usage: "loza cortex replay [flags]"},
		},
		Handler: commands.CortexCommand,
	},
	{
		Name:     "incident",
		Category: categoryControlPlane,
		Maturity: "beta",
		Summary:  "View incident details",
		Usage:    "loza incident <id> [flags]",
		Flags: []string{
			"--mode MODE       Reconstruction mode: fast or deep (default: fast)",
			"--depth N         Dependency graph depth (default: 3)",
			"--format FORMAT   Output format: json or text",
		},
		Handler: commands.IncidentCommand,
	},
	{
		Name:     "graph",
		Category: categoryControlPlane,
		Maturity: "experimental",
		Summary:  "Service/incident dependency graphs",
		Usage:    "loza graph <service|incident> <name|id> [flags]",
		Flags: []string{
			"--depth N         Graph traversal depth (default: 3)",
			"--format FORMAT   Output format: ascii or json (default: ascii)",
		},
		Handler: commands.GraphCommand,
	},
	{
		Name:     "signatures",
		Category: categoryControlPlane,
		Maturity: "experimental",
		Summary:  "Incident signature catalog",
		Usage:    "loza signatures [flags]",
		Flags: []string{
			"--limit N   Maximum signatures to list (default: 20)",
		},
		Handler: commands.SignaturesCommand,
	},

	// Operations
	{
		Name:     "init",
		Category: categoryOperations,
		Maturity: "stable",
		Summary:  "Initialize LOZA CLI config",
		Usage:    "loza init [path] [flags]",
		Flags: []string{
			"--validation-mode MODE   Validation mode: off, warn, enforce, quarantine",
			"--force                  Overwrite target file if it already exists",
			"--collector-config PATH  Write a minimal local collector config (default: loza.local.yaml in standalone mode; \"none\" to skip)",
			"--sdk LANG               Print a copy-pasteable SDK snippet (go, python, py, rust, js)",
		},
		Handler: func(_ context.Context, cfg config.Config, args []string) error {
			return commands.InitCommand(cfg, args)
		},
	},
	{
		Name:     "dev",
		Category: categoryOperations,
		Maturity: "stable",
		Summary:  "Start development server",
		Usage:    "loza dev",
		Notes:    "Starts the local collector in the foreground (and Cortex if cortex_repo_path is configured). Press Ctrl+C to stop.",
		Handler:  commands.DevCommand,
	},
	{
		Name:     "config",
		Category: categoryOperations,
		Maturity: "stable",
		Summary:  "Configuration management",
		Usage:    "loza config [flags] <print|validate>",
		Subcommands: []SubcommandSpec{
			{Name: "print", Summary: "Print effective collector configuration", Usage: "loza config print"},
			{Name: "validate", Summary: "Validate collector configuration", Usage: "loza config validate"},
		},
		Flags: []string{
			"--validation-mode MODE   Override validation mode: off, warn, enforce, quarantine",
		},
		Handler: commands.ConfigCommand,
	},
	{
		Name:     "collector",
		Category: categoryOperations,
		Maturity: "stable",
		Summary:  "Manage collector binary",
		Usage:    "loza collector <run|version|config> [args...]",
		Subcommands: []SubcommandSpec{
			{Name: "run", Summary: "Run the collector server", Usage: "loza collector run [args...]"},
			{Name: "version", Summary: "Print collector version", Usage: "loza collector version"},
			{Name: "config", Summary: "Inspect collector config (print, validate)", Usage: "loza collector config <print|validate>"},
		},
		Handler: commands.CollectorCommand,
	},
	{
		Name:     "worker",
		Category: categoryOperations,
		Maturity: "beta",
		Summary:  "Manage worker binary",
		Usage:    "loza worker <run|version> [args...]",
		Subcommands: []SubcommandSpec{
			{Name: "run", Summary: "Run the worker process", Usage: "loza worker run [args...]"},
			{Name: "version", Summary: "Print worker version", Usage: "loza worker version"},
		},
		Handler: commands.WorkerCommand,
	},
	{
		Name:     "keys",
		Category: categoryOperations,
		Maturity: "beta",
		Summary:  "API key management",
		Usage:    "loza keys <create|revoke|rotate> [args...]",
		Subcommands: []SubcommandSpec{
			{Name: "create", Summary: "Create a new API key", Usage: "loza keys create [json_payload]"},
			{Name: "revoke", Summary: "Revoke an existing API key", Usage: "loza keys revoke <id>"},
			{Name: "rotate", Summary: "Rotate an existing API key", Usage: "loza keys rotate <id>"},
		},
		Handler: commands.KeysCommand,
	},
	{
		Name:     "bench",
		Category: categoryOperations,
		Maturity: "stable",
		Summary:  "Load generation benchmark",
		Usage:    "loza bench [flags]",
		Flags: []string{
			"--url URL          Collector URL (defaults to configured collector_url)",
			"--rate N           Events per second (default: 100)",
			"--duration DUR     Benchmark duration (default: 10s)",
			"--size BYTES       Payload size in bytes (default: 1024)",
			"--batch-size N     Events per batch (default: 10)",
		},
		Handler: commands.BenchCommand,
	},
	{
		Name:     "deploy",
		Category: categoryOperations,
		Maturity: "beta",
		Summary:  "Deployment asset management",
		Usage:    "loza deploy [up|status|docker|compose|k8s|helm] [flags]",
		Subcommands: []SubcommandSpec{
			{Name: "up", Summary: "Start the local collector in the foreground (default)", Usage: "loza deploy [up]"},
			{Name: "status", Summary: "Check collector health endpoint", Usage: "loza deploy status"},
			{Name: "docker", Summary: "Copy Docker deployment assets", Usage: "loza deploy docker [--out DIR]"},
			{Name: "compose", Summary: "Copy Docker Compose deployment assets", Usage: "loza deploy compose [--out DIR]"},
			{Name: "k8s", Summary: "Copy Kubernetes manifest assets", Usage: "loza deploy k8s [--out DIR]"},
			{Name: "helm", Summary: "Copy Helm chart assets", Usage: "loza deploy helm [--out DIR]"},
		},
		Notes: "Local deployment ('loza deploy' / 'loza deploy up') runs the collector in the foreground. Press Ctrl+C to stop.",
		Handler: func(_ context.Context, cfg config.Config, args []string) error {
			return commands.DeployCommand(cfg, args)
		},
	},
	{
		Name:     "dashboard",
		Category: categoryOperations,
		Maturity: "experimental",
		Summary:  "Grafana dashboard management",
		Usage:    "loza dashboard install",
		Subcommands: []SubcommandSpec{
			{Name: "install", Summary: "Install Grafana dashboard templates into .loza-dashboard", Usage: "loza dashboard install"},
		},
		Handler: func(_ context.Context, cfg config.Config, args []string) error {
			return commands.DashboardCommand(cfg, args)
		},
	},
	{
		Name:     "doctor",
		Category: categoryOperations,
		Maturity: "experimental",
		Summary:  "Read-only health checks on components",
		Usage:    "loza doctor [flags]",
		Flags: []string{
			"--metrics        Check metrics endpoint (default: true)",
			"--cortex         Run Cortex checks even when Cortex is not configured (default: false)",
			"--probe-ingest   Send a synthetic event to POST /events to probe live ingest (default: false)",
			"--monorepo       Run monorepo repository path checks even in standalone mode (default: false)",
		},
		Notes:   "Runs read-only collector checks (/health, /ready, /collectors/{collector}/status, /collectors/{collector}/validate, /collectors/{collector}/query) by default. Monorepo repo checks are skipped in standalone mode unless --monorepo is passed. Cortex checks are skipped unless Cortex is configured or --cortex is passed.",
		Handler: commands.DoctorCommand,
	},
	{
		Name:     "debug",
		Category: categoryOperations,
		Maturity: "experimental",
		Summary:  "Debug and diagnostics",
		Usage:    "loza debug <event|pipeline|cortex> [args...]",
		Subcommands: []SubcommandSpec{
			{Name: "event", Summary: "Inspect a single event by ID", Usage: "loza debug event <event_id>"},
			{Name: "pipeline", Summary: "Show collector pipeline status and sinks", Usage: "loza debug pipeline"},
			{Name: "cortex", Summary: "Show Cortex health and key metrics", Usage: "loza debug cortex"},
		},
		Handler: commands.DebugCommand,
	},
}

var CommandMaturity = buildCommandMaturity()

func buildCommandMaturity() map[string]string {
	m := make(map[string]string, len(commandRegistry))
	for _, cmd := range commandRegistry {
		if cmd.Hidden {
			continue
		}
		m[cmd.Name] = cmd.Maturity
	}
	return m
}

func lookupCommand(name string) *CommandSpec {
	for i := range commandRegistry {
		if commandRegistry[i].Name == name {
			return &commandRegistry[i]
		}
	}
	return nil
}

func isHelpFlag(arg string) bool {
	return arg == "--help" || arg == "-h" || arg == "-help"
}

func hasHelpFlag(args []string) bool {
	for _, arg := range args {
		if arg == "--" {
			return false
		}
		if isHelpFlag(arg) {
			return true
		}
	}
	return false
}

// isGlobalOutputFormat reports whether value is one of the formats accepted by
// the global --output flag. Subcommands reuse --output for file paths (for
// example `emit sample --output envelope.json`); a value that is not a known
// format must therefore be left in place for the subcommand's own flag set.
func isGlobalOutputFormat(value string) bool {
	switch value {
	case "json", "table", "text", "yaml", "csv":
		return true
	}
	return false
}

// extractGlobalFlags removes global flags from args and returns the
// remaining positional arguments. The space form (--output FORMAT) and the
// equals form (--output=FORMAT) are parsed and validated in one shared place.
// A subcommand's own --output path is preserved once a command has been seen
// and the value is not a known global format.
func extractGlobalFlags(args []string) (verbose bool, outputFmt string, filtered []string) {
	verbose, outputFmt, filtered, _ = parseFlags(args)
	return verbose, outputFmt, filtered
}

// splitGlobalFlags is kept for callers that expect main's
// (args, verbose, format) ordering. It delegates to the shared parser so both
// entry points apply identical semantics.
func splitGlobalFlags(args []string) ([]string, bool, string) {
	verbose, outputFmt, filtered := extractGlobalFlags(args)
	return filtered, verbose, outputFmt
}

func Run(args []string) error {
	if len(args) == 0 {
		printHelp()
		return nil
	}

	// Extract global flags, preserving subcommand --output file paths while
	// rejecting missing, malformed, or unsupported global --output values.
	gflags, filtered, err := parseFlagsWithConnection(args)
	if err != nil {
		return err
	}
	args = filtered

	if len(args) == 0 {
		printHelp()
		return nil
	}

	ctx := context.Background()
	if gflags.verbose {
		ctx = output.WithVerbose(ctx)
	}
	ctx = output.WithFormat(ctx, gflags.outputFmt)

	switch args[0] {
	case "version", "-v", "--version":
		if hasHelpFlag(args[1:]) {
			printMetaHelp("version")
			return nil
		}
		fmt.Println("loza version", version.Version)
		return nil
	case "--help", "-h", "-help":
		printHelp()
		return nil
	case "help":
		return handleHelpCommand(args[1:])
	case "maturity":
		if hasHelpFlag(args[1:]) {
			printMetaHelp("maturity")
			return nil
		}
		printMaturity()
		return nil
	}

	cmd := lookupCommand(args[0])
	if cmd == nil {
		return fmt.Errorf("unknown command: %s\nRun 'loza help' for available commands", args[0])
	}

	// Intercept --help / -h before loading config or invoking handlers so help
	// never fails on missing config, makes no HTTP calls, and starts no processes.
	if hasHelpFlag(args[1:]) {
		subName := ""
		if len(args) > 1 && !strings.HasPrefix(args[1], "-") {
			subName = args[1]
		}
		printCommandHelp(cmd, subName)
		return nil
	}

	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("load cli config: %w", err)
	}

	// Resolve canonical collector connection with precedence:
	// explicit flags (--dsn, --collector, --env) > LOZA_DSN > config dsn > config defaults.
	effectiveDSN := strings.TrimSpace(gflags.dsn)
	if effectiveDSN == "" {
		effectiveDSN = strings.TrimSpace(os.Getenv("LOZA_DSN"))
	}
	if effectiveDSN == "" {
		effectiveDSN = strings.TrimSpace(cfg.DSN)
	}
	resolvedConn, err := client.ResolveConnection(client.ConnectionConfig{
		DSN:              effectiveDSN,
		Collector:        gflags.collector,
		Env:              gflags.env,
		DefaultEndpoint:  cfg.CollectorURL,
		DefaultCollector: cfg.Collector,
		DefaultEnv:       cfg.Env,
		DefaultService:   cfg.Service,
	})
	if err != nil {
		return err
	}
	cfg.CollectorURL = resolvedConn.Endpoint
	cfg.Collector = resolvedConn.Collector
	cfg.Env = resolvedConn.Env
	cfg.Service = resolvedConn.Service
	cfg.DSN = effectiveDSN

	prevScope := client.GetCollectorScope()
	client.SetCollectorScope(resolvedConn.Scope())
	defer client.SetCollectorScope(prevScope)

	// Seed the client package with the config-file API key so all HTTP
	// calls can fall back to it when no env-var key is set.
	if cfg.Cortex != nil && cfg.Cortex.APIKey != "" {
		client.SetConfigAPIKey(cfg.Cortex.APIKey)
	}

	// Bind credentials and arbitrary fetches to the hosts configured for this
	// CLI invocation. Anything else (e.g. an attacker-controlled --url) is
	// refused instead of receiving LOZA_API_KEY or being contacted at all.
	origins := []string{resolvedConn.Endpoint}
	if cfg.Cortex != nil && strings.TrimSpace(cfg.Cortex.URL) != "" {
		origins = append(origins, cfg.Cortex.URL)
	}
	if cortexURL := strings.TrimSpace(os.Getenv("LOZA_CORTEX_URL")); cortexURL != "" {
		origins = append(origins, cortexURL)
	}
	client.SetAllowedOrigins(origins...)

	if err := cmd.Handler(ctx, cfg, args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	return nil
}

func handleHelpCommand(args []string) error {
	if len(args) == 0 || isHelpFlag(args[0]) {
		printHelp()
		return nil
	}
	switch args[0] {
	case "help", "version", "maturity":
		printMetaHelp(args[0])
		return nil
	}
	cmd := lookupCommand(args[0])
	if cmd == nil {
		return fmt.Errorf("unknown command: %s\nRun 'loza help' for available commands", args[0])
	}
	subName := ""
	if len(args) > 1 && !strings.HasPrefix(args[1], "-") {
		subName = args[1]
	}
	printCommandHelp(cmd, subName)
	return nil
}

func printMetaHelp(name string) {
	switch name {
	case "version":
		output.PrintSection("loza version")
		fmt.Println("Print the LOZA CLI version.")
		fmt.Println("\nUsage:")
		fmt.Println("  loza version")
	case "maturity":
		output.PrintSection("loza maturity")
		fmt.Println("Print the maturity level of each LOZA CLI command.")
		fmt.Println("\nUsage:")
		fmt.Println("  loza maturity")
	default:
		printHelp()
	}
}

func printCommandHelp(cmd *CommandSpec, subName string) {
	if subName != "" {
		for _, sub := range cmd.Subcommands {
			if sub.Name == subName {
				output.PrintSection(fmt.Sprintf("loza %s %s", cmd.Name, sub.Name))
				fmt.Println(sub.Summary)
				fmt.Println("\nUsage:")
				fmt.Printf("  %s\n", sub.Usage)
				if len(cmd.Flags) > 0 {
					fmt.Println("\nFlags:")
					for _, f := range cmd.Flags {
						fmt.Printf("  %s\n", f)
					}
				}
				if cmd.Notes != "" {
					fmt.Printf("\nNotes:\n  %s\n", cmd.Notes)
				}
				return
			}
		}
	}

	output.PrintSection("loza " + cmd.Name)
	fmt.Println(cmd.Summary)
	fmt.Println("\nUsage:")
	fmt.Printf("  %s\n", cmd.Usage)
	if len(cmd.Subcommands) > 0 {
		fmt.Println("\nSubcommands:")
		for _, sub := range cmd.Subcommands {
			fmt.Printf("  %-14s %s\n", sub.Name, sub.Summary)
		}
	}
	if len(cmd.Flags) > 0 {
		fmt.Println("\nFlags:")
		for _, f := range cmd.Flags {
			fmt.Printf("  %s\n", f)
		}
	}
	if cmd.Notes != "" {
		fmt.Printf("\nNotes:\n  %s\n", cmd.Notes)
	}
	fmt.Println("\nGlobal Flags:")
	fmt.Println("  --dsn DSN         Collector loza:// DSN (overrides LOZA_DSN and config)")
	fmt.Println("  --collector SLUG  Target collector slug (default: default)")
	fmt.Println("  --env ENV         Target environment for X-Loza-Env (default: default)")
	fmt.Println("  --verbose         Show detailed output")
	fmt.Println("  --output FORMAT   Output format: json, table, text, yaml, csv")
}

func printHelp() {
	output.PrintSection("LOZA CLI v" + version.Version)
	for _, category := range categoryOrder {
		fmt.Printf("\n%s:\n", category)
		for _, cmd := range commandRegistry {
			if cmd.Hidden || cmd.Category != category {
				continue
			}
			fmt.Printf("  %-12s %s\n", cmd.Name, cmd.Summary)
		}
	}
	fmt.Println("\nGlobal Flags:")
	fmt.Println("  --dsn DSN         Collector loza:// DSN (overrides LOZA_DSN and config)")
	fmt.Println("  --collector SLUG  Target collector slug (default: default)")
	fmt.Println("  --env ENV         Target environment for X-Loza-Env (default: default)")
	fmt.Println("  --verbose         Show detailed output")
	fmt.Println("  --output FORMAT   Output format: json, table, text")
	fmt.Println("\nUse 'loza <command> --help' or 'loza help <command>' for details")
}

func printMaturity() {
	output.PrintSection("LOZA CLI Command Maturity")
	for _, cmd := range commandRegistry {
		if cmd.Hidden {
			continue
		}
		stability := cmd.Maturity
		label := stability
		switch stability {
		case "stable":
			label = output.Success(stability)
		case "beta":
			label = output.Warning(stability)
		case "experimental":
			label = output.Error(stability)
		}
		fmt.Printf("  %-12s [%s]\n", cmd.Name, label)
	}
	fmt.Println("\nMaturity Levels:")
	fmt.Printf("  %-12s %s\n", "stable", "Production-ready, covered by release tests")
	fmt.Printf("  %-12s %s\n", "beta", "Working, being refined, may have minor changes")
	fmt.Printf("  %-12s %s\n", "experimental", "Under active development, subject to change")
}
