package commands

import (
	"context"
	"fmt"

	"github.com/astraive/loza/cli/internal/config"
)

func quarantineUnsupportedError(subcommand string) error {
	return fmt.Errorf(
		"quarantine %s is not supported over HTTP: loza-collector does not expose remote /quarantine endpoints; inspect the collector's local quarantine JSONL file configured via schema.quarantine_path (default: loza-quarantine.ndjson)",
		subcommand,
	)
}

func QuarantineCommand(_ context.Context, _ config.Config, args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("expected subcommand: list, replay, delete")
	}

	switch args[0] {
	case "list":
		return quarantineUnsupportedError("list")
	case "replay":
		if len(args) < 2 {
			return fmt.Errorf("usage: loza quarantine replay <id>")
		}
		if err := validatePathID(args[1]); err != nil {
			return err
		}
		return quarantineUnsupportedError("replay")
	case "delete":
		if len(args) < 2 {
			return fmt.Errorf("usage: loza quarantine delete <id>")
		}
		if err := validatePathID(args[1]); err != nil {
			return err
		}
		return quarantineUnsupportedError("delete")
	default:
		return fmt.Errorf("unknown quarantine subcommand: %s", args[0])
	}
}
