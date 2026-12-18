package commands

import (
	"context"
	"flag"
	"fmt"

	"github.com/astraive/loza/cli/internal/client"
	"github.com/astraive/loza/cli/internal/config"
)

func ReplayCommand(cfg config.Config, args []string) error {
	fs := flag.NewFlagSet("replay", flag.ContinueOnError)
	source := fs.String("source", "", "NDJSON source file path (optional, replays from collector DLQ if not set)")
	limit := fs.Int("limit", 0, "Maximum number of DLQ records to replay")
	offset := fs.Int("offset", 0, "Offset of matching DLQ records to skip")
	cursor := fs.String("cursor", "", "Pagination cursor")
	service := fs.String("service", "", "Filter DLQ records by event service")
	errFilter := fs.String("error", "", "Filter DLQ records by error substring")
	eventID := fs.String("event-id", "", "Filter DLQ records by event ID")
	since := fs.String("since", "", "Filter DLQ records at or after RFC3339 timestamp")
	until := fs.String("until", "", "Filter DLQ records at or before RFC3339 timestamp")
	dryRun := fs.Bool("dry-run", false, "Preview matching DLQ records without replaying or modifying DLQ")
	keep := fs.Bool("keep", false, "Keep successfully replayed records in DLQ")
	if err := fs.Parse(args); err != nil {
		return err
	}

	if *source != "" {
		fmt.Printf("Replaying from file: %s\n", *source)
		return replayFromFile(cfg, *source)
	}

	fmt.Println("Replaying DLQ events from collector...")
	return replayFromCollector(cfg, client.DLQReplayOptions{
		Limit:   *limit,
		Offset:  *offset,
		Cursor:  *cursor,
		Service: *service,
		Error:   *errFilter,
		EventID: *eventID,
		Since:   *since,
		Until:   *until,
		DryRun:  *dryRun,
		Keep:    *keep,
	})
}

func replayFromFile(cfg config.Config, sourcePath string) error {
	data, err := readFromFile(sourcePath)
	if err != nil {
		return fmt.Errorf("failed to read source file: %w", err)
	}
	return client.ReplayEvents(cfg.CollectorURL, data)
}

func replayFromCollector(cfg config.Config, opts client.DLQReplayOptions) error {
	body, err := client.ReplayDLQWithOptions(context.Background(), cfg.CollectorURL, opts)
	if err != nil {
		return fmt.Errorf("failed to replay DLQ events from collector: %w", err)
	}
	if len(body) > 0 {
		fmt.Println(string(body))
	}
	return nil
}

func readFromFile(path string) ([]byte, error) {
	return readFileBytes(path)
}
