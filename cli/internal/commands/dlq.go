package commands

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"strings"

	"github.com/astraive/loza/cli/internal/client"
	"github.com/astraive/loza/cli/internal/config"
	"github.com/astraive/loza/cli/internal/output"
)

func DLQCommand(ctx context.Context, cfg config.Config, args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("expected subcommand: list, show, delete, replay, replay-all")
	}

	switch args[0] {
	case "list":
		fs := flag.NewFlagSet("dlq list", flag.ContinueOnError)
		limit := fs.Int("limit", 0, "Maximum number of DLQ records to return")
		offset := fs.Int("offset", 0, "Offset of matching DLQ records to skip")
		cursor := fs.String("cursor", "", "Pagination cursor from previous list response")
		service := fs.String("service", "", "Filter by event service")
		errFilter := fs.String("error", "", "Filter by error substring")
		eventID := fs.String("event-id", "", "Filter by event ID")
		since := fs.String("since", "", "Filter records at or after RFC3339 timestamp")
		until := fs.String("until", "", "Filter records at or before RFC3339 timestamp")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		body, err := client.FetchDLQWithOptions(cfg.CollectorURL, client.DLQListOptions{
			Limit:   *limit,
			Offset:  *offset,
			Cursor:  *cursor,
			Service: *service,
			Error:   *errFilter,
			EventID: *eventID,
			Since:   *since,
			Until:   *until,
		})
		if err != nil {
			return err
		}
		if output.ShouldOutputJSON(ctx) {
			fmt.Println(string(body))
			return nil
		}
		var result map[string]any
		if json.Unmarshal(body, &result) == nil {
			if events, ok := result["events"].([]any); ok {
				rows := [][]string{}
				for _, e := range events {
					if m, ok := e.(map[string]any); ok {
						rows = append(rows, []string{
							fmt.Sprintf("%v", m["dlq_id"]),
							fmt.Sprintf("%v", m["event_id"]),
							fmt.Sprintf("%v", m["error"]),
							fmt.Sprintf("%v", m["service"]),
						})
					}
				}
				output.PrintSection("Dead Letter Queue")
				output.PrintTable([]string{"DLQ ID", "Event ID", "Error", "Service"}, rows)
				if nextCursor, ok := result["next_cursor"].(string); ok && strings.TrimSpace(nextCursor) != "" {
					fmt.Printf("\nNext cursor: %s\n", nextCursor)
				}
				return nil
			}
		}
		fmt.Println(string(body))
		return nil
	case "show":
		if len(args) < 2 {
			return fmt.Errorf("usage: loza dlq show <id>")
		}
		body, err := client.FetchDLQItem(cfg.CollectorURL, args[1])
		if err != nil {
			return err
		}
		fmt.Println(string(body))
		return nil
	case "delete":
		if len(args) < 2 {
			return fmt.Errorf("usage: loza dlq delete <id>")
		}
		body, err := client.DeleteDLQItem(ctx, cfg.CollectorURL, args[1])
		if err != nil {
			return err
		}
		fmt.Println(string(body))
		return nil
	case "replay":
		id, opts, err := parseDLQReplayItemArgs(args[1:])
		if err != nil {
			return err
		}
		body, err := client.ReplayDLQItemWithOptions(ctx, cfg.CollectorURL, id, opts)
		if err != nil {
			return err
		}
		fmt.Println(string(body))
		return nil
	case "replay-all":
		fs := flag.NewFlagSet("dlq replay-all", flag.ContinueOnError)
		limit := fs.Int("limit", 0, "Maximum number of DLQ records to replay")
		offset := fs.Int("offset", 0, "Offset of matching DLQ records to skip")
		cursor := fs.String("cursor", "", "Pagination cursor")
		service := fs.String("service", "", "Filter by event service")
		errFilter := fs.String("error", "", "Filter by error substring")
		eventID := fs.String("event-id", "", "Filter by event ID")
		since := fs.String("since", "", "Filter records at or after RFC3339 timestamp")
		until := fs.String("until", "", "Filter records at or before RFC3339 timestamp")
		dryRun := fs.Bool("dry-run", false, "Preview matching records without replaying or modifying DLQ")
		keep := fs.Bool("keep", false, "Keep successfully replayed records in DLQ")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		body, err := client.ReplayDLQWithOptions(ctx, cfg.CollectorURL, client.DLQReplayOptions{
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
		if err != nil {
			return err
		}
		fmt.Println(string(body))
		return nil
	default:
		return fmt.Errorf("unknown dlq subcommand: %s", args[0])
	}
}

func parseDLQReplayItemArgs(args []string) (string, client.DLQReplayOptions, error) {
	var opts client.DLQReplayOptions
	var id string
	flagArgs := make([]string, 0, len(args))
	for _, arg := range args {
		if !strings.HasPrefix(arg, "-") && id == "" {
			id = arg
			continue
		}
		flagArgs = append(flagArgs, arg)
	}
	fs := flag.NewFlagSet("dlq replay", flag.ContinueOnError)
	dryRun := fs.Bool("dry-run", false, "Preview replay without ingesting or modifying DLQ")
	keep := fs.Bool("keep", false, "Keep replayed record in DLQ")
	if err := fs.Parse(flagArgs); err != nil {
		return "", opts, err
	}
	if id == "" && fs.NArg() > 0 {
		id = fs.Arg(0)
	}
	if strings.TrimSpace(id) == "" {
		return "", opts, fmt.Errorf("usage: loza dlq replay <id> [--dry-run] [--keep]")
	}
	opts.DryRun = *dryRun
	opts.Keep = *keep
	return id, opts, nil
}
