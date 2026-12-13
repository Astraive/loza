package commands

import (
	"context"
	"fmt"
	"os"

	"github.com/astraive/loza/cli/internal/config"
)

// WatchCommand is a deprecated alias for TailCommand.
func WatchCommand(ctx context.Context, cfg config.Config, args []string) error {
	fmt.Fprintln(os.Stderr, "warning: 'loza watch' is deprecated; use 'loza tail' instead")
	return TailCommand(ctx, cfg, args)
}
