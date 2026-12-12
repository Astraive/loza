package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"

	"github.com/astraive/loza/cli/internal/cli"
	speccontract "github.com/astraive/loza/spec/generated/go/contract"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return
		}
		if ve, ok := err.(speccontract.ValidationErrors); ok {
			raw, _ := json.Marshal(ve)
			fmt.Fprintln(os.Stderr, string(raw))
		} else {
			fmt.Fprintf(os.Stderr, "loza: %v\n", err)
		}
		os.Exit(1)
	}
}

func run(args []string) error {
	return cli.Run(args)
}
