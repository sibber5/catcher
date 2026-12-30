// Copyright Contributors to the Catcher project
// SPDX-License-Identifier: MPL-2.0

// Command spike1-probe runs Gate-0 MOT audit probes and generates synthetic
// SIRI-SM v2.8 fixtures for Catcher's Spike #1 validation.
package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"

	"github.com/sibber5/catcher/services/relay/internal/netbind"
)

const (
	exitOK    = 0
	exitError = 1
	exitUsage = 2
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	os.Exit(execute(ctx, os.Args[1:], os.Stdout, os.Stderr))
}

func execute(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	cmd := NewRootCmd() //nolint:contextcheck // Cobra propagates ctx to subcommands via ExecuteContext(ctx).
	cmd.SetOut(stdout)
	cmd.SetErr(stderr)
	cmd.SetArgs(args)

	if err := cmd.ExecuteContext(ctx); err != nil {
		if _, writeErr := fmt.Fprintf(stderr, "error: %s\n", netbind.SafeError(err)); writeErr != nil {
			return exitError
		}
		if isUsageError(err) {
			return exitUsage
		}
		return exitError
	}
	return exitOK
}
