// Command hearsay runs Hearsay's services and is the owner's command line
// for exploring what it holds.
package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/kpenfound/hearsay/internal/cli"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := cli.Run(ctx, cli.Invocation{Args: os.Args[1:], Stdout: os.Stdout, Stderr: os.Stderr, Getenv: os.LookupEnv})
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, "hearsay: "+err.Error())
		os.Exit(1)
	}
}
