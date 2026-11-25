package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
)

const usage = "spanfoundry <serve|receive|archive|submit> [options]"

type output struct {
	stdout io.Writer
	stderr io.Writer
	logger *slog.Logger
}

func main() {
	out := output{
		stdout: os.Stdout, stderr: os.Stderr,
		logger: slog.New(slog.NewJSONHandler(os.Stderr, nil)),
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := out.run(ctx, os.Args[1:]); err != nil {
		fmt.Fprintln(out.stderr, err)
		os.Exit(1)
	}
}

func (out output) run(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return errors.New(usage)
	}
	switch args[0] {
	case "serve":
		return out.serve(ctx, args[1:])
	case "receive":
		return out.receive(ctx, args[1:])
	case "archive":
		return out.archive(args[1:])
	case "submit":
		return out.submit(ctx, args[1:])
	case "help", "-h", "--help":
		_, err := fmt.Fprintln(out.stdout, usage)
		return err
	default:
		return fmt.Errorf("unknown command %q\n%s", args[0], usage)
	}
}
