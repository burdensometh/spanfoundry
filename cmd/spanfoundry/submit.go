package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"net/http"
	"os"

	"spanfoundry/intake"
)

func (out output) submit(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("submit", flag.ContinueOnError)
	flags.SetOutput(out.stderr)
	endpoint := flags.String("to", "http://127.0.0.1:8080", "collector origin")
	file := flags.String("input", "-", "native batch JSON file, or - for stdin")
	otlp := flags.Bool("otlp", false, "send the input batch via the narrow OTLP JSON endpoint")
	if err := flags.Parse(args); err != nil {
		return help(err)
	}
	if flags.NArg() != 0 {
		return errors.New("unexpected submit arguments")
	}
	var input io.Reader = os.Stdin
	if *file != "-" {
		f, err := os.Open(*file)
		if err != nil {
			return err
		}
		defer f.Close()
		input = f
	}
	batch, err := intake.DecodeNative(http.MaxBytesReader(nil, io.NopCloser(input), intake.MaxBodyBytes))
	if err != nil {
		return err
	}
	client, err := intake.NewClient(*endpoint, nil)
	if err != nil {
		return err
	}
	var receipt intake.Receipt
	if *otlp {
		receipt, err = client.SubmitOTLP(ctx, batch)
	} else {
		receipt, err = client.Submit(ctx, batch)
	}
	if err != nil {
		return err
	}
	return json.NewEncoder(out.stdout).Encode(receipt)
}
