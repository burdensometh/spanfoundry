package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"

	"spanfoundry/query"
	"spanfoundry/store"
)

type auditOptions struct {
	data       string
	generation uint64
	through    uint64
	trace      string
	target     string
}

func (out output) archive(args []string) error {
	if len(args) == 0 {
		return errors.New("archive <status|record|verify|trace|migrate> -data DIR")
	}
	flags := flag.NewFlagSet("archive "+args[0], flag.ContinueOnError)
	flags.SetOutput(out.stderr)
	var opts auditOptions
	flags.StringVar(&opts.data, "data", "", "archive directory")
	switch args[0] {
	case "status":
	case "record":
		flags.Uint64Var(&opts.generation, "generation", 0, "transaction number")
	case "verify":
		flags.Uint64Var(&opts.through, "through", 0, "inclusive transaction limit for audit totals")
	case "trace":
		flags.Uint64Var(&opts.generation, "generation", 0, "view generation, latest if omitted")
		flags.StringVar(&opts.trace, "trace", "", "trace identifier")
	case "migrate":
		flags.StringVar(&opts.target, "to", "", "new v2 archive directory")
	default:
		return fmt.Errorf("unknown archive action %q", args[0])
	}
	if err := flags.Parse(args[1:]); err != nil {
		return help(err)
	}
	if flags.NArg() != 0 {
		return errors.New("unexpected archive arguments")
	}
	if args[0] == "migrate" {
		if opts.target == "" {
			return errors.New("archive migrate requires -to DIR")
		}
		report, err := store.Migrate(opts.data, opts.target, store.Options{})
		if err != nil {
			return err
		}
		encoder := json.NewEncoder(out.stdout)
		encoder.SetIndent("", "  ")
		return encoder.Encode(report)
	}
	archive, err := store.Open(opts.data, store.Options{ReadOnly: true})
	if err != nil {
		return err
	}
	err = out.printArchive(archive, args[0], opts)
	return errors.Join(err, archive.Close())
}

type located struct {
	Location store.RecordLocation `json:"location"`
	Record   store.Record         `json:"record"`
}

func (out output) printArchive(archive *store.Archive, action string, opts auditOptions) error {
	encoder := json.NewEncoder(out.stdout)
	encoder.SetIndent("", "  ")
	switch action {
	case "status":
		status, err := archive.Status()
		if err != nil {
			return err
		}
		return encoder.Encode(status)
	case "record":
		record, location, err := archive.Record(opts.generation)
		if err != nil {
			return err
		}
		return encoder.Encode(located{Location: location, Record: record})
	case "verify":
		report, err := archive.Verify(opts.through)
		if err != nil {
			return err
		}
		return encoder.Encode(report)
	case "trace":
		trace, err := query.New(archive).Trace(query.TraceRequest{
			ID: opts.trace, Generation: opts.generation,
		})
		if err != nil {
			return err
		}
		return encoder.Encode(trace)
	default:
		return fmt.Errorf("unknown archive action %q", action)
	}
}
