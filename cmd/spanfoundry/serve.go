package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"strings"
	"time"

	"spanfoundry/exporter"
	"spanfoundry/internal/server"
	"spanfoundry/store"
)

type targets []exporter.Target

func (t *targets) String() string {
	names := make([]string, 0, len(*t))
	for _, target := range *t {
		names = append(names, target.Name)
	}
	return strings.Join(names, ",")
}

func (t *targets) Set(value string) error {
	name, endpoint, ok := strings.Cut(value, "=")
	if !ok || name == "" || endpoint == "" {
		return errors.New("target requires name=http://host/v1/pages")
	}
	*t = append(*t, exporter.Target{Name: name, URL: endpoint})
	return nil
}

type faultFlags struct {
	stage      string
	kind       string
	mode       string
	generation uint64
}

func (f *faultFlags) bind(flags *flag.FlagSet) {
	flags.StringVar(&f.stage, "fault-stage", "", "inject before-append, before-sync or after-sync")
	flags.StringVar(&f.kind, "fault-kind", "", "fault on batch, hold, seal, policy or delivery")
	flags.StringVar(&f.mode, "fault-mode", "error", "return an I/O error or exit the process")
	flags.Uint64Var(&f.generation, "fault-generation", 0, "exact transaction generation to interrupt")
}

func (f faultFlags) configure() (store.Fault, error) {
	if f.stage == "" {
		if f.kind != "" || f.mode != "error" || f.generation != 0 {
			return nil, errors.New("fault options require -fault-stage")
		}
		return nil, nil
	}
	stage := store.Stage(f.stage)
	kind := store.Kind(f.kind)
	if !store.ValidStage(stage) || f.generation == 0 ||
		(f.mode != "error" && f.mode != "exit") {
		return nil, errors.New("fault requires a valid stage, explicit generation and error or exit mode")
	}
	switch kind {
	case store.BatchRecord, store.HoldRecord, store.SealRecord, store.PolicyRecord, store.DeliveryRecord:
	default:
		return nil, errors.New("fault requires an explicit operation kind")
	}
	triggered := false
	return func(event store.Event) error {
		if triggered || event.Stage != stage || event.Kind != kind || event.Generation != f.generation {
			return nil
		}
		triggered = true
		if f.mode == "exit" {
			os.Exit(86)
		}
		return fmt.Errorf("controlled %s interruption of %s generation %d",
			event.Stage, event.Kind, event.Generation)
	}, nil
}

func (out output) serve(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("serve", flag.ContinueOnError)
	flags.SetOutput(out.stderr)
	dir := flags.String("data", "", "v1 archive directory")
	listen := flags.String("listen", "127.0.0.1:8080", "HTTP listen address")
	segmentBytes := flags.Int64("segment-bytes", store.DefaultSegmentBytes, "nominal maximum segment size")
	pendingLimit := flags.Int("pending-limit", store.DefaultPendingLimit, "maximum held out-of-order batches per source")
	var configured targets
	var fault faultFlags
	flags.Var(&configured, "target", "named receiver URL, repeatable")
	fault.bind(flags)
	if err := flags.Parse(args); err != nil {
		return help(err)
	}
	if flags.NArg() != 0 {
		return errors.New("unexpected serve arguments")
	}
	if *pendingLimit < 1 {
		return errors.New("pending-limit must be positive")
	}
	hook, err := fault.configure()
	if err != nil {
		return err
	}
	archive, err := store.Open(*dir, store.Options{
		SegmentBytes: *segmentBytes, PendingLimit: *pendingLimit, Fault: hook,
	})
	if err != nil {
		return err
	}
	sender, err := exporter.NewSender(archive, configured, nil)
	if err != nil {
		return errors.Join(err, archive.Close())
	}
	handler := server.New(archive, sender, out.logger)
	err = out.runHTTP(ctx, *listen, "collector", handler)
	return errors.Join(err, archive.Close())
}

func (out output) receive(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("receive", flag.ContinueOnError)
	flags.SetOutput(out.stderr)
	listen := flags.String("listen", "127.0.0.1:8081", "HTTP listen address")
	dir := flags.String("data", "", "receiver page directory")
	if err := flags.Parse(args); err != nil {
		return help(err)
	}
	if flags.NArg() != 0 {
		return errors.New("unexpected receive arguments")
	}
	receiver, err := exporter.OpenReceiver(*dir)
	if err != nil {
		return err
	}
	err = out.runHTTP(ctx, *listen, "receiver", receiver.Handler())
	return errors.Join(err, receiver.Close())
}

func (out output) runHTTP(ctx context.Context, address, role string, handler http.Handler) error {
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return err
	}
	defer listener.Close()
	ready := map[string]string{"event": "ready", "role": role, "address": listener.Addr().String()}
	if err := json.NewEncoder(out.stdout).Encode(ready); err != nil {
		return err
	}
	srv := &http.Server{
		Handler: handler, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 30 * time.Second,
		WriteTimeout: 45 * time.Second, IdleTimeout: 45 * time.Second, MaxHeaderBytes: 32 << 10,
	}
	done := make(chan error, 1)
	go func() { done <- srv.Serve(listener) }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
	}
	shutdown, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	stopErr := srv.Shutdown(shutdown)
	if stopErr != nil {
		stopErr = errors.Join(stopErr, srv.Close())
	}
	if err := <-done; !errors.Is(err, http.ErrServerClosed) {
		return errors.Join(stopErr, err)
	}
	return stopErr
}

func help(err error) error {
	if errors.Is(err, flag.ErrHelp) {
		return nil
	}
	return err
}
