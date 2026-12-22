package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"dataops/internal/catalog"
	"dataops/internal/config"
	"dataops/internal/httpapi"
	"dataops/internal/live"
)

func main() {
	os.Exit(run(os.Args[1:]))
}

func run(args []string) int {
	flags := flag.NewFlagSet("dataops", flag.ContinueOnError)
	root := flags.String("contracts", "contracts", "directory containing dataset and quality contracts")
	address := flags.String("listen", "", "HTTP listen address for serve")
	snapshotPath := flags.String("snapshot", "", "local JSON results snapshot for serve")
	flags.Usage = func() {
		fmt.Fprintln(flags.Output(), "Usage: dataops [validate | serve] [options]")
		flags.PrintDefaults()
	}
	command := "validate"
	if err := flags.Parse(args); err != nil {
		return flagExit(err)
	}
	if flags.NArg() > 0 {
		command = flags.Arg(0)
		if command != "validate" && command != "serve" {
			flags.Usage()
			return 2
		}
		if err := flags.Parse(flags.Args()[1:]); err != nil {
			return flagExit(err)
		}
	}
	if flags.NArg() != 0 || (command == "validate" && (*address != "" || *snapshotPath != "")) {
		flags.Usage()
		return 2
	}
	if command == "serve" && *address == "" {
		fmt.Fprintln(os.Stderr, "serve requires an explicit -listen address")
		return 2
	}
	loaded, err := catalog.Load(*root)
	if err == nil {
		if command == "validate" {
			fmt.Printf("Validated %d dataset contracts and %d quality suites\n", len(loaded.Datasets), len(loaded.Quality))
			return 0
		}
		err = serve(*address, *snapshotPath, loaded)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return 0
}

func flagExit(err error) int {
	if errors.Is(err, flag.ErrHelp) {
		return 0
	}
	return 2
}

func serve(address, snapshotPath string, contracts *catalog.Catalog) error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	if snapshotPath != "" {
		cfg.SnapshotPath = snapshotPath
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	pipeline, err := live.New(ctx, cfg, contracts)
	if err != nil {
		return err
	}
	defer pipeline.Close()
	view := httpapi.ConfigView{EnabledSources: cfg.EnabledSources()}
	if cfg.PipelineInterval != 0 {
		view.PipelineInterval = cfg.PipelineInterval.String()
	}
	provider, err := httpapi.OpenSnapshotProvider(contracts, view, cfg.SnapshotPath, cfg.MaxHistoryRuns)
	if err != nil {
		return err
	}
	handler, err := provider.Handler()
	if err != nil {
		return err
	}
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return err
	}
	server := &http.Server{
		Handler: handler, BaseContext: func(net.Listener) context.Context { return ctx },
		ReadHeaderTimeout: cfg.HTTPTimeout, ReadTimeout: cfg.HTTPTimeout,
		WriteTimeout: cfg.HTTPTimeout, IdleTimeout: cfg.HTTPTimeout, MaxHeaderBytes: 16 << 10,
	}
	scheduled := make(chan struct{})
	go func() {
		defer close(scheduled)
		if err := pipeline.Schedule(ctx, provider); err != nil && !errors.Is(err, context.Canceled) {
			log.Print(err)
		}
	}()
	defer func() {
		stop()
		<-scheduled
	}()

	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	select {
	case err := <-done:
		_ = server.Close()
		return err
	case <-ctx.Done():
		var err error
		if cfg.HTTPTimeout > 0 {
			shutdown, cancel := context.WithTimeout(context.Background(), cfg.HTTPTimeout)
			defer cancel()
			err = server.Shutdown(shutdown)
		} else {
			err = server.Close()
		}
		if err != nil {
			_ = server.Close()
			return err
		}
		err = <-done
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}
}
