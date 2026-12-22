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
	"sync"
	"syscall"

	"dataops/internal/catalog"
	"dataops/internal/config"
	"dataops/internal/httpapi"
	"dataops/internal/live"
	"dataops/internal/pipelines"
)

func main() {
	os.Exit(run(os.Args[1:]))
}

func run(args []string) int {
	flags := flag.NewFlagSet("dataops", flag.ContinueOnError)
	root := flags.String("contracts", "contracts", "directory containing dataset and quality contracts")
	address := flags.String("listen", "", "HTTP listen address for serve")
	internalAddress := flags.String("internal-listen", "", "operations HTTP listen address for serve")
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
	if flags.NArg() != 0 || (command == "validate" && (*address != "" || *snapshotPath != "" || *internalAddress != "")) {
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
		err = serve(*address, *internalAddress, *snapshotPath, loaded)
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

func serve(address, internalAddress, snapshotPath string, contracts *catalog.Catalog) error {
	bootstrap, err := config.LoadBootstrap()
	if err != nil {
		return err
	}
	if snapshotPath != "" {
		bootstrap.SnapshotPath = snapshotPath
	}
	store, err := config.OpenStore(bootstrap)
	if err != nil {
		return err
	}
	provider, err := httpapi.OpenRuntimeSnapshotProvider(contracts, bootstrap, store)
	if err != nil {
		return err
	}
	publicHandler, err := provider.Handler()
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	scheduler := pipelines.NewScheduler(ctx)
	cycle, closeCycle, err := live.NewCollectionCycle(ctx, bootstrap, store.Current(), contracts, provider)
	if err != nil {
		return err
	}
	defer closeCycle()

	type endpoint struct {
		address string
		handler http.Handler
	}
	endpoints := []endpoint{{address, publicHandler}}
	if internalAddress != "" {
		endpoints = append(endpoints, endpoint{internalAddress, httpapi.InternalHandler(store, bootstrap.OpsToken, scheduler.Trigger)})
	}
	listeners := make([]net.Listener, 0, len(endpoints))
	for _, endpoint := range endpoints {
		listener, err := net.Listen("tcp", endpoint.address)
		if err != nil {
			return err
		}
		defer listener.Close()
		listeners = append(listeners, listener)
	}

	scheduled := make(chan struct{})
	go func() {
		defer close(scheduled)
		if err := scheduler.Run(store, cycle); err != nil && !errors.Is(err, context.Canceled) {
			log.Print(err)
		}
	}()
	defer func() {
		stop()
		<-scheduled
	}()

	done := make(chan error, len(endpoints))
	var servers []*http.Server
	for i, endpoint := range endpoints {
		server := &http.Server{
			Handler: endpoint.handler, BaseContext: func(net.Listener) context.Context { return ctx },
			ReadHeaderTimeout: bootstrap.HTTPTimeout, ReadTimeout: bootstrap.HTTPTimeout,
			WriteTimeout: bootstrap.HTTPTimeout, IdleTimeout: bootstrap.HTTPTimeout, MaxHeaderBytes: 16 << 10,
		}
		servers = append(servers, server)
		go func() { done <- server.Serve(listeners[i]) }()
	}

	var serveErr error
	select {
	case serveErr = <-done:
		stop()
	case <-ctx.Done():
	}
	if bootstrap.HTTPTimeout == 0 {
		for _, server := range servers {
			serveErr = errors.Join(serveErr, server.Close())
		}
		return serveErr
	}
	shutdown, cancel := context.WithTimeout(context.Background(), bootstrap.HTTPTimeout)
	defer cancel()
	shutdownErrors := make(chan error, len(servers))
	var shutdowns sync.WaitGroup
	for _, server := range servers {
		shutdowns.Go(func() {
			err := server.Shutdown(shutdown)
			if err != nil {
				_ = server.Close()
			}
			shutdownErrors <- err
		})
	}
	shutdowns.Wait()
	close(shutdownErrors)
	for err := range shutdownErrors {
		serveErr = errors.Join(serveErr, err)
	}
	return serveErr
}
