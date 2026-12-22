package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"dataops/internal/catalog"
	"dataops/internal/httpapi"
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
	var snapshot *httpapi.Snapshot
	if snapshotPath != "" {
		file, err := os.Open(snapshotPath)
		if err != nil {
			return fmt.Errorf("open serving snapshot: %w", err)
		}
		snapshot, err = httpapi.DecodeSnapshot(file)
		_ = file.Close()
		if err != nil {
			return err
		}
	}
	handler, err := httpapi.New(contracts, snapshot)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return err
	}
	server := &http.Server{
		Handler: handler, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second,
		WriteTimeout: 10 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 16 << 10,
	}
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		stop()
		shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdown); err != nil {
			_ = server.Close()
			return err
		}
		err := <-done
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}
}
