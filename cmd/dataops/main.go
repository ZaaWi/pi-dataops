package main

import (
	"flag"
	"fmt"
	"os"

	"dataops/internal/catalog"
)

func main() {
	root := flag.String("contracts", "contracts", "directory containing dataset and quality contracts")
	flag.Parse()
	if flag.NArg() != 0 {
		flag.Usage()
		os.Exit(2)
	}
	loaded, err := catalog.Load(*root)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Printf("Validated %d dataset contracts and %d quality suites\n", len(loaded.Datasets), len(loaded.Quality))
}
