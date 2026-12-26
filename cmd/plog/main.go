// Command plog is the CLI for the partitioned log engine.
package main

import (
	"fmt"
	"os"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "plog:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("usage: plog <command>")
	}
	switch args[0] {
	case "version":
		fmt.Println("plog 0.1.0")
		return nil
	}
	return fmt.Errorf("unknown command %q", args[0])
}
