package main

import (
	"fmt"
	"os"

	"github.com/Veids/grpcmap/internal/grpcmap"
)

func main() {
	command := grpcmap.NewCommand()
	command.SetArgs(os.Args[1:])
	command.SetIn(os.Stdin)
	command.SetOut(os.Stdout)
	command.SetErr(os.Stderr)
	if err := command.Execute(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
