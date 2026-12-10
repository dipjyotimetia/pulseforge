package main

import (
	"os"

	"github.com/dipjyotimetia/pulseforge/cli"
)

func main() {
	os.Exit(cli.Execute(os.Args[1:]))
}
