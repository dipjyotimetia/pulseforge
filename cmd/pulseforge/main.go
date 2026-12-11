package main

import (
	"os"

	"github.com/dipjyotimetia/pulseforge/internal/cli"
)

func main() {
	os.Exit(cli.Execute(os.Args[1:]))
}
