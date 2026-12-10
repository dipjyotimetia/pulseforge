//go:build tools

package tools

import (
	_ "github.com/goccy/go-yaml"
	_ "github.com/klauspost/compress/zstd"
	_ "github.com/spf13/cobra"
)
