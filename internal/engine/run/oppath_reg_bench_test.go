package run

import (
	httpadapter "github.com/dipjyotimetia/typhon/internal/adapters/http"
	"github.com/dipjyotimetia/typhon/internal/engine/host"
)

// registerBenchHTTP registers the HTTP adapter as the runner does.
func registerBenchHTTP(h *host.Host, ad *httpadapter.Adapter) { h.RegisterInline("http", ad) }
