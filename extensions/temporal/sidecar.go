package temporal

import (
	"context"

	"github.com/dipjyotimetia/typhon/extensions/sidecar"
	"github.com/dipjyotimetia/typhon/pkg/adaptersdk"
)

// SetClient replaces the client the adapter calls.
func (a *Adapter) SetClient(c Client) {
	a.mu.Lock()
	a.client = c
	a.mu.Unlock()
}

// NewHandler serves the adapter as a sidecar. Prepare reads the plan's
// adapter options (see FromConfig). Without the http option a lab run
// uses MemClient and any other run is refused, and the HTTP API host must
// be on the run's allowlist.
func NewHandler() adaptersdk.Handler {
	a := New(nil)
	return sidecar.Handler(a, func(_ context.Context, config, secrets map[string]string) error {
		c, err := FromConfig(config, secrets)
		if err != nil {
			return err
		}
		if c == nil {
			if err := sidecar.NeedBackend(config, "temporal", "http"); err != nil {
				return err
			}
			a.SetClient(NewMemClient())
			return nil
		}
		if err := sidecar.CheckHost(config, "temporal", c.Host()); err != nil {
			return err
		}
		a.SetClient(c)
		return nil
	})
}
