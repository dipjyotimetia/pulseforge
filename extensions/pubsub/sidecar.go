package pubsub

import (
	"context"

	"github.com/dipjyotimetia/typhon/extensions/sidecar"
	"github.com/dipjyotimetia/typhon/pkg/adaptersdk"
)

// NewHandler serves the adapter as a sidecar. Prepare reads the plan's
// adapter options (see FromConfig). Without the project option a lab run
// uses the in-memory broker and any other run is refused, and the API host
// must be on the run's allowlist.
func NewHandler() adaptersdk.Handler {
	a := New()
	return sidecar.Handler(a, func(_ context.Context, config, secrets map[string]string) error {
		b, err := FromConfig(config, secrets)
		if err != nil {
			return err
		}
		if b == nil {
			if err := sidecar.NeedBackend(config, "pubsub", "project"); err != nil {
				return err
			}
			a.SetBroker(nil)
			return nil
		}
		if err := sidecar.CheckHost(config, "pubsub", b.Host()); err != nil {
			return err
		}
		a.SetBackend(b)
		return nil
	})
}
