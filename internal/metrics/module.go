package metrics

import (
	"context"

	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/observability"
)

// ModuleName is the name under which the metrics module registers.
const ModuleName = "metrics"

// Module returns the speed module descriptor for the in-process metric
// recorder.
func Module() core.Module {
	return core.Module{
		Name: ModuleName,
		Requires: []core.Requirement{
			{Token: (*observability.MeterProvider)(nil), Optional: true},
		},
		Provides: []core.Provision{
			{Token: (*Recorder)(nil)},
			{Token: (*Reader)(nil)},
		},
		New: func(_ context.Context, reg *core.Registry) (any, error) {
			var mp observability.MeterProvider
			if v, err := reg.Resolve((*observability.MeterProvider)(nil)); err == nil {
				if provider, ok := v.(observability.MeterProvider); ok {
					mp = provider
				}
			}
			rec, _ := NewWithMeterProvider(mp)
			return rec, nil
		},
	}
}

func init() {
	core.ProcessRegistry.Register(Module())
}
