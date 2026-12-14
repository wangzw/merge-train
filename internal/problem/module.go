package problem

import (
	"context"

	"github.com/vislake/speed/pkg/core"
	speedhttp "github.com/vislake/speed/pkg/http"
)

// ModuleName is the module name in the speed registry.
const ModuleName = "problem"

func init() { core.ProcessRegistry.Register(Module()) }

// Module returns the problem module descriptor providing the HTTP error responder.
func Module() core.Module {
	return core.Module{
		Name: ModuleName,
		Provides: []core.Provision{
			{Token: (*speedhttp.ErrorResponder)(nil)},
		},
		New: func(context.Context, *core.Registry) (any, error) {
			return Responder{}, nil
		},
	}
}
