package observe

import (
	"strings"

	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/http"
)

type routeKey struct {
	Method string
	Route  string
}

func buildOperationMap(ops []core.Resource[http.Operations], specs []core.Resource[http.Spec]) map[routeKey]string {
	routes := make(map[routeKey]string)
	specsByModule := make(map[string][]http.Spec, len(specs))
	for _, resource := range specs {
		specsByModule[resource.Module] = append(specsByModule[resource.Module], resource.Value)
	}
	for index, resource := range ops {
		spec, ok := operationSpecFor(resource.Module, index, specsByModule, specs)
		if !ok {
			continue
		}
		for _, declared := range resource.Value {
			if declared == nil {
				continue
			}
			descriptor := declared.Descriptor()
			if descriptor.ID == "" || descriptor.Method == "" || descriptor.Path == "" || descriptor.ID == "train.watch" {
				continue
			}
			route := normalizeRoutePattern(spec.ResolvePath(descriptor.Path))
			routes[routeKey{
				Method: strings.ToUpper(descriptor.Method),
				Route:  route,
			}] = descriptor.ID
		}
	}
	return routes
}

func operationSpecFor(module string, index int, byModule map[string][]http.Spec, all []core.Resource[http.Spec]) (http.Spec, bool) {
	candidates := byModule[module]
	switch len(candidates) {
	case 1:
		return candidates[0], true
	case 0:
		if module != "" {
			return http.Spec{}, false
		}
		if len(all) == 1 {
			return all[0].Value, true
		}
		if index < len(all) && all[index].Module == "" {
			return all[index].Value, true
		}
		return http.Spec{}, false
	default:
		if module == "" && index < len(candidates) {
			return candidates[index], true
		}
		return candidates[0], true
	}
}

func normalizeRoutePattern(path string) string {
	segments := strings.Split(path, "/")
	for i, segment := range segments {
		if len(segment) >= 2 && segment[0] == '{' && segment[len(segment)-1] == '}' {
			segments[i] = ":" + segment[1:len(segment)-1]
		}
	}
	return strings.Join(segments, "/")
}
