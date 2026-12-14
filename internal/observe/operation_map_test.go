package observe

import (
	"testing"

	"github.com/vislake/speed/pkg/core"
	speedhttp "github.com/vislake/speed/pkg/http"
)

type declaredOp struct {
	desc speedhttp.OperationDescriptor
}

func (d declaredOp) Descriptor() speedhttp.OperationDescriptor {
	return d.desc
}

func opDescriptor(id, method, path string) declaredOp {
	return declaredOp{desc: speedhttp.OperationDescriptor{ID: id, Method: method, Path: path}}
}

// TestOperationMapAbsolutePaths checks operation map resolves spec prefixes and versions to absolute routes.
func TestOperationMapAbsolutePaths(t *testing.T) {
	ops := []core.Resource[speedhttp.Operations]{
		{
			Module: "observe",
			Value: speedhttp.Operations{
				opDescriptor("observe.trains", "GET", "/observe/trains"),
				opDescriptor("observe.train", "GET", "/observe/trains/:target"),
				opDescriptor("observe.changes", "GET", "/observe/trains/:target/changes"),
				opDescriptor("observe.report", "GET", "/observe/report"),
				opDescriptor("observe.metrics", "GET", "/observe/metrics"),
			},
		},
		{
			Module: "train",
			Value: speedhttp.Operations{
				opDescriptor("train.status", "GET", "/trains/:target/status"),
				opDescriptor("train.events", "GET", "/trains/{target}/events"),
				opDescriptor("train.report", "GET", "/trains/:target/report"),
				opDescriptor("train.config", "GET", "/trains/config"),
				opDescriptor("train.watch", "GET", "/trains/:target/watch"),
			},
		},
	}
	specs := []core.Resource[speedhttp.Spec]{
		{Module: "observe", Value: speedhttp.Spec{Endpoint: "api", Prefix: "api", Version: "v1"}},
		{Module: "train", Value: speedhttp.Spec{Endpoint: "api", Prefix: "api", Version: "v1"}},
	}
	routes := buildOperationMap(ops, specs)

	want := map[routeKey]string{
		{"GET", "/api/v1/observe/trains"}:                 "observe.trains",
		{"GET", "/api/v1/observe/trains/:target"}:         "observe.train",
		{"GET", "/api/v1/observe/trains/:target/changes"}: "observe.changes",
		{"GET", "/api/v1/observe/report"}:                 "observe.report",
		{"GET", "/api/v1/observe/metrics"}:                "observe.metrics",
		{"GET", "/api/v1/trains/:target/status"}:          "train.status",
		{"GET", "/api/v1/trains/:target/events"}:          "train.events",
		{"GET", "/api/v1/trains/:target/report"}:          "train.report",
		{"GET", "/api/v1/trains/config"}:                  "train.config",
	}
	if len(routes) != len(want) {
		t.Errorf("len(routes) = %d, want %d; routes=%v", len(routes), len(want), routes)
	}
	for key, id := range want {
		if got, ok := routes[key]; !ok || got != id {
			t.Errorf("routes[%+v] = %q, %v; want %q", key, got, ok, id)
		}
	}
	if _, ok := routes[routeKey{"GET", "/api/v1/trains/:target/watch"}]; ok {
		t.Errorf("train.watch must be skipped from the operation map")
	}
	if _, ok := routes[routeKey{"GET", "/api/v1/trains/{target}/events"}]; ok {
		t.Errorf("brace-style route was not normalized to gin colon form")
	}
}

// TestOperationMapDistinguishesMethods checks method and route pairs map independently.
func TestOperationMapDistinguishesMethods(t *testing.T) {
	ops := []core.Resource[speedhttp.Operations]{
		{
			Module: "train",
			Value: speedhttp.Operations{
				opDescriptor("train.get", "get", "/items/:id"),
				opDescriptor("train.submit", "POST", "/items/:id"),
				opDescriptor("train.cancel", "DELETE", "/items/:id"),
			},
		},
	}
	specs := []core.Resource[speedhttp.Spec]{
		{Module: "train", Value: speedhttp.Spec{Endpoint: "api", Prefix: "api", Version: "v1"}},
	}
	routes := buildOperationMap(ops, specs)
	tests := []struct {
		key  routeKey
		want string
	}{
		{routeKey{"GET", "/api/v1/items/:id"}, "train.get"},
		{routeKey{"POST", "/api/v1/items/:id"}, "train.submit"},
		{routeKey{"DELETE", "/api/v1/items/:id"}, "train.cancel"},
	}
	for _, tt := range tests {
		if got := routes[tt.key]; got != tt.want {
			t.Errorf("routes[%+v] = %q, want %q", tt.key, got, tt.want)
		}
	}
	if len(routes) != len(tests) {
		t.Errorf("len(routes) = %d, want %d", len(routes), len(tests))
	}
}

// TestOperationMapSkipsUnmatchedAndInvalid checks watch and incomplete declarations are skipped.
func TestOperationMapSkipsUnmatchedAndInvalid(t *testing.T) {
	ops := []core.Resource[speedhttp.Operations]{
		{
			Module: "orphan",
			Value: speedhttp.Operations{
				opDescriptor("orphan.thing", "GET", "/thing"),
			},
		},
		{
			Module: "observe",
			Value: speedhttp.Operations{
				nil,
				opDescriptor("", "GET", "/empty-id"),
				opDescriptor("observe.no-path", "GET", ""),
				opDescriptor("observe.no-method", "", "/no-method"),
				opDescriptor("observe.ok", "GET", "/ok"),
				opDescriptor("observe.watch", "GET", "/watch"),
			},
		},
	}
	specs := []core.Resource[speedhttp.Spec]{
		{Module: "observe", Value: speedhttp.Spec{Endpoint: "api", Prefix: "api", Version: "v1"}},
	}
	routes := buildOperationMap(ops, specs)
	if len(routes) != 2 {
		t.Fatalf("len(routes) = %d, want 2; routes=%v", len(routes), routes)
	}
	if got := routes[routeKey{"GET", "/api/v1/ok"}]; got != "observe.ok" {
		t.Errorf("observe.ok route = %q", got)
	}
	if got := routes[routeKey{"GET", "/api/v1/watch"}]; got != "observe.watch" {
		t.Errorf("non-train watch route should remain mapped, got %q", got)
	}
}

// TestOperationMapUsesSpecScopeAndVersion checks matched specs resolve scope and version prefixes.
func TestOperationMapUsesSpecScopeAndVersion(t *testing.T) {
	ops := []core.Resource[speedhttp.Operations]{
		{
			Module: "tenancy",
			Value: speedhttp.Operations{
				opDescriptor("tenancy.members", "GET", "/{tenant}/members"),
			},
		},
	}
	specs := []core.Resource[speedhttp.Spec]{
		{
			Module: "tenancy",
			Value: speedhttp.Spec{
				Endpoint: "api",
				Prefix:   "internal/api",
				Version:  "v2",
				Scope:    speedhttp.ScopeTenants,
			},
		},
	}
	routes := buildOperationMap(ops, specs)
	key := routeKey{"GET", "/internal/api/v2/tenants/:tenant/members"}
	if got := routes[key]; got != "tenancy.members" {
		t.Errorf("routes[%+v] = %q, want tenancy.members; routes=%v", key, got, routes)
	}
}

// TestOperationMapEmpty checks empty resources produce an empty map.
func TestOperationMapEmpty(t *testing.T) {
	routes := buildOperationMap(nil, nil)
	if routes == nil {
		t.Fatalf("buildOperationMap(nil, nil) = nil, want empty map")
	}
	if len(routes) != 0 {
		t.Errorf("len(routes) = %d, want 0", len(routes))
	}
}

// TestOperationMapUnnamedModuleFallback checks unnamed module resources bind to fallback specs.
func TestOperationMapUnnamedModuleFallback(t *testing.T) {
	ops := []core.Resource[speedhttp.Operations]{
		{Value: speedhttp.Operations{opDescriptor("plain", "GET", "/plain")}},
	}
	specs := []core.Resource[speedhttp.Spec]{
		{Value: speedhttp.Spec{Endpoint: "api", Prefix: "api", Version: "v1"}},
	}
	routes := buildOperationMap(ops, specs)
	if got := routes[routeKey{"GET", "/api/v1/plain"}]; got != "plain" {
		t.Errorf("routes = %v, want plain mapped", routes)
	}
}
