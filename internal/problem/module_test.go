package problem_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"

	"github.com/vislake/speed/pkg/core"
	speedhttp "github.com/vislake/speed/pkg/http"
	"github.com/wangzw/merge-train/internal/problem"
)

// TestModuleDescriptor checks the module name and its single non-exclusive ErrorResponder provision.
func TestModuleDescriptor(t *testing.T) {
	if problem.ModuleName != "problem" {
		t.Errorf("ModuleName = %q, want %q", problem.ModuleName, "problem")
	}
	module := problem.Module()
	if module.Name != problem.ModuleName {
		t.Errorf("Module().Name = %q, want %q", module.Name, problem.ModuleName)
	}
	if len(module.Provides) != 1 {
		t.Fatalf("Module().Provides has %d entries, want 1", len(module.Provides))
	}
	provision := module.Provides[0]
	if reflect.TypeOf(provision.Token) != reflect.TypeOf((*speedhttp.ErrorResponder)(nil)) {
		t.Errorf("Provides token type = %T, want *http.ErrorResponder", provision.Token)
	}
	if !reflect.ValueOf(provision.Token).IsNil() {
		t.Errorf("Provides token = %v, want a typed nil pointer token", provision.Token)
	}
	if provision.Exclusive {
		t.Error("Provides token is exclusive, want non-exclusive")
	}
}

// TestModuleNewResolvesResponder checks that a core.New registry drives Module to New and resolves a working Responder.
func TestModuleNewResolvesResponder(t *testing.T) {
	reg := core.New()
	reg.Register(problem.Module())

	driven := false
	err := reg.Drive(context.Background(), core.Drive{
		Depth:        core.StageNew,
		Participants: []string{problem.ModuleName},
		Action: func(_ context.Context, reg *core.Registry) error {
			driven = true
			responder, err := core.Resolve[speedhttp.ErrorResponder](reg)
			if err != nil {
				return fmt.Errorf("resolving ErrorResponder: %w", err)
			}
			value, ok := responder.(problem.Responder)
			if !ok {
				return fmt.Errorf("resolved instance is %T, want problem.Responder", responder)
			}
			if value != (problem.Responder{}) {
				return fmt.Errorf("resolved instance is %+v, want zero Responder", value)
			}
			recorder := httptest.NewRecorder()
			value.RespondError(recorder, httptest.NewRequest(http.MethodGet, "/things", nil), speedhttp.Problem{Status: http.StatusNotFound})
			if recorder.Code != http.StatusNotFound {
				return fmt.Errorf("resolved responder wrote status %d, want %d", recorder.Code, http.StatusNotFound)
			}
			return nil
		},
	})
	if err != nil {
		t.Fatalf("drive failed: %v", err)
	}
	if !driven {
		t.Fatal("drive did not reach Action")
	}
}

// TestModuleIsRegisteredInProcessRegistry checks that the package init registration is found under ModuleName.
func TestModuleIsRegisteredInProcessRegistry(t *testing.T) {
	registered, ok := core.ProcessRegistry.Lookup(problem.ModuleName)
	if !ok {
		t.Fatalf("core.ProcessRegistry.Lookup(%q) found no module", problem.ModuleName)
	}
	if registered.Name != problem.ModuleName {
		t.Errorf("registered module name = %q, want %q", registered.Name, problem.ModuleName)
	}
	if len(registered.Provides) != 1 || !reflect.DeepEqual(registered.Provides, problem.Module().Provides) {
		t.Errorf("registered module provides %+v, want %+v", registered.Provides, problem.Module().Provides)
	}
}
