package modcontract_test

import (
	"context"
	"slices"
	"testing"

	"github.com/vislake/speed/pkg/core"

	"github.com/wangzw/merge-train/internal/modcontract"
)

// TestTrainReadyAcceptsAnyValue checks at compile time that any value satisfies TrainReady.
func TestTrainReadyAcceptsAnyValue(_ *testing.T) {
	var _ modcontract.TrainReady = struct{}{}
	var _ modcontract.TrainReady = 0
	var _ modcontract.TrainReady = ""
	var _ modcontract.TrainReady = (*int)(nil)
	var _ modcontract.TrainReady = []byte(nil)
	var _ modcontract.TrainReady = any(nil)
}

type orderLog struct {
	steps []string
}

func (l *orderLog) add(step string) {
	l.steps = append(l.steps, step)
}

func recordingModule(l *orderLog, name string, requires []core.Requirement, provides []core.Provision) core.Module {
	return core.Module{
		Name:     name,
		Requires: requires,
		Provides: provides,
		New: func(context.Context, *core.Registry) (any, error) {
			l.add("new " + name)
			return struct{}{}, nil
		},
		Stop: func(context.Context, *core.Registry, any) error {
			l.add("stop " + name)
			return nil
		},
		Close: func(context.Context, *core.Registry, any) error {
			l.add("close " + name)
			return nil
		},
	}
}

func driveToNewAndClose(t *testing.T, l *orderLog, modules ...core.Module) {
	t.Helper()
	reg := core.New()
	names := make([]string, 0, len(modules))
	for _, m := range modules {
		reg.Register(m)
		names = append(names, m.Name)
	}
	if err := reg.Drive(t.Context(), core.Drive{
		Depth:        core.StageNew,
		Participants: names,
	}); err != nil {
		t.Fatalf("Drive returned %v, want nil", err)
	}
}

// TestTrainReadyOrdersTrainBeforeObserve checks that requiring TrainReady constructs train before
// observe and shuts observe down before train.
func TestTrainReadyOrdersTrainBeforeObserve(t *testing.T) {
	l := &orderLog{}
	driveToNewAndClose(t, l,
		recordingModule(l, "observe",
			[]core.Requirement{{Token: (*modcontract.TrainReady)(nil)}}, nil),
		recordingModule(l, "train",
			nil, []core.Provision{{Token: (*modcontract.TrainReady)(nil)}}),
	)
	want := []string{
		"new train",
		"new observe",
		"stop observe",
		"stop train",
		"close observe",
		"close train",
	}
	if got := l.steps; !slices.Equal(got, want) {
		t.Fatalf("module lifecycle ran %v, want %v", got, want)
	}
}

// TestModuleOrderWithoutTrainReadyFallsBackToNameOrder checks that without the dependency, name
// order constructs observe before train, proving the marker changes the order.
func TestModuleOrderWithoutTrainReadyFallsBackToNameOrder(t *testing.T) {
	l := &orderLog{}
	driveToNewAndClose(t, l,
		recordingModule(l, "train", nil, nil),
		recordingModule(l, "observe", nil, nil),
	)
	want := []string{
		"new observe",
		"new train",
		"stop train",
		"stop observe",
		"close train",
		"close observe",
	}
	if got := l.steps; !slices.Equal(got, want) {
		t.Fatalf("module lifecycle ran %v, want %v", got, want)
	}
}
