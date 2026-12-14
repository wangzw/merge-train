package host

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/vislake/speed/pkg/core"
	sqlite "github.com/vislake/speed/pkg/db/sqlite"
	speedhttp "github.com/vislake/speed/pkg/http"
	speedlog "github.com/vislake/speed/pkg/log"
	speedmcp "github.com/vislake/speed/pkg/mcp"
	"github.com/vislake/speed/pkg/observability/otel"
	"github.com/vislake/speed/pkg/observability/otlp"
	"github.com/vislake/speed/pkg/observability/stdout"
	"github.com/vislake/speed/pkg/ops"

	"github.com/wangzw/merge-train/internal/metrics"
	"github.com/wangzw/merge-train/internal/observe"
	"github.com/wangzw/merge-train/internal/problem"
	"github.com/wangzw/merge-train/internal/train"
	"github.com/wangzw/merge-train/internal/version"
)

type noopMetrics struct {
	metrics.Recorder
	metrics.Reader
}

func supplyServeMetrics(registry *core.Registry, snapshot configSnapshot) {
	if snapshot.ObserveMetrics {
		return
	}
	recorder, reader := metrics.NewNoop()
	registry.Supply(noopMetrics{Recorder: recorder, Reader: reader}, metrics.ModuleName)
}

func serveParticipants(snapshot configSnapshot) []string {
	participants := []string{
		speedlog.ModuleName,
		sqlite.ModuleName,
		problem.ModuleName,
		speedhttp.ModuleName,
		ops.ModuleName,
		speedmcp.ModuleName,
		train.ModuleName,
		observe.ModuleName,
	}
	if snapshot.Observability.OTel {
		participants = append(participants, otel.ModuleName)
	}
	if snapshot.Observability.OTLP {
		participants = append(participants, otlp.ModuleName)
	}
	if snapshot.Observability.Stdout {
		participants = append(participants, stdout.ModuleName)
	}
	if snapshot.ObserveMetrics {
		participants = append(participants, metrics.ModuleName)
	}
	return participants
}

func serveAction(ctx context.Context, paths runtimePaths, snapshot configSnapshot, fingerprint string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	stored, exists, err := readFingerprint(paths.Fingerprint)
	if err != nil {
		return fmt.Errorf("reading schema fingerprint: %w", err)
	}
	if !exists || stored != fingerprint {
		if err := writeFingerprint(paths.Fingerprint, fingerprint); err != nil {
			return fmt.Errorf("writing schema fingerprint: %w", err)
		}
	}
	record := runtimeRecord{
		PID:       os.Getpid(),
		Project:   paths.Root,
		Address:   snapshot.ListenAddress,
		MCPURL:    snapshot.MCPURL,
		StartedAt: time.Now().UTC().Format(time.RFC3339),
		Version:   version.Version,
	}
	if err := writeRuntimeRecord(paths, record); err != nil {
		return err
	}
	<-ctx.Done()
	return nil
}
