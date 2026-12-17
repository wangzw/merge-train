package observe

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	nethttp "net/http"
	"sort"
	"time"

	"go.opentelemetry.io/otel/trace"

	speedhttp "github.com/vislake/speed/pkg/http"
	speedlog "github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/observability"

	"github.com/wangzw/merge-train/internal/problem"
)

// requestLogger returns the module logger, which already binds module=observe, and adds the active
// span's trace attributes without inheriting the HTTP logger's module attribute.
func requestLogger(ctx context.Context, fallback *slog.Logger) *slog.Logger {
	logger := fallback
	if logger == nil {
		logger = speedlog.Default().With(speedlog.ModuleAttrKey, ModuleName)
	}
	if ctx != nil {
		if spanContext := trace.SpanFromContext(ctx).SpanContext(); spanContext.IsValid() {
			logger = logger.With(
				observability.TraceIDKey, spanContext.TraceID().String(),
				observability.SpanIDKey, spanContext.SpanID().String(),
			)
		}
	}
	return logger
}

const (
	fleetViewSchema = "merge-train.observe.fleet/v1"
	trainViewSchema = "merge-train.observe.train/v1"

	fleetPhaseUnknown = "unknown"
)

type viewsService struct {
	train  trainReader
	logger *slog.Logger
	now    func() time.Time
}

func newViewsService(train trainReader, logger *slog.Logger, now func() time.Time) *viewsService {
	if now == nil {
		now = time.Now
	}
	return &viewsService{train: train, logger: logger, now: now}
}

func projectTrainView(status trainStatus, now time.Time) TrainView {
	segments := make([]SegmentView, 0, len(status.Segments))
	for index, segment := range status.Segments {
		age := int64(now.Sub(segment.AcceptedAt) / time.Second)
		if age < 0 {
			age = 0
		}
		segments = append(segments, SegmentView{
			ID:          segment.SegmentID,
			Position:    index + 1,
			Kind:        segment.Kind,
			Branch:      segment.Branch,
			Base:        segment.Base,
			Head:        segment.Head,
			State:       segment.State,
			Phase:       segmentPhase(segment),
			Tag:         segment.Tag,
			RequestedBy: segment.RequestedBy,
			AcceptedAt:  segment.AcceptedAt,
			AgeSeconds:  age,
			Blocker: BlockerView{
				Reason: segment.BlockedBy,
				Detail: viewsRawOrNull(segment.BlockedDetail),
			},
			Failure: viewsRawOrNull(segment.Failure),
		})
	}
	return TrainView{
		Schema:     trainViewSchema,
		Target:     status.Target,
		Cursor:     status.Cursor,
		ObservedAt: status.ObservedAt,
		Head:       status.TargetHead,
		NextBase:   status.NextBase,
		Phase:      targetPhase(status),
		Segments:   segments,
		Breakage:   projectBreakage(status.Broken),
		Paused:     projectPaused(status.Paused),
		Resources:  projectResources(status.Resources),
	}
}

// trainViewETag hashes the JSON content of view with every age_seconds zeroed, because that field
// advances with call time while the snapshot the client already holds is unchanged.
func trainViewETag(view TrainView) string {
	content := view
	content.Segments = make([]SegmentView, len(view.Segments))
	for index, segment := range view.Segments {
		segment.AgeSeconds = 0
		content.Segments[index] = segment
	}
	encoded, _ := json.Marshal(content)
	digest := sha256.Sum256(encoded)
	return `W/"` + hex.EncodeToString(digest[:]) + `"`
}

func segmentPhase(segment trainSegment) string {
	switch segment.State {
	case "accepted":
		return "queued"
	case "checking":
		return "checking"
	case "failed":
		return "failed"
	case "passed":
		switch segment.BlockedBy {
		case "predecessor_not_landed":
			return "waiting"
		case "none":
			return "ready"
		default:
			return "blocked"
		}
	default:
		return "blocked"
	}
}

func targetPhase(status trainStatus) string {
	if status.Paused != nil {
		return "paused"
	}
	if status.Broken != nil {
		return "broken"
	}
	for _, segment := range status.Segments {
		if segment.State == "failed" {
			return "failed"
		}
	}
	if len(status.Segments) > 0 {
		return "running"
	}
	return "idle"
}

func projectBreakage(broken *trainBreakage) *BreakageView {
	if broken == nil {
		return nil
	}
	view := &BreakageView{
		Since:   broken.Since,
		Failing: viewsRawOrNull(broken.Failing),
	}
	if broken.LastPassed != "" {
		lastPassed := broken.LastPassed
		view.LastPassed = &lastPassed
	}
	return view
}

func projectPaused(paused *trainPaused) *PausedView {
	if paused == nil {
		return nil
	}
	return &PausedView{Since: paused.Since, Reason: paused.Reason}
}

func projectResources(resources map[string]trainResource) []ResourceView {
	views := make([]ResourceView, 0, len(resources))
	for pool, resource := range resources {
		view := ResourceView{
			Pool:      pool,
			Pending:   resource.Pending,
			Available: viewsCopyIntPtr(resource.Available),
		}
		if pool == "hosted" {
			view.Kind = "hosted"
			view.MaxConcurrentJobs = viewsCopyIntPtr(resource.MaxConcurrentJobs)
			view.InProgress = resource.InProgress
		} else {
			view.Kind = "self-hosted"
			view.Online = resource.Online
			view.Busy = resource.Busy
		}
		views = append(views, view)
	}
	sort.Slice(views, func(i, j int) bool {
		if views[i].Kind != views[j].Kind {
			return views[i].Kind < views[j].Kind
		}
		return views[i].Pool < views[j].Pool
	})
	return views
}

func viewsRawOrNull(raw json.RawMessage) json.RawMessage {
	if len(raw) == 0 {
		return nil
	}
	return raw
}

func viewsCopyIntPtr(value *int) *int {
	if value == nil {
		return nil
	}
	copied := *value
	return &copied
}

func (s *viewsService) handleTrains(ctx context.Context, in TrainsRequest, meta *speedhttp.Meta) (speedhttp.Reply, error) {
	if err := negotiateObserveAccept(in.Accept); err != nil {
		return nil, err
	}
	cfg, perr, err := s.train.Config(ctx)
	if perr != nil {
		return nil, perr
	}
	if err != nil {
		s.logTrainReadFailed(ctx, "observe.trains", "", err)
		return nil, viewsDependencyFailure(err)
	}
	targets := make([]trainConfigTarget, len(cfg.Targets))
	copy(targets, cfg.Targets)
	sort.SliceStable(targets, func(i, j int) bool {
		return targets[i].Name < targets[j].Name
	})

	entries := make([]FleetEntry, 0, len(targets))
	succeeded := 0
	for _, target := range targets {
		status, perr, err := s.train.Status(ctx, target.Name)
		if perr != nil {
			entries = append(entries, unknownFleetEntry(target))
			continue
		}
		if err != nil {
			s.logTrainReadFailed(ctx, "observe.trains", target.Name, err)
			if errors.Is(err, errInvalidTrainEndpoint) {
				return nil, viewsRuntimeConfigFailure(err)
			}
			entries = append(entries, unknownFleetEntry(target))
			continue
		}
		succeeded++
		entries = append(entries, fleetEntryFromStatus(target, status))
	}
	if len(targets) > 0 && succeeded == 0 {
		return nil, errDependencyUnavailable("train dependency is unavailable", nil)
	}
	return speedhttp.JSONReply(nethttp.StatusOK, FleetView{
		Schema:  fleetViewSchema,
		Targets: entries,
	}), nil
}

func (s *viewsService) handleTrain(ctx context.Context, in TrainRequest, meta *speedhttp.Meta) (speedhttp.Reply, error) {
	if err := negotiateObserveAccept(in.Accept); err != nil {
		return nil, err
	}
	target := decodeTargetPath(in.Target)
	status, perr, err := s.train.Status(ctx, target)
	if perr != nil {
		return nil, perr
	}
	if err != nil {
		s.logTrainReadFailed(ctx, "observe.train", target, err)
		return nil, viewsDependencyFailure(err)
	}
	view := projectTrainView(status, s.now())
	etag := trainViewETag(view)
	if etagMatches(in.IfNoneMatch, etag) {
		reply := speedhttp.EmptyReply(nethttp.StatusNotModified)
		return withObserveTrainHeaders(reply, etag, view.Cursor), nil
	}
	reply := speedhttp.JSONReply(nethttp.StatusOK, view)
	return withObserveTrainHeaders(reply, etag, view.Cursor), nil
}

func (s *viewsService) logTrainReadFailed(ctx context.Context, operation, target string, err error) {
	if err == nil {
		return
	}
	requestLogger(ctx, s.logger).Error(
		"observe.train_read_failed",
		"operation", operation,
		"target", target,
		"cause", causeText(err),
	)
}

func viewsDependencyFailure(err error) *problem.Error {
	if errors.Is(err, errInvalidTrainEndpoint) {
		return viewsRuntimeConfigFailure(err)
	}
	return errDependencyUnavailable("train dependency is unavailable", nil)
}

func viewsRuntimeConfigFailure(err error) *problem.Error {
	return errRuntimeConfig(runtimeConfigDetail("", err))
}

func unknownFleetEntry(target trainConfigTarget) FleetEntry {
	return FleetEntry{
		Target: target.Name,
		Source: target.Source,
		Phase:  fleetPhaseUnknown,
	}
}

func fleetEntryFromStatus(target trainConfigTarget, status trainStatus) FleetEntry {
	failedSegments := 0
	for _, segment := range status.Segments {
		if segment.State == "failed" {
			failedSegments++
		}
	}
	return FleetEntry{
		Target:         target.Name,
		Source:         target.Source,
		Phase:          targetPhase(status),
		Cursor:         status.Cursor,
		Head:           status.TargetHead,
		NextBase:       status.NextBase,
		OpenSegments:   len(status.Segments),
		FailedSegments: failedSegments,
		Broken:         status.Broken != nil,
		Paused:         status.Paused != nil,
		ObservedAt:     status.ObservedAt,
	}
}
