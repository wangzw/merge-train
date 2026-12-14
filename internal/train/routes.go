package train

import (
	"context"
	"strings"

	speedhttp "github.com/vislake/speed/pkg/http"
)

func decodeTargetPath(raw string) string {
	return strings.ReplaceAll(raw, "~", "/")
}

func registerOperation[In, Out any](
	ep speedhttp.Endpoint,
	spec speedhttp.Spec,
	op speedhttp.Operation[In, Out],
	handle func(context.Context, In) (Out, error),
) {
	ep.Route(op.Method, spec.ResolvePath(op.Path), op.Handle(handle))
}

func registerRoutes(ep speedhttp.Endpoint, spec speedhttp.Spec, svc *Service) {
	registerOperation(ep, spec, trainStatusOperation, func(ctx context.Context, in StatusRequest) (StatusResponse, error) {
		in.Target = decodeTargetPath(in.Target)
		return svc.Status(ctx, in)
	})
	registerOperation(ep, spec, trainSubmitOperation, func(ctx context.Context, in SubmitRequest) (SubmitResponse, error) {
		return svc.Submit(ctx, in)
	})
	registerOperation(ep, spec, trainCancelOperation, func(ctx context.Context, in CancelRequest) (CancelResponse, error) {
		return svc.Cancel(ctx, in)
	})
	registerOperation(ep, spec, trainEventsOperation, func(ctx context.Context, in EventsRequest) (EventsResponse, error) {
		in.Target = decodeTargetPath(in.Target)
		return svc.Events(ctx, in)
	})
	ep.Route(trainWatchOperation.Method, spec.ResolvePath(trainWatchOperation.Path), newWatchHandler(svc))
	registerOperation(ep, spec, trainPauseOperation, func(ctx context.Context, in PauseRequest) (PauseResponse, error) {
		in.Target = decodeTargetPath(in.Target)
		return svc.Pause(ctx, in)
	})
	registerOperation(ep, spec, trainResumeOperation, func(ctx context.Context, in ResumeRequest) (ResumeResponse, error) {
		in.Target = decodeTargetPath(in.Target)
		return svc.Resume(ctx, in)
	})
	registerOperation(ep, spec, trainConfigOperation, func(ctx context.Context, _ struct{}) (ConfigResponse, error) {
		return svc.Config(ctx)
	})
}
