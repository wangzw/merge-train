package train

import (
	"context"

	speedhttp "github.com/vislake/speed/pkg/http"
)

func registerOperation[In, Out any](
	ep speedhttp.Endpoint,
	spec speedhttp.Spec,
	op speedhttp.Operation[In, Out],
	handle func(context.Context, In) (Out, error),
) {
	ep.Route(op.Method, spec.ResolvePath(op.Path), op.Handle(handle))
}

func registerRoutes(ep speedhttp.Endpoint, spec speedhttp.Spec, svc *Service) {
	ops := httpOperations{svc: svc}
	registerOperation(ep, spec, trainStatusOperation, ops.status)
	registerOperation(ep, spec, trainSubmitOperation, ops.submit)
	registerOperation(ep, spec, trainCancelOperation, ops.cancel)
	registerOperation(ep, spec, trainRetryOperation, ops.retry)
	registerOperation(ep, spec, trainAcceptOperation, ops.accept)
	registerOperation(ep, spec, trainEventsOperation, ops.events)
	ep.Route(trainWatchOperation.Method, spec.ResolvePath(trainWatchOperation.Path), newWatchHandler(svc))
	registerOperation(ep, spec, trainReportOperation, ops.report)
	registerOperation(ep, spec, trainSyncOperation, ops.sync)
	registerOperation(ep, spec, trainPauseOperation, ops.pause)
	registerOperation(ep, spec, trainResumeOperation, ops.resume)
	registerOperation(ep, spec, trainConfigOperation, ops.config)
}
