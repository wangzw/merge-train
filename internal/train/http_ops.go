package train

import (
	"context"
	"strings"
)

func decodeTargetPath(raw string) string {
	return strings.ReplaceAll(raw, "~", "/")
}

type httpOperations struct {
	svc *Service
}

func (o httpOperations) status(ctx context.Context, in StatusRequest) (StatusResponse, error) {
	in.Target = decodeTargetPath(in.Target)
	return o.svc.Status(ctx, in)
}

func (o httpOperations) submit(ctx context.Context, in SubmitRequest) (SubmitResponse, error) {
	return o.svc.Submit(ctx, in)
}

func (o httpOperations) cancel(ctx context.Context, in CancelRequest) (CancelResponse, error) {
	return o.svc.Cancel(ctx, in)
}

func (o httpOperations) retry(ctx context.Context, in RetryRequest) (RetryResponse, error) {
	return o.svc.Retry(ctx, in)
}

func (o httpOperations) accept(ctx context.Context, in AcceptRequest) (AcceptResponse, error) {
	return o.svc.Accept(ctx, in)
}

func (o httpOperations) events(ctx context.Context, in EventsRequest) (EventsResponse, error) {
	in.Target = decodeTargetPath(in.Target)
	return o.svc.Events(ctx, in)
}

func (o httpOperations) report(ctx context.Context, in ReportRequest) (ReportResponse, error) {
	in.Target = decodeTargetPath(in.Target)
	return o.svc.Report(ctx, in)
}

func (o httpOperations) sync(ctx context.Context, in SyncRequest) (SyncResponse, error) {
	in.Target = decodeTargetPath(in.Target)
	return o.svc.Sync(ctx, in)
}

func (o httpOperations) pause(ctx context.Context, in PauseRequest) (PauseResponse, error) {
	in.Target = decodeTargetPath(in.Target)
	return o.svc.Pause(ctx, in)
}

func (o httpOperations) resume(ctx context.Context, in ResumeRequest) (ResumeResponse, error) {
	in.Target = decodeTargetPath(in.Target)
	return o.svc.Resume(ctx, in)
}

func (o httpOperations) config(ctx context.Context, _ struct{}) (ConfigResponse, error) {
	return o.svc.Config(ctx)
}
