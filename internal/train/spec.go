package train

import (
	_ "embed"
	"net/http"

	speedhttp "github.com/vislake/speed/pkg/http"

	"github.com/wangzw/merge-train/internal/problem"
)

//go:embed openapi/train.json
var trainOpenAPIDocument []byte

var trainSpec = speedhttp.Spec{
	Endpoint: "api",
	Prefix:   "api",
	Version:  "v1",
	Document: trainOpenAPIDocument,
}

const (
	trainOpenAPITitle = "merge-train"

	pathStatus = "/trains/:target/status"
	pathSubmit = "/trains/submit"
	pathCancel = "/trains/segments/:id/cancel"
	pathRetry  = "/trains/segments/:id/retry"
	pathAccept = "/trains/segments/:id/accept"
	pathEvents = "/trains/:target/events"
	pathWatch  = "/trains/:target/watch"
	pathReport = "/trains/:target/report"
	pathSync   = "/trains/:target/sync"
	pathPause  = "/trains/:target/pause"
	pathResume = "/trains/:target/resume"
	pathConfig = "/trains/config"

	problemTypeInvalidRequest = "urn:merge-train:invalid-request"
)

func boolPtr(value bool) *bool { return &value }

func trainTool(readOnly, destructive, idempotent bool) speedhttp.OperationOption {
	return speedhttp.ExportTool(speedhttp.Tool{
		Servers:     []string{"train"},
		ReadOnly:    boolPtr(readOnly),
		Destructive: boolPtr(destructive),
		Idempotent:  boolPtr(idempotent),
	})
}

func jsonSuccess(description string) speedhttp.Response {
	return speedhttp.Response{
		Status:      http.StatusOK,
		Description: description,
		Body:        &speedhttp.Body{MediaType: "application/json"},
	}
}

func baseProblem(status int, description string) speedhttp.Response {
	return problem.Response(status, description, nil)
}

func invalidRequest(description string) speedhttp.Response {
	return problem.Response(http.StatusBadRequest, description, nil, problemTypeInvalidRequest)
}

func invalidRequestTarget(description string) speedhttp.Response {
	return problem.Response(http.StatusBadRequest, description, InvalidRequestErrorBody{}, problemTypeInvalidRequest)
}

func eventsInvalidRequest(description string) speedhttp.Response {
	return problem.Response(http.StatusBadRequest, description, EventsInvalidRequestErrorBody{}, problemTypeInvalidRequest)
}

func conflict(description string) speedhttp.Response {
	return problem.Response(http.StatusConflict, description, ConflictErrorBody{})
}

func cursorExpired(description string) speedhttp.Response {
	return problem.Response(http.StatusGone, description, CursorExpiredErrorBody{})
}

func jsonBody(description string) *speedhttp.RequestBody {
	return &speedhttp.RequestBody{
		MediaType:   "application/json",
		Description: description,
		Required:    true,
	}
}

func notFound(description string) speedhttp.Response {
	return baseProblem(http.StatusNotFound, description)
}

func githubError() speedhttp.Response {
	return baseProblem(http.StatusBadGateway, "GitHub is unreachable or rejected the credentials")
}

func rateLimited() speedhttp.Response {
	response := baseProblem(http.StatusServiceUnavailable, "GitHub rate limit is exhausted; retry after the reset")
	response.Headers = []speedhttp.Header{{
		Name:        "Retry-After",
		Description: "The number of seconds to wait before retrying after the GitHub rate limit resets",
	}}
	return response
}

func unsupportedMediaType() speedhttp.Response {
	return baseProblem(http.StatusUnsupportedMediaType, "The request Content-Type must be application/json")
}

func internalError() speedhttp.Response {
	return baseProblem(http.StatusInternalServerError, "An unexpected internal error occurred")
}

var (
	trainStatusOperation = speedhttp.NewOperation[StatusRequest, StatusResponse](
		"train.status",
		http.MethodGet,
		pathStatus,
		"Read a target status snapshot",
		"Returns the target head, next base, open segments with their blocked reasons, resources, breakage and pause state, observation time and event cursor. observed_at is the time the target head in the snapshot was last recorded from GitHub, updated by the periodic tick, sync or landing; submit validation also reads GitHub but does not update it. It is not the time of this query; it may be earlier than this call and earlier than accepted_at of a segment in the same response. New or invalid targets matching allowed-targets are registered by reading the remote target head from GitHub; existing valid targets read only the SQLite snapshot. Returns 400 invalid-request with target and allowed_targets when the target is not allowed, 404 not-found when the target or branch does not exist, 409 conflict with max_targets when the target limit is reached, 502 github-error or auth-error when GitHub fails, 503 rate-limited, or 500 for an unexpected internal error.",
		nil,
		[]speedhttp.Response{
			jsonSuccess("The target snapshot"),
			invalidRequestTarget("The target does not match allowed_targets, or the request is malformed"),
			notFound("The target or its remote branch does not exist"),
			conflict("The registered target limit max_targets has been reached"),
			internalError(),
			githubError(),
			rateLimited(),
		},
		speedhttp.Public(),
		trainTool(true, false, true),
	)

	trainSubmitOperation = speedhttp.NewOperation[SubmitRequest, SubmitResponse](
		"train.submit",
		http.MethodPost,
		pathSubmit,
		"Submit a merge segment to a target",
		"Validates and accepts a merge segment, writes the accepted segment, advances next_base and appends segment_accepted. Normal mode requires base to equal next_base; urgent mode inserts after an existing open segment head and voids the later segments through pending cancel_run and close_check_request actions. The service reads GitHub branch heads and the project git repository for validation; it does not wait for checks or landing. An identical open target, branch, head and mode is idempotent. A submission has a 60-second limit in total, covering target registration, GitHub reads, waiting for the fetch lock, git execution and the actor queue. If the limit expires before the write transaction starts, no segment is accepted: it returns 503 rate-limited with Retry-After while waiting for a GitHub rate limit, or 502 github-error otherwise. If the write transaction has already started, the service waits for it and returns its real result, so the total time may exceed 60 seconds; a transaction rolled back because the context ended returns 502. Git execution failure also returns 502 github-error. The service deletes a segment branch only when the segment lands. A rejected submission leaves its branch unregistered for the caller to delete, except that a response carrying branch_in_flight means an open segment uses the branch and it must not be deleted; a head mismatch, a missing branch or target, and an invalid branch prefix carry branch_in_flight when an open segment uses the branch. Canceled or voided segments also have their branches deleted by the caller. Returns 400 invalid-request, 404 not-found, 409 conflict with next_base, current_target_head, insert_points, actual_head, branch_in_flight, capacity or max_targets, 409 invalid-state when the target is paused or broken, or when an urgent insert after its insertion point would void a segment whose landing result is unknown (carrying landing_segment_id and instructions to sync, or to pause, wait about 45 seconds, sync, cancel the segment, resume and submit again), 502 github-error or auth-error, 503 rate-limited, or 500 for an unexpected internal error.",
		jsonBody("The segment to submit: target, branch, head, base, requested_by and optional tag or mode, with reason required for urgent mode."),
		[]speedhttp.Response{
			jsonSuccess("The accepted segment, or the existing segment on an idempotent match"),
			invalidRequestTarget("A field is missing or invalid, the branch prefix is wrong, or the target is not allowed; carries branch_in_flight when an open segment uses the branch"),
			notFound("The target or the segment branch does not exist remotely; carries branch_in_flight when an open segment uses the branch"),
			conflict("A conflict or invalid-state refusal: stale base, invalid insert point, non-linear history, branch in flight, capacity, max_targets, paused target, broken target, head mismatch carrying actual_head, or unknown landing result carrying landing_segment_id and instructions to sync or to pause and wait about 45 seconds"),
			unsupportedMediaType(),
			internalError(),
			githubError(),
			rateLimited(),
		},
		speedhttp.Public(),
		trainTool(false, true, true),
	)

	trainCancelOperation = speedhttp.NewOperation[CancelRequest, CancelResponse](
		"train.cancel",
		http.MethodPost,
		pathCancel,
		"Cancel a merge segment and supersede later segments",
		"Voids the identified open segment and every later open segment, rolls next_base back to the previous open segment head or the target head, appends one segment_voided event per segment, and queues pending cancel_run and close_check_request actions for affected checks. It does not delete segment branches: the service deletes a segment branch only when the segment lands, so the caller deletes the branch of a canceled or voided segment. Returns 400 invalid-request for malformed input, 404 not-found when the segment does not exist, 409 invalid-state when the segment has already landed or been voided, or when its landing result is unknown: in that case nothing is cancelled, the response carries landing_segment_id, call train.sync to have the landing checked then repeat the request, or call train.pause first so that it is not pushed again and its result is known after about 45 seconds; cancelling a later segment still succeeds, or 500 for an unexpected internal error.",
		jsonBody("The cancellation reason and the required requested_by identifier."),
		[]speedhttp.Response{
			jsonSuccess("The voided segments, the rolled-back next_base and the latest cursor"),
			invalidRequest("The reason or requested_by is missing, malformed or too long, or the segment id is not an integer"),
			notFound("The segment does not exist"),
			conflict("The segment has already landed or been voided, or its landing result is unknown; landing_segment_id is set in the unknown case, which explains how to sync or to pause and wait about 45 seconds"),
			unsupportedMediaType(),
			internalError(),
		},
		speedhttp.Public(),
		trainTool(false, true, false),
	)

	trainRetryOperation = speedhttp.NewOperation[RetryRequest, RetryResponse](
		"train.retry",
		http.MethodPost,
		pathRetry,
		"Retry failed checks of a failed merge segment",
		"Accepts a retry for a failed segment: moves it to checking, appends one segment_retry_requested event and queues rerun_failed_jobs pending actions for the affected workflow runs. GitHub rerun calls are performed asynchronously by the action executor. After the rerun passes, the segment moves to passed and lands as usual; train.accept is not needed. Returns 400 invalid-request for malformed input, 404 not-found when the segment does not exist, and 409 invalid-state when the segment is not failed, the target is paused, a normal segment runs under breakage, or the failure came only from commit statuses, or 500 for an unexpected internal error.",
		jsonBody("The required requested_by identifier."),
		[]speedhttp.Response{
			jsonSuccess("The segment state after accepting the retry and the latest cursor"),
			invalidRequest("The requested_by field is missing, malformed or too long, or the segment id is not an integer"),
			notFound("The segment does not exist"),
			baseProblem(http.StatusConflict, "The segment is not in a retryable state"),
			unsupportedMediaType(),
			internalError(),
		},
		speedhttp.Public(),
		trainTool(false, false, false),
	)

	trainAcceptOperation = speedhttp.NewOperation[AcceptRequest, AcceptResponse](
		"train.accept",
		http.MethodPost,
		pathAccept,
		"Accept a failed merge segment's failure",
		"Accepts the failure of a failed segment, moves it to passed, records the accepted failure and reason, and appends segment_passed with accepted_failure=true. It updates only SQLite and triggers no GitHub action or rerun. Use it only when the caller decides to land with this failure instead of requiring a passing run, for example a registered intermittent failure. Returns 400 invalid-request for malformed input, 404 not-found when the segment does not exist, 409 invalid-state when the segment is not failed, or 500 for an unexpected internal error.",
		jsonBody("The acceptance reason and the required requested_by identifier."),
		[]speedhttp.Response{
			jsonSuccess("The segment state after accepting the failure and the latest cursor"),
			invalidRequest("The requested_by or reason is missing, malformed or too long, or the segment id is not an integer"),
			notFound("The segment does not exist"),
			baseProblem(http.StatusConflict, "The segment is not in the failed state"),
			unsupportedMediaType(),
			internalError(),
		},
		speedhttp.Public(),
		trainTool(false, false, false),
	)

	trainEventsOperation = speedhttp.NewOperation[EventsRequest, EventsResponse](
		"train.events",
		http.MethodGet,
		pathEvents,
		"Read target events after a cursor",
		"Reads events after since in ascending id order, optionally long-polling up to wait seconds and stopping at until or the current latest cursor. The page is bounded by limit and a 512 KiB encoded byte budget and reports next_cursor and has_more. It reads only SQLite and performs no GitHub call. Returns 400 invalid-request with target and allowed_targets for a disallowed target or latest_cursor for an out-of-range since, 404 not-found when the target is not registered or is invalid, and 410 cursor-expired with oldest_supported_cursor and latest_cursor when events after since have been cleaned up, or 500 for an unexpected internal error.",
		nil,
		[]speedhttp.Response{
			jsonSuccess("The events page and continuation cursor"),
			eventsInvalidRequest("A parameter is out of range or malformed, the target is not allowed, or since is outside the cursor range"),
			notFound("The target is not registered or is invalid"),
			cursorExpired("Events after the requested since cursor have been cleaned up"),
			internalError(),
		},
		speedhttp.Public(),
		trainTool(true, false, true),
	)

	trainWatchOperation = speedhttp.NewReplyOperation[WatchRequest](
		"train.watch",
		http.MethodGet,
		pathWatch,
		"Stream target events as server-sent events",
		"Opens a text/event-stream response that first sends a ready frame and then pushes every event committed for the target in order. New or invalid targets matching allowed-targets are registered by reading the remote target head from GitHub; existing valid targets stream from SQLite without GitHub calls. The stream ends on client disconnect, overflow, target removal, or service drain. Returns 400 invalid-request with target and allowed_targets when the target is not allowed, 404 not-found when the target or branch does not exist, 409 conflict with max_targets when the target limit is reached, 502 github-error or auth-error, 503 rate-limited before the stream starts, or 500 for an unexpected internal error.",
		nil,
		[]speedhttp.Response{
			{
				Status:      http.StatusOK,
				Description: "A server-sent event stream of ready and event frames",
				Body:        &speedhttp.Body{MediaType: "text/event-stream"},
			},
			invalidRequestTarget("The target does not match allowed_targets"),
			notFound("The target or its remote branch does not exist"),
			conflict("The registered target limit max_targets has been reached"),
			internalError(),
			githubError(),
			rateLimited(),
		},
		speedhttp.Public(),
	)

	trainReportOperation = speedhttp.NewOperation[ReportRequest, ReportResponse](
		"train.report",
		http.MethodGet,
		pathReport,
		"Read target history and performance metrics",
		"Returns landed and voided segment history, check statistics, first-pass and landing rates, breakages, retry and urgent-insert counts, fixed report histograms and per-check job timings for the requested window. checks counts workflow runs that end after their segment is decided as well as while it is still in checking. It excludes runs the service itself stopped: runs with a cancel_run action that end with conclusion cancelled. A run still unfinished 24 hours after it started is no longer tracked. performance.jobs counts each check when it completes, so completed checks in a still-running workflow appear only in performance.jobs. The window defaults to the last 30 days; limit caps each list and has_more reports truncation while aggregates cover the full window. Reads only SQLite and performs no GitHub call. Returns 400 invalid-request for a disallowed target or invalid since or limit, 404 not-found when the target does not exist, and 500 for an unexpected internal error.",
		nil,
		[]speedhttp.Response{
			jsonSuccess("The target report for the window"),
			invalidRequestTarget("The target is not allowed, or since or limit is invalid"),
			notFound("The target does not exist"),
			internalError(),
		},
		speedhttp.Public(),
		trainTool(true, false, true),
	)

	trainSyncOperation = speedhttp.NewOperation[SyncRequest, SyncResponse](
		"train.sync",
		http.MethodPost,
		pathSync,
		"Run an immediate target reconciliation tick",
		"Triggers one complete target tick and waits for it for up to 30 seconds, reading GitHub checks and branch state and advancing local state and pending remote actions as the tick requires, then returns the latest cursor and observation time. When another tick is already running, Sync first waits for it to finish and then runs a complete round, counting both toward the 30 seconds. When a passed segment has a pending landing intent whose result is unknown, the tick re-reads the target head and records the landing, ends the intent, or keeps waiting according to the target head. It writes no audit event and repeating it has no additional effect. Returns 400 invalid-request for a disallowed target, 404 not-found when the target does not exist, 409 branch-protected when landing is rejected by protection rules, 502 github-error or auth-error, 503 rate-limited, 500 for an unexpected internal error, and 504 timeout when the tick does not finish in 30 seconds; 504 means no result was ready, a tick that has started keeps running in the background and may already have written partial results, and if the 30 seconds expire while waiting for the work lock no new round is run.",
		nil,
		[]speedhttp.Response{
			jsonSuccess("The cursor and observation time after the tick"),
			invalidRequestTarget("The target does not match allowed_targets"),
			notFound("The target does not exist"),
			baseProblem(http.StatusConflict, "Branch protection rejected landing the next passed segment"),
			internalError(),
			githubError(),
			rateLimited(),
			baseProblem(http.StatusGatewayTimeout, "The reconciliation tick did not finish within 30 seconds; a tick that has started continues in the background"),
		},
		speedhttp.Public(),
		trainTool(false, false, true),
	)

	trainPauseOperation = speedhttp.NewOperation[PauseRequest, PauseResponse](
		"train.pause",
		http.MethodPost,
		pathPause,
		"Pause a target's intake and scheduling",
		"Stops accepting new segments including urgent ones and stops starting checks and landing passed segments; checks already running continue. The first pause writes the paused state and appends target_paused; pausing an already paused target is idempotent and returns the existing state, since and reason without another event. The response includes landing_segment_id when a push started before the pause still has an unknown landing result; it is recomputed on every call, including repeated pauses, and the segment may still record segment_landed after target_paused. It updates only SQLite and performs no GitHub call. Returns 400 invalid-request for a disallowed target or invalid fields, 404 not-found when the target is not registered or is invalid, and 500 for an unexpected internal error.",
		jsonBody("The pause reason and the required requested_by identifier."),
		[]speedhttp.Response{
			jsonSuccess("The paused state, start time and reason"),
			invalidRequestTarget("The target is not allowed, or the reason or requested_by is missing or too long"),
			notFound("The target is not registered or is invalid"),
			unsupportedMediaType(),
			internalError(),
		},
		speedhttp.Public(),
		trainTool(false, false, true),
	)

	trainResumeOperation = speedhttp.NewOperation[ResumeRequest, ResumeResponse](
		"train.resume",
		http.MethodPost,
		pathResume,
		"Resume a paused target",
		"Clears the manual pause, resumes intake, scheduling and landing, and appends target_resumed. It does not clear a breakage: the returned state is broken when the target is still broken, otherwise running. It updates only SQLite and performs no GitHub call. Returns 400 invalid-request for a disallowed target, a missing requested_by or an optional reason longer than 1024 bytes, 404 not-found when the target is not registered or is invalid, 409 invalid-state when the target is not paused, or 500 for an unexpected internal error.",
		jsonBody("The optional resume reason and the required requested_by identifier."),
		[]speedhttp.Response{
			jsonSuccess("The target state after resuming: running or broken"),
			invalidRequestTarget("The target is not allowed, requested_by is missing, or the optional reason is too long"),
			notFound("The target is not registered or is invalid"),
			baseProblem(http.StatusConflict, "The target is not paused"),
			unsupportedMediaType(),
			internalError(),
		},
		speedhttp.Public(),
		trainTool(false, false, false),
	)

	trainConfigOperation = speedhttp.NewOperation[struct{}, ConfigResponse](
		"train.config",
		http.MethodGet,
		pathConfig,
		"Read the effective train configuration and target sources",
		"Returns the effective non-secret train configuration, duration strings, hosted concurrency limit, self-hosted labels, and each registered target marked configured or implicit in stable display order. GitHub credentials and coordinates are never included. It reads only configuration and SQLite and performs no GitHub call. Returns 500 for an unexpected internal error.",
		nil,
		[]speedhttp.Response{
			jsonSuccess("The effective configuration and target provenance"),
			internalError(),
		},
		speedhttp.Public(),
		trainTool(true, false, true),
	)
)

var trainOperations = speedhttp.Operations{
	trainStatusOperation,
	trainSubmitOperation,
	trainCancelOperation,
	trainRetryOperation,
	trainAcceptOperation,
	trainEventsOperation,
	trainWatchOperation,
	trainReportOperation,
	trainSyncOperation,
	trainPauseOperation,
	trainResumeOperation,
	trainConfigOperation,
}
