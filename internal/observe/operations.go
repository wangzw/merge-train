package observe

import (
	"context"
	_ "embed"
	"net/http"
	"reflect"

	"github.com/gin-gonic/gin"

	speedhttp "github.com/vislake/speed/pkg/http"
	"github.com/wangzw/merge-train/internal/problem"
)

const (
	observeEndpoint        = "api"
	observeSchema          = "merge-train.observe/v1"
	observeEventSchema     = "merge-train.observe.event/v1"
	observeAcceptMediaType = "application/vnd.merge-train.observe+json"
)

// TrainsRequest is the request of observe.trains.
type TrainsRequest struct {
	// Accept is the observe API media type and version the caller requests.
	Accept string `header:"Accept" description:"The observe API media type and version"`
}

// TrainRequest is the request of observe.train.
type TrainRequest struct {
	// Target is the target branch name from the path.
	Target string `path:"target" description:"The target branch name, with / encoded as ~"`
	// Accept is the observe API media type and version the caller requests.
	Accept string `header:"Accept" description:"The observe API media type and version"`
	// IfNoneMatch is the entity tag of the caller's cached train view.
	IfNoneMatch string `header:"If-None-Match" description:"The entity tag of the last train view"`
}

// ChangesRequest is the request of observe.changes.
type ChangesRequest struct {
	// Target is the target branch name from the path.
	Target string `path:"target" description:"The target branch name, with / encoded as ~"`
	// Cursor is the cursor to continue after; omitted starts at the latest cursor.
	Cursor string `query:"cursor" description:"The cursor to continue after"`
	// Wait is the longest long-poll wait in seconds; omitted means zero.
	Wait string `query:"wait" description:"The longest wait in seconds, from 0 to 30"`
	// Accept is the observe API media type and version the caller requests.
	Accept string `header:"Accept" description:"The observe API media type and version"`
}

// ReportRequest is the request of observe.report.
type ReportRequest struct {
	// Target is the target branch name; omitted means every configured target.
	Target string `query:"target" description:"The target branch name; omitted means every target"`
	// Since is the RFC 3339 window start; omitted uses observe.report-window.
	Since string `query:"since" format:"date-time" description:"The RFC 3339 window start; omitted means observe.report-window"`
	// Accept is the observe API media type and version the caller requests.
	Accept string `header:"Accept" description:"The observe API media type and version"`
}

// MetricsRequest is the request of observe.metrics.
type MetricsRequest struct {
	// Target is the target branch name; omitted means every configured target.
	Target string `query:"target" description:"The target branch name; omitted means every target"`
	// Accept is the observe API media type and version the caller requests.
	Accept string `header:"Accept" description:"The observe API media type and version"`
}

type invalidRequestProblem struct {
	speedhttp.ProblemDocument
	Field          *string  `json:"field" nullable:"true" description:"The request parameter that was rejected"`
	Allowed        *string  `json:"allowed" nullable:"true" description:"The values or range the parameter accepts"`
	Target         *string  `json:"target" nullable:"true" description:"The target branch that was rejected"`
	AllowedTargets []string `json:"allowed_targets" description:"The target patterns the service accepts"`
	LatestCursor   *int64   `json:"latest_cursor" nullable:"true" description:"The target's latest event cursor"`
}

type unsupportedAcceptProblem struct {
	speedhttp.ProblemDocument
	SupportedSchemas []string `json:"supported_schemas" description:"The observe API schemas this service supports"`
}

type cursorExpiredProblem struct {
	speedhttp.ProblemDocument
	OldestSupportedCursor *int64 `json:"oldest_supported_cursor" nullable:"true" description:"Smallest event cursor that will not expire"`
	LatestCursor          *int64 `json:"latest_cursor" nullable:"true" description:"The target's latest event cursor"`
}

type conflictProblem struct {
	speedhttp.ProblemDocument
	MaxTargets *int `json:"max_targets" nullable:"true" description:"The configured maximum number of registered targets"`
}

type reportUnavailableProblem struct {
	speedhttp.ProblemDocument
	Errors []ReportError `json:"errors" description:"The individual target failures"`
}

//go:embed openapi/observe.json
var observeDocument []byte

func observeCommonHeaders() []speedhttp.Header {
	return []speedhttp.Header{
		{
			Name:        observeHeaderSchema,
			Description: "The observe API schema version.",
			Value:       observeSchema,
		},
		{
			Name:        observeHeaderCacheControl,
			Description: "Always no-store: observe responses are snapshots.",
			Value:       observeCacheControlValue,
		},
	}
}

func observeTrainHeaders() []speedhttp.Header {
	return []speedhttp.Header{
		{
			Name:        observeHeaderETag,
			Description: "The target view's entity tag.",
		},
		{
			Name:        observeHeaderCursor,
			Description: "The target's event cursor at the snapshot.",
		},
	}
}

func observeJSONSuccess(description string, bodyType reflect.Type, extraHeaders ...speedhttp.Header) speedhttp.Response {
	headers := append(observeCommonHeaders(), extraHeaders...)
	return speedhttp.Response{
		Status:      http.StatusOK,
		Description: description,
		Headers:     headers,
		Body: &speedhttp.Body{
			MediaType: observeJSONMediaType,
			Structure: bodyType,
		},
	}
}

func observeMetricsSuccess(description string) speedhttp.Response {
	return speedhttp.Response{
		Status:      http.StatusOK,
		Description: description,
		Headers:     observeCommonHeaders(),
		Body: &speedhttp.Body{
			MediaType: observeMetricsMediaType,
		},
	}
}

func observeErrorResponse(status int, description string, bodyShape any, problemType string, headers ...speedhttp.Header) speedhttp.Response {
	response := problem.Response(status, description, bodyShape, problemType)
	response.Headers = headers
	return response
}

func observeInvalidRequestResponse() speedhttp.Response {
	return observeErrorResponse(
		http.StatusBadRequest,
		"The request carries an invalid parameter, target, or cursor",
		invalidRequestProblem{},
		problem.ProblemTypePrefix+observeInvalidRequestType,
	)
}

func observeNotFoundResponse() speedhttp.Response {
	return observeErrorResponse(
		http.StatusNotFound,
		"The target does not exist",
		nil,
		problem.ProblemTypePrefix+observeNotFoundType,
	)
}

func observeNotAcceptableResponse() speedhttp.Response {
	return observeErrorResponse(
		http.StatusNotAcceptable,
		"The requested observe API version is not supported",
		unsupportedAcceptProblem{},
		"",
	)
}

func observeCursorExpiredResponse() speedhttp.Response {
	return observeErrorResponse(
		http.StatusGone,
		"Events after the requested event cursor have been cleaned up",
		cursorExpiredProblem{},
		problem.ProblemTypePrefix+observeCursorExpiredType,
	)
}

func observeConflictResponse() speedhttp.Response {
	return observeErrorResponse(
		http.StatusConflict,
		"The train dependency reported a conflict",
		conflictProblem{},
		"",
	)
}

func observeRuntimeConfigResponse() speedhttp.Response {
	return observeErrorResponse(
		http.StatusInternalServerError,
		"The observe train endpoint is not configured",
		nil,
		"",
	)
}

func observeRetryAfterHeader() speedhttp.Header {
	return speedhttp.Header{
		Name:        observeHeaderRetryAfter,
		Description: "Seconds to wait before retrying.",
	}
}

func observeUnavailableResponse(description string) speedhttp.Response {
	return observeErrorResponse(
		http.StatusServiceUnavailable,
		description,
		nil,
		problem.ProblemTypePrefix+observeDependencyUnavailableType,
		observeRetryAfterHeader(),
	)
}

func observeReportUnavailableResponse() speedhttp.Response {
	return observeErrorResponse(
		http.StatusServiceUnavailable,
		"The train dependency is unavailable",
		reportUnavailableProblem{},
		problem.ProblemTypePrefix+observeDependencyUnavailableType,
		observeRetryAfterHeader(),
	)
}

type observeReplyOperation[In any] struct {
	speedhttp.ReplyOperation[In]
}

func newObserveReplyOperation[In any](
	id, method, path, summary, description string,
	request *speedhttp.RequestBody,
	responses []speedhttp.Response,
	opts ...speedhttp.OperationOption,
) observeReplyOperation[In] {
	return observeReplyOperation[In]{
		ReplyOperation: speedhttp.NewReplyOperation[In](id, method, path, summary, description, request, responses, opts...),
	}
}

func (o observeReplyOperation[In]) Handle(handle func(context.Context, In, *speedhttp.Meta) (speedhttp.Reply, error)) gin.HandlerFunc {
	inner := o.ReplyOperation.Handle(handle)
	return func(c *gin.Context) {
		normalizeAcceptHeader(c.Request)
		inner(c)
	}
}

var trainsOperation = newObserveReplyOperation[TrainsRequest](
	"observe.trains",
	http.MethodGet,
	"/observe/trains",
	"List the known targets and their train summaries",
	"Projects train.config and each known target's train.status into a fleet summary ordered by target name.",
	nil,
	[]speedhttp.Response{
		observeJSONSuccess("The fleet summary", reflect.TypeOf(FleetView{})),
		observeInvalidRequestResponse(),
		observeNotFoundResponse(),
		observeNotAcceptableResponse(),
		observeConflictResponse(),
		observeRuntimeConfigResponse(),
		observeUnavailableResponse("The train dependency is unavailable"),
	},
	speedhttp.Public(),
)

var trainOperation = newObserveReplyOperation[TrainRequest](
	"observe.train",
	http.MethodGet,
	"/observe/trains/:target",
	"Read one target's current train view",
	"Projects one target's train.status into the current train view, with conditional ETag support.",
	nil,
	[]speedhttp.Response{
		observeJSONSuccess("The target's current train view", reflect.TypeOf(TrainView{}), observeTrainHeaders()...),
		{
			Status:      http.StatusNotModified,
			Description: "The target's train view matches the supplied entity tag",
			Headers:     append(observeCommonHeaders(), observeTrainHeaders()...),
		},
		observeInvalidRequestResponse(),
		observeNotFoundResponse(),
		observeNotAcceptableResponse(),
		observeConflictResponse(),
		observeRuntimeConfigResponse(),
		observeUnavailableResponse("The train dependency is unavailable"),
	},
	speedhttp.Public(),
)

var changesOperation = newObserveReplyOperation[ChangesRequest](
	"observe.changes",
	http.MethodGet,
	"/observe/trains/:target/changes",
	"Read one target's event change page",
	"Projects train.events into a cursor-ordered change page with event schema validation, long polling, and pagination.",
	nil,
	[]speedhttp.Response{
		observeJSONSuccess(
			"The target's event change page",
			reflect.TypeOf(ChangePage{}),
			speedhttp.Header{
				Name:        observeHeaderCursor,
				Description: "The change page's next cursor.",
			},
		),
		observeInvalidRequestResponse(),
		observeNotFoundResponse(),
		observeNotAcceptableResponse(),
		observeConflictResponse(),
		observeCursorExpiredResponse(),
		observeRuntimeConfigResponse(),
		observeUnavailableResponse("The train dependency is unavailable"),
	},
	speedhttp.Public(),
)

var reportOperation = newObserveReplyOperation[ReportRequest](
	"observe.report",
	http.MethodGet,
	"/observe/report",
	"Read a target or fleet report",
	"Projects train.report into a single-target or cross-target report with aggregate totals.",
	nil,
	[]speedhttp.Response{
		observeJSONSuccess("The report", reflect.TypeOf(ReportView{})),
		observeInvalidRequestResponse(),
		observeNotFoundResponse(),
		observeNotAcceptableResponse(),
		observeConflictResponse(),
		observeRuntimeConfigResponse(),
		observeReportUnavailableResponse(),
	},
	speedhttp.Public(),
)

var metricsOperation = newObserveReplyOperation[MetricsRequest](
	"observe.metrics",
	http.MethodGet,
	"/observe/metrics",
	"Render the current Prometheus metrics",
	"Collects the observe metrics from the train snapshots, reports, in-process histograms, and counters and renders Prometheus text format.",
	nil,
	[]speedhttp.Response{
		observeMetricsSuccess("The current metrics in Prometheus text format"),
		observeInvalidRequestResponse(),
		observeNotFoundResponse(),
		observeNotAcceptableResponse(),
		observeConflictResponse(),
		observeRuntimeConfigResponse(),
		observeUnavailableResponse("The train dependency is unavailable"),
	},
	speedhttp.Public(),
)

// observeOperations is the closed set of observe API operations.
var observeOperations = speedhttp.Operations{
	trainsOperation,
	trainOperation,
	changesOperation,
	reportOperation,
	metricsOperation,
}

// observeSpec is the observe HTTP spec and OpenAPI fragment.
var observeSpec = speedhttp.Spec{
	Endpoint: observeEndpoint,
	Prefix:   observeEndpoint,
	Version:  "v1",
	Scope:    "",
	Document: observeDocument,
}
