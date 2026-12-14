package problem_test

import (
	"reflect"
	"testing"

	speedhttp "github.com/vislake/speed/pkg/http"
	"github.com/wangzw/merge-train/internal/problem"
)

type extensionBody struct {
	Type     string `json:"type"`
	NextBase string `json:"next_base,omitempty"`
}

// TestResponseMatchesSpeedConstructors checks that Response equals the matching speed constructor for nil, struct and pointer shapes.
func TestResponseMatchesSpeedConstructors(t *testing.T) {
	structure := reflect.TypeOf(extensionBody{})
	pointerStructure := reflect.TypeOf(&extensionBody{})
	shape := speedhttp.ErrorShape{MediaType: "application/problem+json", Structure: structure}
	pointerShape := speedhttp.ErrorShape{MediaType: "application/problem+json", Structure: pointerStructure}

	for _, c := range []struct {
		name        string
		status      int
		description string
		bodyShape   any
		want        speedhttp.Response
		wantType    reflect.Type
	}{
		{
			name:        "nil shape",
			status:      404,
			description: "not found",
			bodyShape:   nil,
			want:        speedhttp.ProblemResponse(404, "not found"),
			wantType:    reflect.TypeOf(speedhttp.ProblemDocument{}),
		},
		{
			name:        "struct shape",
			status:      409,
			description: "conflict",
			bodyShape:   extensionBody{},
			want:        speedhttp.ErrorResponse(shape, 409, "conflict"),
			wantType:    structure,
		},
		{
			name:        "pointer shape",
			status:      400,
			description: "bad request",
			bodyShape:   &extensionBody{},
			want:        speedhttp.ErrorResponse(pointerShape, 400, "bad request"),
			wantType:    pointerStructure,
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			got := problem.Response(c.status, c.description, c.bodyShape)
			if !reflect.DeepEqual(got, c.want) {
				t.Errorf("Response() = %+v, want %+v", got, c.want)
			}
			if got.Body == nil {
				t.Fatal("Body is nil")
			}
			if got.Body.MediaType != "application/problem+json" {
				t.Errorf("Body.MediaType = %q, want %q", got.Body.MediaType, "application/problem+json")
			}
			if got.Body.Structure != c.wantType {
				t.Errorf("Body.Structure = %v, want %v", got.Body.Structure, c.wantType)
			}
		})
	}
}

// TestResponseCarriesOptionalProblemType checks that the optional problemType sets ProblemType and an empty one leaves it unset.
func TestResponseCarriesOptionalProblemType(t *testing.T) {
	const problemType = "urn:merge-train:invalid-request"

	t.Run("nil shape", func(t *testing.T) {
		got := problem.Response(400, "bad request", nil, problemType)
		want := speedhttp.ProblemResponseOf(400, "bad request", problemType)
		if !reflect.DeepEqual(got, want) {
			t.Errorf("Response() = %+v, want %+v", got, want)
		}
	})

	t.Run("struct shape", func(t *testing.T) {
		got := problem.Response(400, "bad request", extensionBody{}, problemType)
		shape := speedhttp.ErrorShape{MediaType: "application/problem+json", Structure: reflect.TypeOf(extensionBody{})}
		want := speedhttp.ErrorResponse(shape, 400, "bad request")
		want.ProblemType = problemType
		if !reflect.DeepEqual(got, want) {
			t.Errorf("Response() = %+v, want %+v", got, want)
		}
	})

	t.Run("empty problem type", func(t *testing.T) {
		got := problem.Response(400, "bad request", nil, "")
		want := speedhttp.ProblemResponse(400, "bad request")
		if !reflect.DeepEqual(got, want) {
			t.Errorf("Response() = %+v, want %+v", got, want)
		}
	})
}

// TestResponseWithoutBodyShapeUsesReflectTypeOfShape checks that Body.Structure is reflect.TypeOf of a struct and pointer shape.
func TestResponseWithoutBodyShapeUsesReflectTypeOfShape(t *testing.T) {
	shape := extensionBody{NextBase: "abc"}
	got := problem.Response(409, "conflict", shape)
	if got.Body.Structure != reflect.TypeOf(shape) {
		t.Errorf("Body.Structure = %v, want %v", got.Body.Structure, reflect.TypeOf(shape))
	}
	pointer := &extensionBody{}
	pointerGot := problem.Response(409, "conflict", pointer)
	if pointerGot.Body.Structure != reflect.TypeOf(pointer) {
		t.Errorf("pointer Body.Structure = %v, want %v", pointerGot.Body.Structure, reflect.TypeOf(pointer))
	}
}
