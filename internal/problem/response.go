package problem

import (
	"reflect"

	speedhttp "github.com/vislake/speed/pkg/http"
)

// Response declares an error response in the problem media type with bodyShape's fields.
// A nil bodyShape declares the base problem shape; an optional non-empty problemType
// becomes the declared ProblemType.
func Response(status int, description string, bodyShape any, problemType ...string) speedhttp.Response {
	var response speedhttp.Response
	if bodyShape == nil {
		response = speedhttp.ProblemResponse(status, description)
	} else {
		response = speedhttp.ErrorResponse(speedhttp.ErrorShape{
			MediaType: problemMediaType,
			Structure: reflect.TypeOf(bodyShape),
		}, status, description)
	}
	for _, typ := range problemType {
		if typ != "" {
			response.ProblemType = typ
			break
		}
	}
	return response
}
