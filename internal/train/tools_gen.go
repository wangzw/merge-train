package train

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"mime"
	"slices"
	"strings"

	speedhttp "github.com/vislake/speed/pkg/http"
	"github.com/vislake/speed/pkg/http/openapigen"

	"github.com/wangzw/merge-train/internal/version"
)

const (
	toolServerName = "train"
	jsonMediaType  = "application/json"
)

func generateOpenAPIDocument() ([]byte, error) {
	document, err := openapigen.Generate(trainOpenAPITitle, version.Version, trainOperations)
	if err != nil {
		return nil, fmt.Errorf("generating the train OpenAPI fragment: %w", err)
	}
	return document, nil
}

type toolsManifest struct {
	Tools []toolsManifestEntry `json:"tools"`
}

type toolsManifestEntry struct {
	Name              string                   `json:"name"`
	Title             string                   `json:"title,omitempty"`
	Description       string                   `json:"description,omitempty"`
	Method            string                   `json:"method"`
	Path              string                   `json:"path"`
	Annotations       toolsManifestAnnotations `json:"annotations"`
	SuccessMediaTypes []string                 `json:"success_media_types"`
	InputSchema       map[string]any           `json:"inputSchema"`
	OutputSchema      map[string]any           `json:"outputSchema,omitempty"`
}

type toolsManifestAnnotations struct {
	DestructiveHint *bool `json:"destructiveHint,omitempty"`
	IdempotentHint  bool  `json:"idempotentHint"`
	OpenWorldHint   *bool `json:"openWorldHint,omitempty"`
	ReadOnlyHint    bool  `json:"readOnlyHint"`
}

type fragmentOperation struct {
	OperationID string                      `json:"operationId"`
	Summary     string                      `json:"summary"`
	Description string                      `json:"description"`
	Parameters  []fragmentParameter         `json:"parameters"`
	RequestBody *fragmentRequestBody        `json:"requestBody"`
	Responses   map[string]fragmentResponse `json:"responses"`
	Extension   json.RawMessage             `json:"x-speed-mcp"`
}

type fragmentParameter struct {
	Name        string          `json:"name"`
	In          string          `json:"in"`
	Required    bool            `json:"required"`
	Description string          `json:"description"`
	Schema      json.RawMessage `json:"schema"`
}

type fragmentRequestBody struct {
	Required bool                         `json:"required"`
	Content  map[string]fragmentMediaType `json:"content"`
}

type fragmentMediaType struct {
	Schema json.RawMessage `json:"schema"`
}

type fragmentResponse struct {
	Content map[string]fragmentMediaType `json:"content"`
}

var manifestMethods = []string{"get", "put", "post", "delete", "options", "head", "patch", "trace"}

func generateToolsManifest() ([]byte, error) {
	document, err := generateOpenAPIDocument()
	if err != nil {
		return nil, err
	}
	manifest, err := toolsManifestFromDocument(document)
	if err != nil {
		return nil, err
	}
	var out strings.Builder
	encoder := json.NewEncoder(&out)
	encoder.SetEscapeHTML(false)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(manifest); err != nil {
		return nil, fmt.Errorf("encoding the train MCP tool manifest: %w", err)
	}
	return []byte(out.String()), nil
}

func toolsManifestFromDocument(document []byte) (toolsManifest, error) {
	var top struct {
		Paths      map[string]map[string]json.RawMessage `json:"paths"`
		Components struct {
			Schemas map[string]json.RawMessage `json:"schemas"`
		} `json:"components"`
	}
	if err := json.Unmarshal(document, &top); err != nil {
		return toolsManifest{}, fmt.Errorf("reading the train OpenAPI fragment: %w", err)
	}
	manifest := toolsManifest{}
	for _, path := range slices.Sorted(maps.Keys(top.Paths)) {
		item := top.Paths[path]
		for _, method := range manifestMethods {
			raw, ok := item[method]
			if !ok {
				continue
			}
			var op fragmentOperation
			if err := json.Unmarshal(raw, &op); err != nil {
				return toolsManifest{}, fmt.Errorf("reading the %s %s operation: %w", strings.ToUpper(method), path, err)
			}
			if len(bytes.TrimSpace(op.Extension)) == 0 || bytes.Equal(bytes.TrimSpace(op.Extension), []byte("null")) {
				continue
			}
			var extension speedhttp.ToolExtension
			if err := json.Unmarshal(op.Extension, &extension); err != nil {
				return toolsManifest{}, fmt.Errorf("reading the tool extension of %s: %w", op.OperationID, err)
			}
			if !slices.Contains(extension.Servers, toolServerName) {
				continue
			}
			entry, err := buildManifestEntry(op, method, path, top.Components.Schemas, extension)
			if err != nil {
				return toolsManifest{}, fmt.Errorf("building the tool manifest entry of %s: %w", op.OperationID, err)
			}
			manifest.Tools = append(manifest.Tools, entry)
		}
	}
	return manifest, nil
}

func buildManifestEntry(op fragmentOperation, method, path string, components map[string]json.RawMessage, extension speedhttp.ToolExtension) (toolsManifestEntry, error) {
	input, err := toolInputSchema(op, components)
	if err != nil {
		return toolsManifestEntry{}, fmt.Errorf("input schema: %w", err)
	}
	output, stream, mediaTypes, err := toolOutputSchema(op, components)
	if err != nil {
		return toolsManifestEntry{}, fmt.Errorf("output schema: %w", err)
	}
	description := extension.Description
	if description == "" {
		description = op.Description
	}
	if description == "" {
		description = op.Summary
	}
	entry := toolsManifestEntry{
		Name:              op.OperationID,
		Title:             op.Summary,
		Description:       description,
		Method:            strings.ToUpper(method),
		Path:              path,
		SuccessMediaTypes: mediaTypes,
		InputSchema:       input,
		Annotations: toolsManifestAnnotations{
			DestructiveHint: boolPtr(extension.Destructive),
			IdempotentHint:  extension.Idempotent,
			OpenWorldHint:   extension.OpenWorld,
			ReadOnlyHint:    extension.ReadOnly,
		},
	}
	if !stream {
		entry.OutputSchema = output
	}
	return entry, nil
}

func toolInputSchema(op fragmentOperation, components map[string]json.RawMessage) (map[string]any, error) {
	properties := make(map[string]any, len(op.Parameters)+1)
	defs := make(map[string]any)
	var required []string
	for _, parameter := range op.Parameters {
		if parameter.In != "path" && parameter.In != "query" {
			continue
		}
		schema, err := schemaObject(parameter.Schema)
		if err != nil {
			return nil, fmt.Errorf("the %s parameter %q: %w", parameter.In, parameter.Name, err)
		}
		if err := relocateRefs(schema, components, defs, make(map[string]bool)); err != nil {
			return nil, fmt.Errorf("the %s parameter %q: %w", parameter.In, parameter.Name, err)
		}
		if parameter.Description != "" {
			schema["description"] = parameter.Description
		}
		properties[parameter.Name] = schema
		if parameter.In == "path" || parameter.Required {
			required = append(required, parameter.Name)
		}
	}
	if op.RequestBody != nil {
		body, ok := mediaTypeEntry(op.RequestBody.Content, jsonMediaType)
		if !ok {
			return nil, fmt.Errorf("the request body declares no %s schema", jsonMediaType)
		}
		schema, err := schemaObject(body.Schema)
		if err != nil {
			return nil, fmt.Errorf("the request body: %w", err)
		}
		if err := relocateRefs(schema, components, defs, make(map[string]bool)); err != nil {
			return nil, fmt.Errorf("the request body: %w", err)
		}
		properties["body"] = schema
		if op.RequestBody.Required {
			required = append(required, "body")
		}
	}
	out := map[string]any{
		"type":                 "object",
		"properties":           properties,
		"additionalProperties": false,
	}
	if len(required) > 0 {
		out["required"] = required
	}
	if len(defs) > 0 {
		out["$defs"] = defs
	}
	return out, nil
}

func toolOutputSchema(op fragmentOperation, components map[string]json.RawMessage) (map[string]any, bool, []string, error) {
	statuses := successStatuses(op.Responses)
	mediaTypes := make([]string, 0, 1)
	stream := false
	var output map[string]any
	for _, status := range statuses {
		for mediaType := range op.Responses[status].Content {
			base := baseMediaType(mediaType)
			if !slices.Contains(mediaTypes, base) {
				mediaTypes = append(mediaTypes, base)
			}
			if base == "text/event-stream" {
				stream = true
			}
		}
	}
	slices.Sort(mediaTypes)
	if !stream {
		for _, status := range statuses {
			media, ok := mediaTypeEntry(op.Responses[status].Content, jsonMediaType)
			if !ok || len(bytes.TrimSpace(media.Schema)) == 0 {
				continue
			}
			schema, err := schemaObject(media.Schema)
			if err != nil {
				return nil, false, nil, fmt.Errorf("the %s response: %w", status, err)
			}
			root, err := dereferenceRoot(schema, components)
			if err != nil {
				return nil, false, nil, fmt.Errorf("the %s response: %w", status, err)
			}
			if !objectSchema(root, components) {
				output = nil
				break
			}
			if _, typed := root["type"]; !typed {
				root["type"] = "object"
			}
			defs := make(map[string]any)
			if err := relocateRefs(root, components, defs, make(map[string]bool)); err != nil {
				return nil, false, nil, fmt.Errorf("the %s response: %w", status, err)
			}
			if len(defs) > 0 {
				root["$defs"] = defs
			}
			output = root
			break
		}
	}
	return output, stream, mediaTypes, nil
}

func successStatuses(responses map[string]fragmentResponse) []string {
	var statuses []string
	for status := range responses {
		if len(status) == 3 && status[0] == '2' &&
			status[1] >= '0' && status[1] <= '9' && status[2] >= '0' && status[2] <= '9' {
			statuses = append(statuses, status)
		}
	}
	slices.Sort(statuses)
	return statuses
}

func mediaTypeEntry(content map[string]fragmentMediaType, base string) (fragmentMediaType, bool) {
	for _, mediaType := range slices.Sorted(maps.Keys(content)) {
		if baseMediaType(mediaType) == base {
			return content[mediaType], true
		}
	}
	return fragmentMediaType{}, false
}

func baseMediaType(mediaType string) string {
	parsed, _, err := mime.ParseMediaType(mediaType)
	if err != nil {
		return strings.ToLower(strings.TrimSpace(mediaType))
	}
	return strings.ToLower(parsed)
}

func schemaObject(raw json.RawMessage) (map[string]any, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return map[string]any{}, nil
	}
	var schema map[string]any
	if err := json.Unmarshal(raw, &schema); err != nil {
		return nil, fmt.Errorf("not a JSON Schema object: %w", err)
	}
	if schema == nil {
		return nil, fmt.Errorf("null is not a JSON Schema object")
	}
	return schema, nil
}

func relocateRefs(value any, components map[string]json.RawMessage, defs map[string]any, moved map[string]bool) error {
	switch node := value.(type) {
	case map[string]any:
		if ref, ok := node["$ref"].(string); ok {
			if name, local := strings.CutPrefix(ref, "#/components/schemas/"); local {
				if !moved[name] {
					raw, ok := components[name]
					if !ok {
						return fmt.Errorf("it refers to %q, which the fragment does not declare", name)
					}
					component, err := schemaObject(raw)
					if err != nil {
						return fmt.Errorf("the component schema %q: %w", name, err)
					}
					moved[name] = true
					defs[name] = component
					if err := relocateRefs(component, components, defs, moved); err != nil {
						return err
					}
				}
				node["$ref"] = "#/$defs/" + name
			}
		}
		for _, child := range node {
			if err := relocateRefs(child, components, defs, moved); err != nil {
				return err
			}
		}
	case []any:
		for _, child := range node {
			if err := relocateRefs(child, components, defs, moved); err != nil {
				return err
			}
		}
	}
	return nil
}

func dereferenceRoot(schema map[string]any, components map[string]json.RawMessage) (map[string]any, error) {
	for range 8 {
		ref, ok := schema["$ref"].(string)
		if !ok {
			return schema, nil
		}
		name, local := strings.CutPrefix(ref, "#/components/schemas/")
		if !local {
			return nil, fmt.Errorf("the root $ref points at %q, outside #/components/schemas/", ref)
		}
		raw, declared := components[name]
		if !declared {
			return nil, fmt.Errorf("the root $ref points at %q, which the fragment does not declare", ref)
		}
		resolved, err := schemaObject(raw)
		if err != nil {
			return nil, fmt.Errorf("the component schema %q: %w", name, err)
		}
		schema = resolved
	}
	return nil, fmt.Errorf("the root $ref refers to a schema that refers back to it")
}

func objectSchema(schema map[string]any, components map[string]json.RawMessage) bool {
	for range 8 {
		ref, ok := schema["$ref"].(string)
		if !ok {
			break
		}
		name, local := strings.CutPrefix(ref, "#/components/schemas/")
		if !local {
			return false
		}
		raw, ok := components[name]
		if !ok {
			return false
		}
		resolved, err := schemaObject(raw)
		if err != nil {
			return false
		}
		schema = resolved
	}
	if schema["type"] == "object" {
		return true
	}
	if _, typed := schema["type"]; !typed {
		_, hasProperties := schema["properties"]
		return hasProperties
	}
	return false
}
