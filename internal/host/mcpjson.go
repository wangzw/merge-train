package host

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
)

type mcpMergeOptions struct {
	Path       string
	ClientName string
	URL        string
}

type mcpConfigError struct {
	code   string
	detail string
	cause  error
}

func (e *mcpConfigError) identifier() string { return e.code }

func (e *mcpConfigError) Error() string {
	if e.detail != "" && e.cause != nil {
		return fmt.Sprintf("%s: %s: %v", e.code, e.detail, e.cause)
	}
	if e.cause != nil {
		return fmt.Sprintf("%s: %v", e.code, e.cause)
	}
	return fmt.Sprintf("%s: %s", e.code, e.detail)
}

func (e *mcpConfigError) Unwrap() error { return e.cause }

type mcpServerEntry struct {
	Type string `json:"type"`
	URL  string `json:"url"`
}

func mergeMCPConfig(opts mcpMergeOptions) error {
	content, err := os.ReadFile(opts.Path)
	exists := true
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			exists = false
			content = nil
		} else {
			return &mcpConfigError{code: "setup-permission", detail: opts.Path, cause: err}
		}
	}

	top := map[string]json.RawMessage{}
	if exists {
		trimmed := bytes.TrimSpace(content)
		if len(trimmed) == 0 || trimmed[0] != '{' {
			return &mcpConfigError{
				code:   "mcp-config-invalid",
				detail: opts.Path + ": top-level JSON value must be an object",
			}
		}
		if err := json.Unmarshal(trimmed, &top); err != nil {
			return &mcpConfigError{code: "mcp-config-invalid", detail: opts.Path, cause: err}
		}
		if top == nil {
			top = map[string]json.RawMessage{}
		}
	}

	servers := map[string]json.RawMessage{}
	if raw, ok := top["mcpServers"]; ok {
		trimmed := bytes.TrimSpace(raw)
		if len(trimmed) == 0 || trimmed[0] != '{' {
			return &mcpConfigError{
				code:   "mcp-config-invalid",
				detail: opts.Path + ": mcpServers must be an object",
			}
		}
		if err := json.Unmarshal(trimmed, &servers); err != nil {
			return &mcpConfigError{
				code:   "mcp-config-invalid",
				detail: opts.Path + ": mcpServers must be an object",
				cause:  err,
			}
		}
		if servers == nil {
			servers = map[string]json.RawMessage{}
		}
	}

	want := mcpServerEntry{Type: "http", URL: opts.URL}
	if raw, ok := servers[opts.ClientName]; ok && mcpEntryEqual(raw, want) {
		return nil
	}

	entry, err := json.Marshal(want)
	if err != nil {
		return &mcpConfigError{code: "mcp-config-invalid", detail: opts.Path, cause: err}
	}
	servers[opts.ClientName] = entry

	encodedServers, err := json.Marshal(servers)
	if err != nil {
		return &mcpConfigError{code: "mcp-config-invalid", detail: opts.Path, cause: err}
	}
	top["mcpServers"] = encodedServers

	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(top); err != nil {
		return &mcpConfigError{code: "mcp-config-invalid", detail: opts.Path, cause: err}
	}
	if err := writeMCPConfigAtomic(opts.Path, buf.Bytes()); err != nil {
		return &mcpConfigError{code: "setup-permission", detail: opts.Path, cause: err}
	}
	return nil
}

func mcpEntryEqual(raw json.RawMessage, want mcpServerEntry) bool {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return false
	}
	var got map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &got); err != nil || len(got) != 2 {
		return false
	}
	typeRaw, ok := got["type"]
	if !ok || !mcpJSONStringEqual(typeRaw, want.Type) {
		return false
	}
	urlRaw, ok := got["url"]
	if !ok || !mcpJSONStringEqual(urlRaw, want.URL) {
		return false
	}
	return true
}

func mcpJSONStringEqual(raw json.RawMessage, want string) bool {
	var got *string
	if err := json.Unmarshal(raw, &got); err != nil || got == nil {
		return false
	}
	return *got == want
}

func writeMCPConfigAtomic(path string, data []byte) error {
	dir := filepath.Dir(path)
	f, err := os.CreateTemp(dir, "."+filepath.Base(path)+".*")
	if err != nil {
		return err
	}
	tmp := f.Name()
	renamed := false
	defer func() {
		if !renamed {
			_ = os.Remove(tmp)
		}
	}()
	if err := f.Chmod(0o644); err != nil {
		_ = f.Close()
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	renamed = true
	return nil
}
