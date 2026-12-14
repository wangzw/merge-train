package host

import (
	"bytes"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func mcpTestIdentifier(err error) string {
	if err == nil {
		return ""
	}
	var identified interface{ identifier() string }
	if errors.As(err, &identified) {
		return identified.identifier()
	}
	return ""
}

func mcpTestWrite(t *testing.T, path string, data []byte, perm fs.FileMode) {
	t.Helper()
	if err := os.WriteFile(path, data, perm); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
	if err := os.Chmod(path, perm); err != nil {
		t.Fatalf("chmod %s: %v", path, err)
	}
}

func mcpTestDecodeJSON(t *testing.T, data []byte) any {
	t.Helper()
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var value any
	if err := dec.Decode(&value); err != nil {
		t.Fatalf("decode JSON: %v", err)
	}
	return value
}

// TestMCPConfigCreatesMissingFile checks that a missing .mcp.json is created with the two-space indented entry and trailing newline.
func TestMCPConfigCreatesMissingFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, ".mcp.json")
	err := mergeMCPConfig(mcpMergeOptions{
		Path:       path,
		ClientName: "merge-train",
		URL:        "http://127.0.0.1:41731/mcp/train",
	})
	if err != nil {
		t.Fatalf("mergeMCPConfig: %v", err)
	}
	want := "{\n  \"mcpServers\": {\n    \"merge-train\": {\n      \"type\": \"http\",\n      \"url\": \"http://127.0.0.1:41731/mcp/train\"\n    }\n  }\n}\n"
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	if string(got) != want {
		t.Fatalf("content = %q, want %q", got, want)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	if info.Mode().Perm() != 0o644 {
		t.Errorf("mode = %o, want 644", info.Mode().Perm())
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read dir %s: %v", dir, err)
	}
	if len(entries) != 1 || entries[0].Name() != ".mcp.json" {
		t.Errorf("dir entries = %v, want only .mcp.json", entries)
	}
}

// TestMCPConfigPreservesUnknownKeysAndServers checks that unrelated top-level keys and other server entries survive the merge.
func TestMCPConfigPreservesUnknownKeysAndServers(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, ".mcp.json")
	original := []byte(`{
  "custom": {"nested": [1, true, "x"]},
  "mcpServers": {
    "other-server": {"type": "stdio", "command": "other", "args": ["--flag"]},
    "merge-train": {"type": "http", "url": "http://127.0.0.1:1/old"}
  }
}`)
	mcpTestWrite(t, path, original, 0o644)
	err := mergeMCPConfig(mcpMergeOptions{
		Path:       path,
		ClientName: "merge-train",
		URL:        "http://127.0.0.1:41731/mcp/train",
	})
	if err != nil {
		t.Fatalf("mergeMCPConfig: %v", err)
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	if !bytes.HasSuffix(got, []byte("\n")) {
		t.Errorf("content does not end with newline: %q", got)
	}
	var origTop map[string]json.RawMessage
	if err := json.Unmarshal(original, &origTop); err != nil {
		t.Fatalf("decode original: %v", err)
	}
	var top map[string]json.RawMessage
	if err := json.Unmarshal(got, &top); err != nil {
		t.Fatalf("decode result: %v", err)
	}
	if !reflect.DeepEqual(mcpTestDecodeJSON(t, top["custom"]), mcpTestDecodeJSON(t, origTop["custom"])) {
		t.Errorf("custom key = %s, want %s", top["custom"], origTop["custom"])
	}
	var servers map[string]json.RawMessage
	if err := json.Unmarshal(top["mcpServers"], &servers); err != nil {
		t.Fatalf("decode mcpServers: %v", err)
	}
	if len(servers) != 2 {
		t.Errorf("mcpServers has %d entries, want 2", len(servers))
	}
	var origServers map[string]json.RawMessage
	if err := json.Unmarshal(origTop["mcpServers"], &origServers); err != nil {
		t.Fatalf("decode original mcpServers: %v", err)
	}
	if !reflect.DeepEqual(mcpTestDecodeJSON(t, servers["other-server"]), mcpTestDecodeJSON(t, origServers["other-server"])) {
		t.Errorf("other server = %s, want %s", servers["other-server"], origServers["other-server"])
	}
	var entry mcpServerEntry
	if err := json.Unmarshal(servers["merge-train"], &entry); err != nil {
		t.Fatalf("decode merge-train entry: %v", err)
	}
	wantEntry := mcpServerEntry{Type: "http", URL: "http://127.0.0.1:41731/mcp/train"}
	if entry != wantEntry {
		t.Errorf("merge-train entry = %+v, want %+v", entry, wantEntry)
	}
}

// TestMCPConfigCustomClientName checks that the configured client name keys the new server entry.
func TestMCPConfigCustomClientName(t *testing.T) {
	path := filepath.Join(t.TempDir(), ".mcp.json")
	err := mergeMCPConfig(mcpMergeOptions{
		Path:       path,
		ClientName: "my-train",
		URL:        "http://127.0.0.1:41731/mcp/train",
	})
	if err != nil {
		t.Fatalf("mergeMCPConfig: %v", err)
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	var top struct {
		MCPServers map[string]mcpServerEntry `json:"mcpServers"`
	}
	if err := json.Unmarshal(got, &top); err != nil {
		t.Fatalf("decode result: %v", err)
	}
	entry, ok := top.MCPServers["my-train"]
	if !ok {
		t.Fatalf("missing my-train entry: %v", top.MCPServers)
	}
	if entry.Type != "http" || entry.URL != "http://127.0.0.1:41731/mcp/train" {
		t.Errorf("entry = %+v", entry)
	}
	if _, exists := top.MCPServers["merge-train"]; exists {
		t.Errorf("unexpected default merge-train entry")
	}
}

// TestMCPConfigIPv6URL checks that an IPv6 MCP URL with a configured path is stored verbatim.
func TestMCPConfigIPv6URL(t *testing.T) {
	for _, mcpPath := range []string{"/mcp/train", "/custom/mcp/path"} {
		t.Run(strings.TrimPrefix(mcpPath, "/"), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), ".mcp.json")
			url := "http://[::1]:41731" + mcpPath
			err := mergeMCPConfig(mcpMergeOptions{
				Path:       path,
				ClientName: "merge-train",
				URL:        url,
			})
			if err != nil {
				t.Fatalf("mergeMCPConfig: %v", err)
			}
			got, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("read %s: %v", path, err)
			}
			var top struct {
				MCPServers map[string]mcpServerEntry `json:"mcpServers"`
			}
			if err := json.Unmarshal(got, &top); err != nil {
				t.Fatalf("decode result: %v", err)
			}
			entry := top.MCPServers["merge-train"]
			if entry.Type != "http" || entry.URL != url {
				t.Errorf("entry = %+v, want type http and url %q", entry, url)
			}
		})
	}
}

// TestMCPConfigSkipsRewriteWhenEntryMatches checks that an already-equal entry leaves file bytes and modification time untouched.
func TestMCPConfigSkipsRewriteWhenEntryMatches(t *testing.T) {
	old := time.Unix(1700000000, 0)

	t.Run("same generated content", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, ".mcp.json")
		opts := mcpMergeOptions{
			Path:       path,
			ClientName: "merge-train",
			URL:        "http://127.0.0.1:41731/mcp/train",
		}
		if err := mergeMCPConfig(opts); err != nil {
			t.Fatalf("first mergeMCPConfig: %v", err)
		}
		before, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read before: %v", err)
		}
		if err := os.Chtimes(path, old, old); err != nil {
			t.Fatalf("set mtime: %v", err)
		}
		if err := mergeMCPConfig(opts); err != nil {
			t.Fatalf("second mergeMCPConfig: %v", err)
		}
		after, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read after: %v", err)
		}
		if !bytes.Equal(before, after) {
			t.Errorf("bytes changed:\nbefore=%q\nafter=%q", before, after)
		}
		info, err := os.Stat(path)
		if err != nil {
			t.Fatalf("stat after: %v", err)
		}
		if !info.ModTime().Equal(old) {
			t.Errorf("mtime = %v, want %v", info.ModTime(), old)
		}
	})

	t.Run("semantically equal compact entry", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, ".mcp.json")
		content := []byte(`{"mcpServers":{"merge-train":{"url":"http://127.0.0.1:41731/mcp/train","type":"http"}}}`)
		mcpTestWrite(t, path, content, 0o644)
		if err := os.Chtimes(path, old, old); err != nil {
			t.Fatalf("set mtime: %v", err)
		}
		err := mergeMCPConfig(mcpMergeOptions{
			Path:       path,
			ClientName: "merge-train",
			URL:        "http://127.0.0.1:41731/mcp/train",
		})
		if err != nil {
			t.Fatalf("mergeMCPConfig: %v", err)
		}
		after, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read after: %v", err)
		}
		if !bytes.Equal(content, after) {
			t.Errorf("bytes changed: got %q, want %q", after, content)
		}
		info, err := os.Stat(path)
		if err != nil {
			t.Fatalf("stat after: %v", err)
		}
		if !info.ModTime().Equal(old) {
			t.Errorf("mtime = %v, want %v", info.ModTime(), old)
		}
	})
}

// TestMCPConfigRejectsInvalidJSON checks that malformed or non-object JSON fails with mcp-config-invalid and leaves the file unchanged.
func TestMCPConfigRejectsInvalidJSON(t *testing.T) {
	cases := []struct {
		name    string
		content string
	}{
		{name: "syntax error", content: `{"mcpServers": {`},
		{name: "empty file", content: ""},
		{name: "trailing data", content: `{} {}`},
		{name: "array top level", content: `[]`},
		{name: "null top level", content: `null`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), ".mcp.json")
			mcpTestWrite(t, path, []byte(tc.content), 0o644)
			err := mergeMCPConfig(mcpMergeOptions{
				Path:       path,
				ClientName: "merge-train",
				URL:        "http://127.0.0.1:41731/mcp/train",
			})
			if err == nil {
				t.Fatal("mergeMCPConfig succeeded, want error")
			}
			if id := mcpTestIdentifier(err); id != "mcp-config-invalid" {
				t.Fatalf("identifier = %q, want mcp-config-invalid (err=%v)", id, err)
			}
			if !strings.HasPrefix(err.Error(), "mcp-config-invalid: ") {
				t.Errorf("error text %q does not start with identifier", err.Error())
			}
			got, readErr := os.ReadFile(path)
			if readErr != nil {
				t.Fatalf("read %s: %v", path, readErr)
			}
			if string(got) != tc.content {
				t.Errorf("file changed: got %q, want %q", got, tc.content)
			}
		})
	}
}

// TestMCPConfigRejectsNonObjectMCPServers checks that a non-object mcpServers value fails with mcp-config-invalid and leaves the file unchanged.
func TestMCPConfigRejectsNonObjectMCPServers(t *testing.T) {
	cases := []struct {
		name    string
		content string
	}{
		{name: "array", content: `{"mcpServers": []}`},
		{name: "string", content: `{"mcpServers": "x"}`},
		{name: "number", content: `{"mcpServers": 1}`},
		{name: "null", content: `{"mcpServers": null}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), ".mcp.json")
			mcpTestWrite(t, path, []byte(tc.content), 0o644)
			err := mergeMCPConfig(mcpMergeOptions{
				Path:       path,
				ClientName: "merge-train",
				URL:        "http://127.0.0.1:41731/mcp/train",
			})
			if err == nil {
				t.Fatal("mergeMCPConfig succeeded, want error")
			}
			if id := mcpTestIdentifier(err); id != "mcp-config-invalid" {
				t.Fatalf("identifier = %q, want mcp-config-invalid (err=%v)", id, err)
			}
			got, readErr := os.ReadFile(path)
			if readErr != nil {
				t.Fatalf("read %s: %v", path, readErr)
			}
			if string(got) != tc.content {
				t.Errorf("file changed: got %q, want %q", got, tc.content)
			}
		})
	}
}

// TestMCPConfigPermissionErrors checks that unreadable and unwritable .mcp.json targets fail with setup-permission.
func TestMCPConfigPermissionErrors(t *testing.T) {
	t.Run("unreadable file", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("root bypasses file permission checks")
		}
		path := filepath.Join(t.TempDir(), ".mcp.json")
		mcpTestWrite(t, path, []byte(`{}`), 0o600)
		if err := os.Chmod(path, 0); err != nil {
			t.Fatalf("chmod: %v", err)
		}
		t.Cleanup(func() { _ = os.Chmod(path, 0o600) })
		err := mergeMCPConfig(mcpMergeOptions{
			Path:       path,
			ClientName: "merge-train",
			URL:        "http://127.0.0.1:41731/mcp/train",
		})
		if err == nil {
			t.Fatal("mergeMCPConfig succeeded, want error")
		}
		if id := mcpTestIdentifier(err); id != "setup-permission" {
			t.Fatalf("identifier = %q, want setup-permission (err=%v)", id, err)
		}
		if !strings.HasPrefix(err.Error(), "setup-permission: ") {
			t.Errorf("error text %q does not start with identifier", err.Error())
		}
		if !strings.Contains(err.Error(), path) {
			t.Errorf("error text %q does not include path %s", err.Error(), path)
		}
	})

	t.Run("directory target", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), ".mcp.json")
		if err := os.Mkdir(path, 0o755); err != nil {
			t.Fatalf("mkdir: %v", err)
		}
		err := mergeMCPConfig(mcpMergeOptions{
			Path:       path,
			ClientName: "merge-train",
			URL:        "http://127.0.0.1:41731/mcp/train",
		})
		if err == nil {
			t.Fatal("mergeMCPConfig succeeded, want error")
		}
		if id := mcpTestIdentifier(err); id != "setup-permission" {
			t.Fatalf("identifier = %q, want setup-permission (err=%v)", id, err)
		}
	})

	t.Run("unwritable directory", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("root bypasses directory permission checks")
		}
		dir := t.TempDir()
		if err := os.Chmod(dir, 0o555); err != nil {
			t.Fatalf("chmod: %v", err)
		}
		t.Cleanup(func() { _ = os.Chmod(dir, 0o755) })
		path := filepath.Join(dir, ".mcp.json")
		err := mergeMCPConfig(mcpMergeOptions{
			Path:       path,
			ClientName: "merge-train",
			URL:        "http://127.0.0.1:41731/mcp/train",
		})
		if err == nil {
			t.Fatal("mergeMCPConfig succeeded, want error")
		}
		if id := mcpTestIdentifier(err); id != "setup-permission" {
			t.Fatalf("identifier = %q, want setup-permission (err=%v)", id, err)
		}
		if !strings.Contains(err.Error(), path) {
			t.Errorf("error text %q does not include path %s", err.Error(), path)
		}
		if _, statErr := os.Stat(path); !errors.Is(statErr, fs.ErrNotExist) {
			t.Errorf("stat error = %v, want not exist", statErr)
		}
	})

	t.Run("missing directory", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "missing", ".mcp.json")
		err := mergeMCPConfig(mcpMergeOptions{
			Path:       path,
			ClientName: "merge-train",
			URL:        "http://127.0.0.1:41731/mcp/train",
		})
		if err == nil {
			t.Fatal("mergeMCPConfig succeeded, want error")
		}
		if id := mcpTestIdentifier(err); id != "setup-permission" {
			t.Fatalf("identifier = %q, want setup-permission (err=%v)", id, err)
		}
		if !strings.Contains(err.Error(), path) {
			t.Errorf("error text %q does not include path %s", err.Error(), path)
		}
	})
}
