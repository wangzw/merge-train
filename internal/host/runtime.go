package host

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
)

type runtimeRecord struct {
	PID       int    `json:"pid"`
	Project   string `json:"project"`
	Address   string `json:"address"`
	MCPURL    string `json:"mcp_url"`
	StartedAt string `json:"started_at"`
	Version   string `json:"version"`
}

func writeRuntimeRecord(paths runtimePaths, rec runtimeRecord) error {
	data, err := json.MarshalIndent(rec, "", "  ")
	if err != nil {
		return fmt.Errorf("encode runtime record: %w", err)
	}
	data = append(data, '\n')
	tmp, err := os.CreateTemp(paths.Dir, ".runtime.json-*")
	if err != nil {
		return fmt.Errorf("create runtime record temp file: %w", err)
	}
	tmpName := tmp.Name()
	if err := writeAndCloseTemp(tmp, data); err != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("write runtime record: %w", err)
	}
	if err := os.Rename(tmpName, paths.Runtime); err != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("replace runtime record %s: %w", paths.Runtime, err)
	}
	return nil
}

func removeRuntimeRecord(paths runtimePaths) error {
	if err := os.Remove(paths.Runtime); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove runtime record %s: %w", paths.Runtime, err)
	}
	return nil
}

func writeAndCloseTemp(tmp *os.File, data []byte) error {
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Chmod(0o644); err != nil {
		_ = tmp.Close()
		return err
	}
	return tmp.Close()
}
