package testkit

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

func nextArtifactSequence(root, pkg, test string) (int, error) {
	dir := filepath.Join(root, pkg, test)
	entries, err := os.ReadDir(dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 1, nil
		}
		return 0, fmt.Errorf("listing artifact directory %s: %w", dir, err)
	}
	next := 1
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		sequence, err := strconv.Atoi(entry.Name())
		if err != nil {
			continue
		}
		if sequence >= next {
			next = sequence + 1
		}
	}
	return next, nil
}

func sanitizeArtifactPart(part string) string {
	part = strings.ReplaceAll(part, "/", "_")
	part = strings.ReplaceAll(part, "\\", "_")
	part = strings.TrimSpace(part)
	if part == "" || part == "." || part == ".." {
		return "unknown"
	}
	return part
}

func (h *Harness) copyArtifacts() error {
	root := os.Getenv("MERGE_TRAIN_TEST_ARTIFACTS")
	if root == "" {
		return nil
	}
	packageName := sanitizeArtifactPart(h.packageTag)
	testName := sanitizeArtifactPart(h.t.Name())
	sequence, err := nextArtifactSequence(root, packageName, testName)
	if err != nil {
		return err
	}
	dest := filepath.Join(root, packageName, testName, strconv.Itoa(sequence))
	if err := os.MkdirAll(dest, 0o755); err != nil {
		return fmt.Errorf("creating artifact directory %s: %w", dest, err)
	}
	var errs []error

	if _, err := os.Stat(h.stateDB); err == nil {
		if err := copyFile(h.stateDB, filepath.Join(dest, "state.db")); err != nil {
			errs = append(errs, err)
		}
		for _, suffix := range []string{"-wal", "-shm"} {
			source := h.stateDB + suffix
			if _, err := os.Stat(source); err == nil {
				if err := copyFile(source, filepath.Join(dest, "state.db"+suffix)); err != nil {
					errs = append(errs, err)
				}
			}
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		errs = append(errs, fmt.Errorf("inspecting state database: %w", err))
	}

	if info, err := os.Stat(h.logsDir); err == nil && info.IsDir() {
		if err := copyDirectory(h.logsDir, filepath.Join(dest, "logs")); err != nil {
			errs = append(errs, err)
		}
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
		errs = append(errs, fmt.Errorf("inspecting logs directory: %w", err))
	}

	if h.fake != nil {
		requests := h.fake.Requests()
		for i := range requests {
			if requests[i].Headers == nil {
				continue
			}
			requests[i].Headers = requests[i].Headers.Clone()
			for _, name := range []string{"Authorization", "Proxy-Authorization", "Cookie"} {
				requests[i].Headers.Del(name)
			}
		}
		data, err := json.MarshalIndent(requests, "", "  ")
		if err != nil {
			errs = append(errs, fmt.Errorf("encoding fake GitHub requests: %w", err))
		} else if err := os.WriteFile(filepath.Join(dest, "fake-requests.json"), append(data, '\n'), 0o644); err != nil {
			errs = append(errs, fmt.Errorf("writing fake GitHub requests: %w", err))
		}
	}

	if _, err := os.Stat(h.stateDB); err == nil {
		ctx, cancel := context.WithTimeout(context.Background(), h.opt.timeout)
		_, rawEvents, queryErr := h.readEventTail(ctx, eventTailLimit)
		cancel()
		if queryErr != nil {
			errs = append(errs, fmt.Errorf("reading event tail: %w", queryErr))
		} else {
			if rawEvents == nil {
				rawEvents = []json.RawMessage{}
			}
			data, err := json.MarshalIndent(rawEvents, "", "  ")
			if err != nil {
				errs = append(errs, fmt.Errorf("encoding event tail: %w", err))
			} else if err := os.WriteFile(filepath.Join(dest, "events-tail.json"), append(data, '\n'), 0o644); err != nil {
				errs = append(errs, fmt.Errorf("writing event tail: %w", err))
			}
		}
	}

	if err := os.WriteFile(filepath.Join(dest, "diagnostics.txt"), []byte(h.diagnostics()), 0o644); err != nil {
		errs = append(errs, fmt.Errorf("writing diagnostics: %w", err))
	}
	return errors.Join(errs...)
}

func copyFile(source, dest string) error {
	in, err := os.Open(source)
	if err != nil {
		return fmt.Errorf("opening artifact source %s: %w", source, err)
	}
	defer func() { _ = in.Close() }()
	info, err := in.Stat()
	if err != nil {
		return fmt.Errorf("inspecting artifact source %s: %w", source, err)
	}
	out, err := os.OpenFile(dest, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, info.Mode().Perm())
	if err != nil {
		return fmt.Errorf("creating artifact %s: %w", dest, err)
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		return fmt.Errorf("copying %s to %s: %w", source, dest, err)
	}
	if err := out.Close(); err != nil {
		return fmt.Errorf("closing artifact %s: %w", dest, err)
	}
	return nil
}

func copyDirectory(source, dest string) error {
	if err := os.MkdirAll(dest, 0o755); err != nil {
		return fmt.Errorf("creating artifact directory %s: %w", dest, err)
	}
	entries, err := os.ReadDir(source)
	if err != nil {
		return fmt.Errorf("reading directory %s: %w", source, err)
	}
	for _, entry := range entries {
		sourcePath := filepath.Join(source, entry.Name())
		destPath := filepath.Join(dest, entry.Name())
		if entry.IsDir() {
			if err := copyDirectory(sourcePath, destPath); err != nil {
				return err
			}
			continue
		}
		if err := copyFile(sourcePath, destPath); err != nil {
			return err
		}
	}
	return nil
}
