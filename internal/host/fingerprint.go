package host

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"slices"
	"strconv"
	"strings"

	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
)

type migrationFingerprintEntry struct {
	module  string
	dialect string
	name    string
	content []byte
}

func computeFingerprint(reg *core.Registry) (string, error) {
	var entries []migrationFingerprintEntry
	for _, resource := range core.Resources[db.Migrations](reg) {
		if resource.Value.FS == nil {
			continue
		}
		dialects, err := fs.ReadDir(resource.Value.FS, ".")
		if err != nil {
			return "", fmt.Errorf("listing migration dialects of module %q: %w", resource.Module, err)
		}
		for _, dialectEntry := range dialects {
			if !dialectEntry.IsDir() {
				continue
			}
			dialect := dialectEntry.Name()
			files, err := fs.ReadDir(resource.Value.FS, dialect)
			if err != nil {
				return "", fmt.Errorf("listing %q migrations of module %q: %w", dialect, resource.Module, err)
			}
			for _, fileEntry := range files {
				if fileEntry.IsDir() {
					continue
				}
				content, err := fs.ReadFile(resource.Value.FS, path.Join(dialect, fileEntry.Name()))
				if err != nil {
					return "", fmt.Errorf("reading migration %q of module %q: %w", fileEntry.Name(), resource.Module, err)
				}
				entries = append(entries, migrationFingerprintEntry{
					module:  resource.Module,
					dialect: dialect,
					name:    fileEntry.Name(),
					content: content,
				})
			}
		}
	}
	slices.SortFunc(entries, func(a, b migrationFingerprintEntry) int {
		if c := strings.Compare(a.module, b.module); c != 0 {
			return c
		}
		if c := strings.Compare(a.dialect, b.dialect); c != 0 {
			return c
		}
		if c := strings.Compare(a.name, b.name); c != 0 {
			return c
		}
		return bytes.Compare(a.content, b.content)
	})

	digest := sha256.New()
	for _, entry := range entries {
		digest.Write([]byte(entry.module))
		digest.Write([]byte{0})
		digest.Write([]byte(entry.dialect))
		digest.Write([]byte{0})
		digest.Write([]byte(entry.name))
		digest.Write([]byte{0})
		digest.Write([]byte(strconv.Itoa(len(entry.content))))
		digest.Write([]byte{0})
		digest.Write(entry.content)
		digest.Write([]byte{0})
	}
	return "sha256:" + hex.EncodeToString(digest.Sum(nil)), nil
}

func readFingerprint(path string) (string, bool, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", false, nil
		}
		return "", false, err
	}
	return strings.TrimSpace(string(data)), true, nil
}

func writeFingerprint(path, fingerprint string) error {
	content := strings.TrimRight(fingerprint, "\r\n") + "\n"
	return os.WriteFile(path, []byte(content), 0o644)
}
