package host

import (
	"crypto/sha256"
	"encoding/hex"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
)

type fingerprintTestModule struct {
	name string
	fs   fs.FS
}

type fingerprintTestShuffledFS struct {
	base fs.FS
}

func (s fingerprintTestShuffledFS) Open(name string) (fs.File, error) {
	return s.base.Open(name)
}

func (s fingerprintTestShuffledFS) ReadDir(name string) ([]fs.DirEntry, error) {
	entries, err := fs.ReadDir(s.base, name)
	if err != nil {
		return nil, err
	}
	for i, j := 0, len(entries)-1; i < j; i, j = i+1, j-1 {
		entries[i], entries[j] = entries[j], entries[i]
	}
	return entries, nil
}

type fingerprintTestErrorFS struct{}

func (fingerprintTestErrorFS) Open(string) (fs.File, error) {
	return nil, fs.ErrPermission
}

type fingerprintTestExpectedEntry struct {
	module  string
	dialect string
	name    string
	content string
}

func fingerprintTestRegistry(t *testing.T, modules []fingerprintTestModule) *core.Registry {
	t.Helper()
	reg := core.New()
	for _, module := range modules {
		reg.Register(core.Module{
			Name:      module.name,
			Resources: []any{db.Migrations{FS: module.fs}},
		})
	}
	return reg
}

func fingerprintTestDigest(entries []fingerprintTestExpectedEntry) string {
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
		digest.Write([]byte(entry.content))
		digest.Write([]byte{0})
	}
	return "sha256:" + hex.EncodeToString(digest.Sum(nil))
}

func fingerprintTestSingle(t *testing.T, module, dialect, filename, content string) string {
	t.Helper()
	fsys := fstest.MapFS{
		path.Join(dialect, filename): &fstest.MapFile{Data: []byte(content)},
	}
	reg := fingerprintTestRegistry(t, []fingerprintTestModule{{name: module, fs: fsys}})
	fingerprint, err := computeFingerprint(reg)
	if err != nil {
		t.Fatalf("computeFingerprint() error = %v", err)
	}
	return fingerprint
}

// TestFingerprintOrderIndependentAndExact checks module, dialect and file ordering and the exact hash input format.
func TestFingerprintOrderIndependentAndExact(t *testing.T) {
	alphaFS := fstest.MapFS{
		"sqlite/0001_init.sql": &fstest.MapFile{Data: []byte("CREATE TABLE alpha (id INTEGER);\n")},
	}
	trainFS := fstest.MapFS{
		"postgres/0001_init.sql": &fstest.MapFile{Data: []byte("CREATE TABLE train_pg (id BIGINT);\n")},
		"sqlite/0001_init.sql":   &fstest.MapFile{Data: []byte("CREATE TABLE train (id INTEGER);\n")},
		"sqlite/0002_more.sql":   &fstest.MapFile{Data: []byte("ALTER TABLE train ADD COLUMN name TEXT;\n")},
	}

	expected := fingerprintTestDigest([]fingerprintTestExpectedEntry{
		{module: "alpha", dialect: "sqlite", name: "0001_init.sql", content: "CREATE TABLE alpha (id INTEGER);\n"},
		{module: "train", dialect: "postgres", name: "0001_init.sql", content: "CREATE TABLE train_pg (id BIGINT);\n"},
		{module: "train", dialect: "sqlite", name: "0001_init.sql", content: "CREATE TABLE train (id INTEGER);\n"},
		{module: "train", dialect: "sqlite", name: "0002_more.sql", content: "ALTER TABLE train ADD COLUMN name TEXT;\n"},
	})

	first := fingerprintTestRegistry(t, []fingerprintTestModule{
		{name: "train", fs: fingerprintTestShuffledFS{base: trainFS}},
		{name: "alpha", fs: fingerprintTestShuffledFS{base: alphaFS}},
	})
	second := fingerprintTestRegistry(t, []fingerprintTestModule{
		{name: "alpha", fs: alphaFS},
		{name: "train", fs: trainFS},
	})

	firstFingerprint, err := computeFingerprint(first)
	if err != nil {
		t.Fatalf("computeFingerprint(first) error = %v", err)
	}
	secondFingerprint, err := computeFingerprint(second)
	if err != nil {
		t.Fatalf("computeFingerprint(second) error = %v", err)
	}
	if firstFingerprint != secondFingerprint {
		t.Errorf("fingerprints differ across traversal orders: %q != %q", firstFingerprint, secondFingerprint)
	}
	if firstFingerprint != expected {
		t.Errorf("fingerprint = %q, want %q", firstFingerprint, expected)
	}
	if !strings.HasPrefix(firstFingerprint, "sha256:") {
		t.Errorf("fingerprint %q lacks sha256: prefix", firstFingerprint)
	}
	if decoded, err := hex.DecodeString(strings.TrimPrefix(firstFingerprint, "sha256:")); err != nil || len(decoded) != sha256.Size {
		t.Errorf("fingerprint hash = %q, want 64 hex characters: %v", firstFingerprint, err)
	}
}

// TestFingerprintChanges checks that filename, content, module name and dialect all affect the fingerprint.
func TestFingerprintChanges(t *testing.T) {
	base := fingerprintTestSingle(t, "train", "sqlite", "0001_init.sql", "CREATE TABLE t (id INTEGER);\n")
	cases := []struct {
		name     string
		module   string
		dialect  string
		filename string
		content  string
	}{
		{name: "filename", module: "train", dialect: "sqlite", filename: "0002_init.sql", content: "CREATE TABLE t (id INTEGER);\n"},
		{name: "content", module: "train", dialect: "sqlite", filename: "0001_init.sql", content: "CREATE TABLE t (id INTEGER, name TEXT);\n"},
		{name: "module", module: "other", dialect: "sqlite", filename: "0001_init.sql", content: "CREATE TABLE t (id INTEGER);\n"},
		{name: "dialect", module: "train", dialect: "postgres", filename: "0001_init.sql", content: "CREATE TABLE t (id INTEGER);\n"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := fingerprintTestSingle(t, tc.module, tc.dialect, tc.filename, tc.content)
			if got == base {
				t.Errorf("fingerprint for changed %s = %q, want a different value from %q", tc.name, got, base)
			}
		})
	}
}

// TestFingerprintEmptyAndNilResources checks the empty migration set and skipped nil filesystems.
func TestFingerprintEmptyAndNilResources(t *testing.T) {
	empty, err := computeFingerprint(core.New())
	if err != nil {
		t.Fatalf("computeFingerprint(empty) error = %v", err)
	}
	wantEmpty := "sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	if empty != wantEmpty {
		t.Errorf("empty fingerprint = %q, want %q", empty, wantEmpty)
	}

	reg := core.New()
	reg.Register(core.Module{
		Name:      "train",
		Resources: []any{db.Migrations{FS: nil}},
	})
	withNil, err := computeFingerprint(reg)
	if err != nil {
		t.Fatalf("computeFingerprint(nil FS) error = %v", err)
	}
	if withNil != wantEmpty {
		t.Errorf("nil FS fingerprint = %q, want %q", withNil, wantEmpty)
	}
}

// TestFingerprintReadWrite checks fingerprint file creation, newline handling and missing or empty reads.
func TestFingerprintReadWrite(t *testing.T) {
	dir := t.TempDir()
	fingerprintPath := filepath.Join(dir, "schema.fingerprint")

	got, exists, err := readFingerprint(fingerprintPath)
	if err != nil || exists || got != "" {
		t.Fatalf("readFingerprint(missing) = (%q, %v, %v), want (\"\", false, nil)", got, exists, err)
	}

	if err := writeFingerprint(fingerprintPath, "sha256:abc"); err != nil {
		t.Fatalf("writeFingerprint() error = %v", err)
	}
	raw, err := os.ReadFile(fingerprintPath)
	if err != nil {
		t.Fatalf("reading written fingerprint: %v", err)
	}
	if string(raw) != "sha256:abc\n" {
		t.Errorf("fingerprint file content = %q, want %q", string(raw), "sha256:abc\n")
	}
	got, exists, err = readFingerprint(fingerprintPath)
	if err != nil || !exists || got != "sha256:abc" {
		t.Errorf("readFingerprint() = (%q, %v, %v), want (%q, true, nil)", got, exists, err, "sha256:abc")
	}

	if err := writeFingerprint(fingerprintPath, "sha256:def\n"); err != nil {
		t.Fatalf("writeFingerprint(newline) error = %v", err)
	}
	raw, err = os.ReadFile(fingerprintPath)
	if err != nil {
		t.Fatalf("reading rewritten fingerprint: %v", err)
	}
	if string(raw) != "sha256:def\n" {
		t.Errorf("fingerprint file content after newline input = %q, want %q", string(raw), "sha256:def\n")
	}

	emptyPath := filepath.Join(dir, "empty.fingerprint")
	if err := os.WriteFile(emptyPath, nil, 0o644); err != nil {
		t.Fatalf("creating empty fingerprint: %v", err)
	}
	got, exists, err = readFingerprint(emptyPath)
	if err != nil || !exists || got != "" {
		t.Errorf("readFingerprint(empty) = (%q, %v, %v), want (\"\", true, nil)", got, exists, err)
	}

	blankPath := filepath.Join(dir, "blank.fingerprint")
	if err := os.WriteFile(blankPath, []byte("\n"), 0o644); err != nil {
		t.Fatalf("creating blank fingerprint: %v", err)
	}
	got, exists, err = readFingerprint(blankPath)
	if err != nil || !exists || got != "" {
		t.Errorf("readFingerprint(blank) = (%q, %v, %v), want (\"\", true, nil)", got, exists, err)
	}

	if err := writeFingerprint(filepath.Join(dir, "missing-dir", "schema.fingerprint"), "sha256:abc"); err == nil {
		t.Error("writeFingerprint() into missing directory succeeded, want error")
	}
}

// TestFingerprintReadErrors checks that filesystem read failures surface as errors.
func TestFingerprintReadErrors(t *testing.T) {
	reg := fingerprintTestRegistry(t, []fingerprintTestModule{
		{name: "train", fs: fingerprintTestErrorFS{}},
	})
	if _, err := computeFingerprint(reg); err == nil {
		t.Fatal("computeFingerprint() error = nil, want filesystem error")
	}
}
