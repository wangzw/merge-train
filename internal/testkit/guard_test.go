package testkit

import (
	"bytes"
	"errors"
	"fmt"
	"go/parser"
	"go/token"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"reflect"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"testing"
)

type guardGoFile struct {
	Path    string
	IsTest  bool
	Imports []string
}

type guardImportReport struct {
	ProductionFiles int
	TestkitFiles    int
	Violations      []string
}

type guardSuiteSpec struct {
	Dir     string
	Package string
	Files   []string
}

var guardSuiteSpecs = []guardSuiteSpec{
	{
		Dir:     "internal/testkit/suites/l1",
		Package: "l1",
		Files: []string{
			"checks_sources_test.go",
			"db_constraints_test.go",
			"failure_evidence_test.go",
			"github_faults_test.go",
			"github_unreachable_test.go",
			"protection_test.go",
			"resources_test.go",
			"doc.go",
		},
	},
	{
		Dir:     "internal/testkit/suites/l2",
		Package: "l2",
		Files: []string{
			"config_reload_test.go",
			"contract_manifest_test.go",
			"doc.go",
			"entry_equivalence_test.go",
			"failure_timeout_test.go",
			"main_test.go",
			"observability_test.go",
			"observe_contract_test.go",
			"observe_metrics_test.go",
			"observe_otel_test.go",
			"performance_timeout_test.go",
			"resources_test.go",
			"retention_test.go",
		},
	},
	{
		Dir:     "internal/testkit/suites/l3",
		Package: "l3",
		Files: []string{
			"accept_failure_test.go",
			"branch_invariants_test.go",
			"cancel_cascade_test.go",
			"concurrent_submit_test.go",
			"crash_recovery_test.go",
			"doc.go",
			"dynamic_targets_test.go",
			"external_change_test.go",
			"host_config_errors_test.go",
			"host_daemon_test.go",
			"host_lifecycle_test.go",
			"isolation_test.go",
			"mcp_reconnect_test.go",
			"mcp_watch_test.go",
			"non_fast_forward_test.go",
			"normal_journey_test.go",
			"pause_resume_test.go",
			"report_performance_test.go",
			"resources_test.go",
			"retry_failure_test.go",
			"unrelated_workflow_test.go",
			"urgent_breakage_test.go",
		},
	},
}

var guardRequiredPlanFiles = []string{
	"internal/train/coverage_l0_state_test.go",
	"internal/train/coverage_l0_linear_test.go",
	"internal/train/coverage_l0_targets_test.go",
	"internal/train/coverage_l0_resources_test.go",
	"internal/train/contract_files_test.go",
	"internal/github/coverage_transport_test.go",
	"internal/github/coverage_ratelimit_test.go",
	"internal/observe/contract_files_test.go",
	"internal/observe/coverage_projection_test.go",
	"internal/metrics/coverage_recorder_test.go",
}

// TestGuardImportBoundaries verifies repository production and testkit import boundaries.
func TestGuardImportBoundaries(t *testing.T) {
	root, modulePath := guardRepoRoot(t)
	report, err := guardCheckImports(root, modulePath)
	if err != nil {
		t.Fatalf("check repository imports: %v", err)
	}
	if report.ProductionFiles == 0 {
		t.Fatal("no production Go files scanned")
	}
	if report.TestkitFiles == 0 {
		t.Fatal("no testkit Go files scanned")
	}
	if len(report.Violations) > 0 {
		t.Fatalf("import boundary violations:\n%s", strings.Join(report.Violations, "\n"))
	}
}

// TestGuardImportBoundaryDetectsViolations verifies synthetic forbidden imports are reported and excluded roots are skipped.
func TestGuardImportBoundaryDetectsViolations(t *testing.T) {
	root := t.TempDir()
	guardWriteTestFile(t, root, "go.mod", "module example.com/mod\n\ngo 1.27.4\n")
	files := map[string]string{
		"internal/foo/prod.go": `package foo
import "example.com/mod/internal/testkit"
`,
		"internal/foo/prod_test.go": `package foo
import "example.com/mod/internal/testkit/github"
`,
		"internal/testkit/fake.go": `package testkit
import "example.com/mod/internal/github"
`,
		"internal/testkit/suites/l1/suite_test.go": `package l1
import "example.com/mod/internal/github"
`,
		"internal/testkit/github/fake.go": `package github
import "example.com/mod/internal/testkit/github"
`,
		".workflow/tools/ignored.go": `package tools
import "example.com/mod/internal/testkit"
`,
		".git/hooks/ignored.go": `package hooks
import "example.com/mod/internal/testkit"
`,
		"internal/testkit/testdata/repo/ignored.go": `package repo
import "example.com/mod/internal/github"
`,
		"vendor/example.com/mod/internal/testkit/ignored.go": `package testkit
import "example.com/mod/internal/testkit"
`,
	}
	for rel, content := range files {
		guardWriteTestFile(t, root, rel, content)
	}
	report, err := guardCheckImports(root, "example.com/mod")
	if err != nil {
		t.Fatalf("check synthetic imports: %v", err)
	}
	want := []string{
		"internal/foo/prod.go imports example.com/mod/internal/testkit",
		"internal/testkit/fake.go imports example.com/mod/internal/github",
		"internal/testkit/suites/l1/suite_test.go imports example.com/mod/internal/github",
	}
	if !reflect.DeepEqual(report.Violations, want) {
		t.Fatalf("violations = %v, want %v", report.Violations, want)
	}
	if report.ProductionFiles != 1 {
		t.Fatalf("production files scanned = %d, want 1", report.ProductionFiles)
	}
	if report.TestkitFiles != 3 {
		t.Fatalf("testkit files scanned = %d, want 3", report.TestkitFiles)
	}
}

// TestGuardFixtureHygiene verifies repository testkit fixtures contain no generated artifacts or git metadata.
func TestGuardFixtureHygiene(t *testing.T) {
	root, _ := guardRepoRoot(t)
	fixtureDirs, err := guardFixtureRoots(root)
	if err != nil {
		t.Fatalf("find fixture directories: %v", err)
	}
	violations, err := guardCheckFixtureArtifacts(root, fixtureDirs)
	if err != nil {
		t.Fatalf("check fixture artifacts: %v", err)
	}
	if len(violations) > 0 {
		t.Fatalf("fixture hygiene violations:\n%s", strings.Join(violations, "\n"))
	}
}

// TestGuardFixtureHygieneDetectsArtifacts verifies fixture scanning reports generated artifacts and git directories.
func TestGuardFixtureHygieneDetectsArtifacts(t *testing.T) {
	cleanRoot := t.TempDir()
	guardWriteTestFile(t, cleanRoot, "internal/testkit/testdata/repos/linear/commits.json", "{\"description\":\"ok\"}\n")
	cleanDirs, err := guardFixtureRoots(cleanRoot)
	if err != nil {
		t.Fatalf("find clean fixture directories: %v", err)
	}
	cleanViolations, err := guardCheckFixtureArtifacts(cleanRoot, cleanDirs)
	if err != nil {
		t.Fatalf("check clean fixtures: %v", err)
	}
	if len(cleanViolations) > 0 {
		t.Fatalf("clean fixture violations = %v, want none", cleanViolations)
	}

	root := t.TempDir()
	guardWriteTestFile(t, root, "internal/testkit/testdata/config/minimal.json", "{\"train\":{}}\n")
	guardWriteTestFile(t, root, "internal/testkit/testdata/config/helper.json", "{\"ok\":true}\n")
	guardWriteTestFile(t, root, "internal/testkit/testdata/repos/linear/.git/HEAD", "ref: refs/heads/main\n")
	guardWriteTestFile(t, root, "internal/testkit/testdata/config/generated.db", "not-a-real-db")
	guardWriteTestFile(t, root, "internal/testkit/testdata/logs/server.log", "started\n")
	guardWriteTestFile(t, root, "internal/testkit/testdata/repos/binary", string([]byte{0x7f, 'E', 'L', 'F', 0, 0, 0}))
	fixtureDirs, err := guardFixtureRoots(root)
	if err != nil {
		t.Fatalf("find dirty fixture directories: %v", err)
	}
	violations, err := guardCheckFixtureArtifacts(root, fixtureDirs)
	if err != nil {
		t.Fatalf("check dirty fixtures: %v", err)
	}
	want := []string{
		"internal/testkit/testdata/config/generated.db: generated artifact (disallowed extension .db)",
		"internal/testkit/testdata/logs/server.log: generated artifact (disallowed extension .log)",
		"internal/testkit/testdata/repos/binary: binary artifact",
		"internal/testkit/testdata/repos/linear/.git: .git directory",
	}
	if !reflect.DeepEqual(violations, want) {
		t.Fatalf("violations = %v, want %v", violations, want)
	}
}

// TestGuardSuiteLayout verifies suite packages and plan test files match the planned layout.
func TestGuardSuiteLayout(t *testing.T) {
	root, _ := guardRepoRoot(t)
	violations, err := guardCheckSuiteStructure(root)
	if err != nil {
		t.Fatalf("check suite layout: %v", err)
	}
	if len(violations) > 0 {
		t.Fatalf("suite layout violations:\n%s", strings.Join(violations, "\n"))
	}
}

// TestGuardSuiteLayoutDetectsDrift verifies missing files, wrong packages and unexpected directories are reported.
func TestGuardSuiteLayoutDetectsDrift(t *testing.T) {
	cleanRoot := t.TempDir()
	guardWriteSyntheticSuiteTree(t, cleanRoot, nil)
	cleanViolations, err := guardCheckSuiteStructure(cleanRoot)
	if err != nil {
		t.Fatalf("check clean synthetic layout: %v", err)
	}
	if len(cleanViolations) > 0 {
		t.Fatalf("clean synthetic layout violations = %v, want none", cleanViolations)
	}

	cases := []struct {
		name  string
		setup func(t *testing.T, root string)
		want  string
	}{
		{
			name: "missing doc file",
			setup: func(t *testing.T, root string) {
				guardWriteSyntheticSuiteTree(t, root, map[string]bool{"internal/testkit/suites/l1/doc.go": true})
			},
			want: "internal/testkit/suites/l1/doc.go: missing required file",
		},
		{
			name: "wrong package",
			setup: func(t *testing.T, root string) {
				guardWriteSyntheticSuiteTree(t, root, nil)
				guardWriteTestFile(t, root, "internal/testkit/suites/l1/doc.go", "package other\n")
			},
			want: "internal/testkit/suites/l1/doc.go: package = other, want l1",
		},
		{
			name: "missing test file",
			setup: func(t *testing.T, root string) {
				guardWriteSyntheticSuiteTree(t, root, map[string]bool{"internal/testkit/suites/l3/normal_journey_test.go": true})
			},
			want: "internal/testkit/suites/l3/normal_journey_test.go: missing required file",
		},
		{
			name: "unexpected suite directory",
			setup: func(t *testing.T, root string) {
				guardWriteSyntheticSuiteTree(t, root, nil)
				guardWriteTestFile(t, root, "internal/testkit/suites/l4/doc.go", "package l4\n")
			},
			want: "internal/testkit/suites: unexpected suite directory l4",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			tc.setup(t, root)
			violations, err := guardCheckSuiteStructure(root)
			if err != nil {
				t.Fatalf("check synthetic layout: %v", err)
			}
			if !guardHasMessage(violations, tc.want) {
				t.Fatalf("violations = %q, want message containing %q", violations, tc.want)
			}
		})
	}
}

func guardRepoRoot(t *testing.T) (string, string) {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}
	root, modulePath, err := guardFindModuleRoot(filepath.Dir(file))
	if err != nil {
		t.Fatalf("locate module root: %v", err)
	}
	return root, modulePath
}

func guardFindModuleRoot(start string) (string, string, error) {
	dir, err := filepath.Abs(start)
	if err != nil {
		return "", "", err
	}
	info, err := os.Stat(dir)
	if err != nil {
		return "", "", err
	}
	if !info.IsDir() {
		dir = filepath.Dir(dir)
	}
	for {
		goMod := filepath.Join(dir, "go.mod")
		data, readErr := os.ReadFile(goMod)
		if readErr == nil {
			modulePath, parseErr := guardParseModulePath(data)
			if parseErr != nil {
				return "", "", fmt.Errorf("%s: %w", goMod, parseErr)
			}
			return dir, modulePath, nil
		}
		if !errors.Is(readErr, fs.ErrNotExist) {
			return "", "", readErr
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", "", fmt.Errorf("go.mod not found above %q", start)
		}
		dir = parent
	}
}

func guardParseModulePath(data []byte) (string, error) {
	for _, line := range strings.Split(string(data), "\n") {
		fields := strings.Fields(line)
		if len(fields) >= 2 && fields[0] == "module" {
			return strings.Trim(fields[1], `"`), nil
		}
	}
	return "", fmt.Errorf("module directive not found")
}

func guardScanGoFiles(root string) ([]guardGoFile, error) {
	var files []guardGoFile
	err := filepath.WalkDir(root, func(current string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() {
			if current != root && guardSkipImportDir(entry.Name()) {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(entry.Name(), ".go") {
			return nil
		}
		rel, err := filepath.Rel(root, current)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		imports, err := guardParseFileImports(current)
		if err != nil {
			return err
		}
		files = append(files, guardGoFile{
			Path:    rel,
			IsTest:  strings.HasSuffix(entry.Name(), "_test.go"),
			Imports: imports,
		})
		return nil
	})
	if err != nil {
		return nil, err
	}
	return files, nil
}

func guardSkipImportDir(name string) bool {
	if strings.HasPrefix(name, ".") {
		return true
	}
	return name == "testdata" || name == "vendor"
}

func guardParseFileImports(filePath string) ([]string, error) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, filePath, nil, parser.ImportsOnly)
	if err != nil {
		return nil, fmt.Errorf("parse imports in %s: %w", filePath, err)
	}
	imports := make([]string, 0, len(file.Imports))
	for _, spec := range file.Imports {
		value, err := strconv.Unquote(spec.Path.Value)
		if err != nil {
			return nil, fmt.Errorf("parse import path in %s: %w", filePath, err)
		}
		imports = append(imports, value)
	}
	return imports, nil
}

func guardWithin(rel, dir string) bool {
	return rel == dir || strings.HasPrefix(rel, dir+"/")
}

func guardCheckImports(root, modulePath string) (guardImportReport, error) {
	var report guardImportReport
	files, err := guardScanGoFiles(root)
	if err != nil {
		return report, err
	}
	testkitRoot := "internal/testkit"
	productionTestkit := modulePath + "/internal/testkit"
	productionGitHub := modulePath + "/internal/github"
	var violations []string
	for _, file := range files {
		inTestkit := guardWithin(file.Path, testkitRoot)
		switch {
		case !file.IsTest && !inTestkit:
			report.ProductionFiles++
			for _, imp := range file.Imports {
				if guardWithin(imp, productionTestkit) {
					violations = append(violations, fmt.Sprintf("%s imports %s", file.Path, imp))
				}
			}
		case inTestkit:
			report.TestkitFiles++
			for _, imp := range file.Imports {
				if guardWithin(imp, productionGitHub) {
					violations = append(violations, fmt.Sprintf("%s imports %s", file.Path, imp))
				}
			}
		}
	}
	sort.Strings(violations)
	report.Violations = violations
	return report, nil
}

func guardFixtureRoots(root string) ([]string, error) {
	testkitDir := filepath.Join(root, "internal", "testkit")
	var roots []string
	err := filepath.WalkDir(testkitDir, func(current string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if !entry.IsDir() {
			return nil
		}
		if current != testkitDir && strings.HasPrefix(entry.Name(), ".") {
			return filepath.SkipDir
		}
		if entry.Name() == "testdata" {
			rel, err := filepath.Rel(root, current)
			if err != nil {
				return err
			}
			roots = append(roots, filepath.ToSlash(rel))
			return filepath.SkipDir
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Strings(roots)
	if len(roots) == 0 {
		return nil, fmt.Errorf("no testdata fixture directories under %s", testkitDir)
	}
	return roots, nil
}

func guardCheckFixtureArtifacts(root string, fixtureDirs []string) ([]string, error) {
	var violations []string
	seen := map[string]bool{}
	for _, relDir := range fixtureDirs {
		dir := filepath.Join(root, filepath.FromSlash(relDir))
		info, err := os.Stat(dir)
		if err != nil {
			return nil, fmt.Errorf("stat fixture directory %s: %w", relDir, err)
		}
		if !info.IsDir() {
			return nil, fmt.Errorf("fixture path %s is not a directory", relDir)
		}
		err = filepath.WalkDir(dir, func(current string, entry fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			rel, err := filepath.Rel(root, current)
			if err != nil {
				return err
			}
			rel = filepath.ToSlash(rel)
			if entry.IsDir() {
				if entry.Name() == ".git" {
					guardAddUniqueViolation(&violations, seen, rel+": .git directory")
					return filepath.SkipDir
				}
				if reason := guardGeneratedDirReason(entry.Name()); reason != "" {
					guardAddUniqueViolation(&violations, seen, fmt.Sprintf("%s: generated directory (%s)", rel, reason))
					return filepath.SkipDir
				}
				return nil
			}
			if entry.Name() == ".git" {
				guardAddUniqueViolation(&violations, seen, rel+": .git file")
				return nil
			}
			if reason := guardGeneratedFileReason(entry.Name()); reason != "" {
				guardAddUniqueViolation(&violations, seen, fmt.Sprintf("%s: generated artifact (%s)", rel, reason))
				return nil
			}
			binary, err := guardIsBinaryFile(current)
			if err != nil {
				return err
			}
			if binary {
				guardAddUniqueViolation(&violations, seen, rel+": binary artifact")
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	sort.Strings(violations)
	return violations, nil
}

func guardAddUniqueViolation(violations *[]string, seen map[string]bool, message string) {
	if seen[message] {
		return
	}
	seen[message] = true
	*violations = append(*violations, message)
}

func guardGeneratedDirReason(name string) string {
	switch name {
	case "__pycache__":
		return "python cache"
	case ".pytest_cache":
		return "pytest cache"
	case ".cache":
		return "cache"
	case "node_modules":
		return "node modules"
	default:
		return ""
	}
}

func guardGeneratedFileReason(name string) string {
	lower := strings.ToLower(name)
	extensions := []string{
		".db", ".db-wal", ".db-shm",
		".sqlite", ".sqlite3", ".sqlite-wal", ".sqlite-shm",
		".wal", ".shm", ".log", ".out", ".test", ".tmp", ".swp", ".swo",
		".o", ".a", ".so", ".dylib", ".exe", ".dll", ".class", ".pyc", ".pyo",
		".pprof", ".prof", ".coverprofile", ".bin",
		".tar", ".gz", ".zip", ".tgz", ".bz2", ".xz",
	}
	for _, ext := range extensions {
		if strings.HasSuffix(lower, ext) {
			return "disallowed extension " + ext
		}
	}
	if lower == "coverage.html" {
		return "coverage artifact"
	}
	return ""
}

func guardIsBinaryFile(filePath string) (bool, error) {
	file, err := os.Open(filePath)
	if err != nil {
		return false, err
	}
	defer file.Close()
	buf := make([]byte, 8192)
	n, err := file.Read(buf)
	if err != nil && !errors.Is(err, io.EOF) {
		return false, err
	}
	return bytes.IndexByte(buf[:n], 0) >= 0, nil
}

func guardFilePackageName(filePath string) (string, error) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, filePath, nil, parser.PackageClauseOnly)
	if err != nil {
		return "", fmt.Errorf("parse package clause in %s: %w", filePath, err)
	}
	return file.Name.Name, nil
}

func guardCheckSuiteStructure(root string) ([]string, error) {
	var violations []string
	suitesRel := "internal/testkit/suites"
	suitesDir := filepath.Join(root, filepath.FromSlash(suitesRel))
	entries, err := os.ReadDir(suitesDir)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return []string{suitesRel + ": missing suite directory"}, nil
		}
		return nil, fmt.Errorf("read suites directory %s: %w", suitesRel, err)
	}
	expectedTiers := map[string]bool{}
	for _, spec := range guardSuiteSpecs {
		expectedTiers[path.Base(spec.Dir)] = true
	}
	for _, entry := range entries {
		if !entry.IsDir() || strings.HasPrefix(entry.Name(), ".") {
			continue
		}
		if !expectedTiers[entry.Name()] {
			violations = append(violations, fmt.Sprintf("%s: unexpected suite directory %s", suitesRel, entry.Name()))
		}
	}
	for _, spec := range guardSuiteSpecs {
		dir := filepath.Join(root, filepath.FromSlash(spec.Dir))
		info, err := os.Stat(dir)
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				violations = append(violations, spec.Dir+": missing suite directory")
				continue
			}
			return nil, fmt.Errorf("stat suite directory %s: %w", spec.Dir, err)
		}
		if !info.IsDir() {
			violations = append(violations, spec.Dir+": suite path is not a directory")
			continue
		}
		required := map[string]bool{}
		for _, name := range spec.Files {
			required[name] = true
		}
		subEntries, err := os.ReadDir(dir)
		if err != nil {
			return nil, fmt.Errorf("read suite directory %s: %w", spec.Dir, err)
		}
		for _, entry := range subEntries {
			if entry.IsDir() {
				violations = append(violations, path.Join(spec.Dir, entry.Name())+": unexpected directory")
				continue
			}
			if strings.HasSuffix(entry.Name(), ".go") && !required[entry.Name()] {
				rel := path.Join(spec.Dir, entry.Name())
				pkg, err := guardFilePackageName(filepath.Join(root, filepath.FromSlash(rel)))
				if err != nil {
					return nil, err
				}
				if pkg != spec.Package {
					violations = append(violations, fmt.Sprintf("%s: package = %s, want %s", rel, pkg, spec.Package))
				}
			}
		}
		for _, name := range spec.Files {
			rel := path.Join(spec.Dir, name)
			full := filepath.Join(root, filepath.FromSlash(rel))
			fileInfo, err := os.Stat(full)
			if err != nil {
				if errors.Is(err, fs.ErrNotExist) {
					violations = append(violations, rel+": missing required file")
					continue
				}
				return nil, fmt.Errorf("stat required file %s: %w", rel, err)
			}
			if fileInfo.IsDir() {
				violations = append(violations, rel+": expected file, found directory")
				continue
			}
			pkg, err := guardFilePackageName(full)
			if err != nil {
				return nil, err
			}
			if pkg != spec.Package {
				violations = append(violations, fmt.Sprintf("%s: package = %s, want %s", rel, pkg, spec.Package))
			}
		}
	}
	for _, rel := range guardRequiredPlanFiles {
		full := filepath.Join(root, filepath.FromSlash(rel))
		fileInfo, err := os.Stat(full)
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				violations = append(violations, rel+": missing required test file")
				continue
			}
			return nil, fmt.Errorf("stat required file %s: %w", rel, err)
		}
		if fileInfo.IsDir() {
			violations = append(violations, rel+": expected file, found directory")
			continue
		}
		pkg, err := guardFilePackageName(full)
		if err != nil {
			return nil, err
		}
		want := path.Base(path.Dir(rel))
		if pkg != want {
			violations = append(violations, fmt.Sprintf("%s: package = %s, want %s", rel, pkg, want))
		}
	}
	sort.Strings(violations)
	return violations, nil
}

func guardWriteSyntheticSuiteTree(t *testing.T, root string, skip map[string]bool) {
	t.Helper()
	for _, spec := range guardSuiteSpecs {
		for _, name := range spec.Files {
			rel := path.Join(spec.Dir, name)
			if skip[rel] {
				continue
			}
			guardWriteTestFile(t, root, rel, "package "+spec.Package+"\n")
		}
	}
	for _, rel := range guardRequiredPlanFiles {
		if skip[rel] {
			continue
		}
		pkg := path.Base(path.Dir(rel))
		guardWriteTestFile(t, root, rel, "package "+pkg+"\n")
	}
}

func guardWriteTestFile(t *testing.T, root, rel, content string) {
	t.Helper()
	full := filepath.Join(root, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		t.Fatalf("create directory for %s: %v", rel, err)
	}
	if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", rel, err)
	}
}

func guardHasMessage(messages []string, want string) bool {
	for _, message := range messages {
		if strings.Contains(message, want) {
			return true
		}
	}
	return false
}
