package testkit

import (
	"go/build"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"testing"
)

type scannedFileImports struct {
	Path    string
	Imports []string
}

// TestProductionPackagesDoNotImportTestkit checks that non-test Go files
// outside internal/testkit never import internal/testkit or its subpackages.
func TestProductionPackagesDoNotImportTestkit(t *testing.T) {
	root, modulePath := testkitModuleInfo(t)
	testkitPath := modulePath + "/internal/testkit"
	files, err := scanGoImports(root, func(rel string, isTest bool) bool {
		if isTest {
			return false
		}
		return rel != "internal/testkit" && !strings.HasPrefix(rel, "internal/testkit/")
	})
	if err != nil {
		t.Fatalf("scan repository Go imports: %v", err)
	}
	if len(files) == 0 {
		t.Fatal("no production Go files scanned")
	}
	violations := findForbiddenImports(files, func(imp string) bool {
		return imp == testkitPath || strings.HasPrefix(imp, testkitPath+"/")
	})
	if len(violations) > 0 {
		t.Fatalf("production files import internal/testkit:\n%s", strings.Join(violations, "\n"))
	}
}

// TestTestkitDoesNotImportProductionGitHub checks that no Go file under
// internal/testkit imports production internal/github.
func TestTestkitDoesNotImportProductionGitHub(t *testing.T) {
	root, modulePath := testkitModuleInfo(t)
	testkitDir := filepath.Join(root, "internal", "testkit")
	prodGitHub := modulePath + "/internal/github"
	files, err := scanGoImports(testkitDir, func(string, bool) bool { return true })
	if err != nil {
		t.Fatalf("scan testkit Go imports: %v", err)
	}
	if len(files) == 0 {
		t.Fatal("no Go files scanned under internal/testkit")
	}
	violations := findForbiddenImports(files, func(imp string) bool {
		return imp == prodGitHub || strings.HasPrefix(imp, prodGitHub+"/")
	})
	if len(violations) > 0 {
		t.Fatalf("testkit imports production internal/github:\n%s", strings.Join(violations, "\n"))
	}
}

// TestImportGuardDetectsViolations checks that the import scanner reports
// forbidden production-to-testkit and testkit-to-production imports.
func TestImportGuardDetectsViolations(t *testing.T) {
	root := t.TempDir()
	files := map[string]string{
		"pkg/prod.go": `package pkg
import "example.com/mod/internal/testkit"
`,
		"pkg/good.go": `package pkg
import "fmt"
`,
		"pkg/prod_test.go": `package pkg_test
import "example.com/mod/internal/testkit/github"
`,
		"internal/testkit/sub/fake.go": `package sub
import (
	"example.com/mod/internal/github"
	"example.com/mod/internal/testkit/github"
)
`,
	}
	writeSyntheticGoFiles(t, root, files)

	production, err := scanGoImports(root, func(rel string, isTest bool) bool {
		return !isTest && rel != "internal/testkit" && !strings.HasPrefix(rel, "internal/testkit/")
	})
	if err != nil {
		t.Fatalf("scan synthetic repository: %v", err)
	}
	productionViolations := findForbiddenImports(production, func(imp string) bool {
		return imp == "example.com/mod/internal/testkit" || strings.HasPrefix(imp, "example.com/mod/internal/testkit/")
	})
	wantProduction := []string{"pkg/prod.go imports example.com/mod/internal/testkit"}
	if !reflect.DeepEqual(productionViolations, wantProduction) {
		t.Fatalf("production violations = %v, want %v", productionViolations, wantProduction)
	}

	testkitFiles, err := scanGoImports(filepath.Join(root, "internal", "testkit"), func(string, bool) bool { return true })
	if err != nil {
		t.Fatalf("scan synthetic testkit: %v", err)
	}
	testkitViolations := findForbiddenImports(testkitFiles, func(imp string) bool {
		return imp == "example.com/mod/internal/github" || strings.HasPrefix(imp, "example.com/mod/internal/github/")
	})
	wantTestkit := []string{"sub/fake.go imports example.com/mod/internal/github"}
	if !reflect.DeepEqual(testkitViolations, wantTestkit) {
		t.Fatalf("testkit violations = %v, want %v", testkitViolations, wantTestkit)
	}
}

// TestTestkitImportsFollowAllowlist checks that every Go file under internal/testkit
// imports only the standard library or this module's internal/testkit packages.
func TestTestkitImportsFollowAllowlist(t *testing.T) {
	root, modulePath := testkitModuleInfo(t)
	testkitDir := filepath.Join(root, "internal", "testkit")
	files, err := scanGoImports(testkitDir, func(string, bool) bool { return true })
	if err != nil {
		t.Fatalf("scan testkit Go imports: %v", err)
	}
	if len(files) == 0 {
		t.Fatal("no Go files scanned under internal/testkit")
	}
	violations := findDisallowedTestkitImports(files, modulePath)
	if len(violations) > 0 {
		t.Fatalf("testkit imports packages outside the allowlist:\n%s", strings.Join(violations, "\n"))
	}
}

// TestImportGuardAllowlistRejectsProductionAndThirdParty checks that the testkit
// import allowlist accepts standard library and testkit packages while rejecting
// other module packages and third-party imports.
func TestImportGuardAllowlistRejectsProductionAndThirdParty(t *testing.T) {
	root := t.TempDir()
	modulePath := "example.com/mod"
	files := map[string]string{
		"internal/testkit/allowed/stdlib.go": `package allowed
import "fmt"
var _ = fmt.Sprint
`,
		"internal/testkit/allowed/stdlib_test.go": `package allowed
import "testing"
var _ = testing.Short
`,
		"internal/testkit/allowed/testkit.go": `package allowed
import (
	"example.com/mod/internal/testkit/github"
	"example.com/mod/internal/testkit/repo"
)
var _ = github.FakeGitHub{}
var _ = repo.Repo{}
`,
		"internal/testkit/bad/cmd_package.go": `package bad
import "example.com/mod/cmd/train"
`,
		"internal/testkit/bad/module_root.go": `package bad
import "example.com/mod"
`,
		"internal/testkit/bad/other_package.go": `package bad
import "example.com/mod/internal/github"
`,
		"internal/testkit/bad/prefix_sibling.go": `package bad
import "example.com/mod/internal/testkitassert"
`,
		"internal/testkit/bad/third_party.go": `package bad
import "github.com/vislake/speed/pkg/config"
`,
		"internal/testkit/bad/third_party_test.go": `package bad
import "gopkg.in/yaml.v3"
`,
	}
	writeSyntheticGoFiles(t, root, files)

	testkitFiles, err := scanGoImports(filepath.Join(root, "internal", "testkit"), func(string, bool) bool { return true })
	if err != nil {
		t.Fatalf("scan synthetic testkit: %v", err)
	}
	got := findDisallowedTestkitImports(testkitFiles, modulePath)
	want := []string{
		"bad/cmd_package.go imports example.com/mod/cmd/train",
		"bad/module_root.go imports example.com/mod",
		"bad/other_package.go imports example.com/mod/internal/github",
		"bad/prefix_sibling.go imports example.com/mod/internal/testkitassert",
		"bad/third_party_test.go imports gopkg.in/yaml.v3",
	}
	sort.Strings(got)
	sort.Strings(want)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("allowlist violations = %v, want %v", got, want)
	}
}

func testkitModuleInfo(t *testing.T) (string, string) {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}
	root := filepath.Dir(filepath.Dir(filepath.Dir(file)))
	data, err := os.ReadFile(filepath.Join(root, "go.mod"))
	if err != nil {
		t.Fatalf("read go.mod: %v", err)
	}
	for _, line := range strings.Split(string(data), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 2 && fields[0] == "module" {
			return root, fields[1]
		}
	}
	t.Fatalf("no module directive in %s", filepath.Join(root, "go.mod"))
	return "", ""
}

func scanGoImports(root string, include func(rel string, isTest bool) bool) ([]scannedFileImports, error) {
	var files []scannedFileImports
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			if path != root && skipImportScanDir(entry.Name()) {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(entry.Name(), ".go") {
			return nil
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		isTest := strings.HasSuffix(entry.Name(), "_test.go")
		if !include(rel, isTest) {
			return nil
		}
		imports, err := parseGoImports(path)
		if err != nil {
			return err
		}
		files = append(files, scannedFileImports{Path: rel, Imports: imports})
		return nil
	})
	return files, err
}

func skipImportScanDir(name string) bool {
	return strings.HasPrefix(name, ".") || name == "testdata" || name == "vendor"
}

func parseGoImports(path string) ([]string, error) {
	file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.ImportsOnly)
	if err != nil {
		return nil, err
	}
	imports := make([]string, 0, len(file.Imports))
	for _, spec := range file.Imports {
		value, err := strconv.Unquote(spec.Path.Value)
		if err != nil {
			return nil, err
		}
		imports = append(imports, value)
	}
	return imports, nil
}

func findForbiddenImports(files []scannedFileImports, forbidden func(string) bool) []string {
	var violations []string
	for _, file := range files {
		for _, imp := range file.Imports {
			if forbidden(imp) {
				violations = append(violations, file.Path+" imports "+imp)
			}
		}
	}
	return violations
}

func findDisallowedTestkitImports(files []scannedFileImports, modulePath string) []string {
	var violations []string
	for _, file := range files {
		for _, imp := range file.Imports {
			if !testkitImportAllowed(imp, modulePath) {
				violations = append(violations, file.Path+" imports "+imp)
			}
		}
	}
	return violations
}

func testkitImportAllowed(imp, modulePath string) bool {
	testkitRoot := modulePath + "/internal/testkit"
	if imp == testkitRoot || strings.HasPrefix(imp, testkitRoot+"/") {
		return true
	}
	if imp == modulePath || strings.HasPrefix(imp, modulePath+"/") {
		if strings.HasPrefix(imp, testkitRoot) {
			return false
		}
		if imp == modulePath+"/internal/github" || strings.HasPrefix(imp, modulePath+"/internal/github/") {
			return false
		}
		return strings.HasPrefix(imp, modulePath+"/internal/")
	}
	for _, allowed := range []string{
		"github.com/vislake/speed/pkg",
		"github.com/modelcontextprotocol/go-sdk",
		"github.com/google/jsonschema-go",
		"gorm.io/gorm",
		"go.yaml.in/yaml/v3",
		"go.opentelemetry.io/otel",
	} {
		if imp == allowed || strings.HasPrefix(imp, allowed+"/") {
			return true
		}
	}
	return isStandardLibraryImport(imp)
}

func isStandardLibraryImport(imp string) bool {
	if imp == "" || strings.HasPrefix(imp, ".") || strings.HasPrefix(imp, "internal/") || strings.HasPrefix(imp, "vendor/") {
		return false
	}
	first, _, _ := strings.Cut(imp, "/")
	if strings.Contains(first, ".") {
		return false
	}
	pkg, err := build.Default.Import(imp, "", build.FindOnly)
	return err == nil && pkg.Goroot
}

func writeSyntheticGoFiles(t *testing.T, root string, files map[string]string) {
	t.Helper()
	for name, content := range files {
		full := filepath.Join(root, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatalf("create synthetic package directory: %v", err)
		}
		if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
			t.Fatalf("write synthetic Go file: %v", err)
		}
	}
}
