package loza_test

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/astraive/loza/spec/generated/go/contract"
)

type markdownCodeBlock struct {
	Lang      string
	StartLine int
	Heading   string
	Content   string
}

func goSDKRepoRoot(t *testing.T) string {
	t.Helper()
	_, testFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("could not locate test source")
	}
	return filepath.Clean(filepath.Join(filepath.Dir(testFile), "..", ".."))
}

func extractMarkdownCodeBlocks(t *testing.T, relPath, markdown string) []markdownCodeBlock {
	t.Helper()
	document := strings.ReplaceAll(markdown, "\r\n", "\n")
	lines := strings.Split(document, "\n")

	var blocks []markdownCodeBlock
	var current []string
	inBlock := false
	lang := ""
	startLine := 0
	currentHeading := ""

	for i, line := range lines {
		trimmed := strings.TrimSpace(line)
		if !inBlock && strings.HasPrefix(trimmed, "#") {
			currentHeading = trimmed
		}
		if !inBlock && strings.HasPrefix(trimmed, "```") {
			inBlock = true
			lang = strings.TrimSpace(strings.TrimPrefix(trimmed, "```"))
			startLine = i + 1
			current = nil
			continue
		}
		if inBlock && trimmed == "```" {
			blocks = append(blocks, markdownCodeBlock{
				Lang:      lang,
				StartLine: startLine,
				Heading:   currentHeading,
				Content:   strings.Join(current, "\n"),
			})
			inBlock = false
			lang = ""
			current = nil
			continue
		}
		if inBlock {
			current = append(current, line)
		}
	}
	if inBlock {
		t.Fatalf("%s:%d: unclosed %q code block", relPath, startLine, lang)
	}
	return blocks
}

func hasNonTestGoPackage(dir string) (bool, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false, err
	}
	fset := token.NewFileSet()
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		parsed, err := parser.ParseFile(fset, filepath.Join(dir, name), nil, parser.PackageClauseOnly)
		if err != nil {
			return false, err
		}
		if parsed.Name != nil && parsed.Name.Name != "" {
			return true, nil
		}
	}
	return false, nil
}

func TestGoSDKDocsInstallTargets(t *testing.T) {
	repoRoot := goSDKRepoRoot(t)
	readmePath := filepath.Join(repoRoot, "sdks", "go", "README.md")
	raw, err := os.ReadFile(readmePath)
	if err != nil {
		t.Fatalf("read sdks/go/README.md: %v", err)
	}

	const modulePrefix = "github.com/astraive/loza/sdks/go"
	goGetRe := regexp.MustCompile(`(?m)^\s*go\s+get\s+(\S+)`)
	blocks := extractMarkdownCodeBlocks(t, "sdks/go/README.md", string(raw))

	var targets []string
	for _, block := range blocks {
		if block.Lang != "bash" && block.Lang != "sh" {
			continue
		}
		for _, m := range goGetRe.FindAllStringSubmatch(block.Content, -1) {
			targets = append(targets, m[1])
		}
	}
	if len(targets) < 3 {
		t.Fatalf("sdks/go/README.md: expected at least 3 go get targets, found %d (%v)", len(targets), targets)
	}

	sdkDir := filepath.Join(repoRoot, "sdks", "go")
	for _, target := range targets {
		if !strings.HasPrefix(target, modulePrefix) {
			t.Errorf("sdks/go/README.md: unexpected go get target %q (must start with %s)", target, modulePrefix)
			continue
		}
		rel := strings.TrimPrefix(target, modulePrefix)
		rel = strings.TrimPrefix(rel, "/")

		if strings.HasSuffix(rel, "/...") || rel == "..." {
			baseRel := strings.TrimSuffix(rel, "/...")
			if baseRel == "..." {
				baseRel = ""
			}
			searchRoot := filepath.Join(sdkDir, filepath.FromSlash(baseRel))
			foundPackages := 0
			walkErr := filepath.WalkDir(searchRoot, func(path string, d fs.DirEntry, err error) error {
				if err != nil {
					return err
				}
				if !d.IsDir() {
					return nil
				}
				if path != searchRoot && (strings.HasPrefix(d.Name(), ".") || d.Name() == "testdata") {
					return filepath.SkipDir
				}
				ok, parseErr := hasNonTestGoPackage(path)
				if parseErr != nil {
					return parseErr
				}
				if ok {
					foundPackages++
				}
				return nil
			})
			if walkErr != nil {
				t.Errorf("sdks/go/README.md: go get target %q walk failed: %v", target, walkErr)
				continue
			}
			if foundPackages == 0 {
				t.Errorf("sdks/go/README.md: go get target %q does not resolve any Go packages under %s", target, searchRoot)
			}
			continue
		}

		pkgDir := filepath.Join(sdkDir, filepath.FromSlash(rel))
		ok, parseErr := hasNonTestGoPackage(pkgDir)
		if parseErr != nil {
			t.Errorf("sdks/go/README.md: go get target %q cannot be inspected at %s: %v", target, pkgDir, parseErr)
			continue
		}
		if !ok {
			t.Errorf("sdks/go/README.md: go get target %q points to %s which contains no Go package files (use a concrete subpackage or /...)", target, pkgDir)
		}
	}
}

func compileOfflineGoSnippet(t *testing.T, repoRoot, name, source string) {
	t.Helper()
	tmpDir := t.TempDir()
	sdkDir := filepath.Join(repoRoot, "sdks", "go")
	specDir := filepath.Join(repoRoot, "spec")

	goVer := strings.TrimPrefix(runtime.Version(), "go")
	if idx := strings.IndexAny(goVer, " -"); idx != -1 {
		goVer = goVer[:idx]
	}
	goMod := fmt.Sprintf("module example.com/docsvalidate\n\ngo %s\n", goVer)
	goWork := fmt.Sprintf(`go %s

use (
	.
	%q
	%q
)
`, goVer, sdkDir, specDir)

	if err := os.WriteFile(filepath.Join(tmpDir, "go.mod"), []byte(goMod), 0o600); err != nil {
		t.Fatalf("%s: write temp go.mod: %v", name, err)
	}
	goWorkPath := filepath.Join(tmpDir, "go.work")
	if err := os.WriteFile(goWorkPath, []byte(goWork), 0o600); err != nil {
		t.Fatalf("%s: write temp go.work: %v", name, err)
	}
	if err := os.WriteFile(filepath.Join(tmpDir, "main.go"), []byte(source), 0o600); err != nil {
		t.Fatalf("%s: write temp main.go: %v", name, err)
	}

	cmd := exec.Command("go", "build", "-o", filepath.Join(tmpDir, "snippet.bin"), ".")
	cmd.Dir = tmpDir
	cmd.Env = append(os.Environ(), "GOWORK="+goWorkPath, "GOPROXY=off")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Errorf("%s failed offline go build: %v\n%s\n--- source ---\n%s", name, err, string(out), source)
	}
}

func TestGoSDKDocsInstrumentationExamplesCompile(t *testing.T) {
	repoRoot := goSDKRepoRoot(t)
	relPath := "sdks/go/docs/instrumentation.md"
	raw, err := os.ReadFile(filepath.Join(repoRoot, relPath))
	if err != nil {
		t.Fatalf("read %s: %v", relPath, err)
	}

	blocks := extractMarkdownCodeBlocks(t, relPath, string(raw))
	compiledFull := 0
	compiledProd := 0

	for _, block := range blocks {
		if block.Lang != "go" {
			continue
		}
		trimmed := strings.TrimSpace(block.Content)
		if strings.HasPrefix(trimmed, "package main") {
			compiledFull++
			compileOfflineGoSnippet(t, repoRoot, fmt.Sprintf("%s:%d (package main)", relPath, block.StartLine), block.Content)
			continue
		}
		if block.Heading == "### Production Configuration" {
			compiledProd++
			wrapped := fmt.Sprintf(`package main

import (
	"time"

	loza "github.com/astraive/loza/sdks/go"
)

func main() {
%s
	_ = logger
}
`, block.Content)
			compileOfflineGoSnippet(t, repoRoot, fmt.Sprintf("%s:%d (Production Configuration)", relPath, block.StartLine), wrapped)
		}
	}

	if compiledFull == 0 {
		t.Fatalf("%s: expected at least one full `package main` Go block", relPath)
	}
	if compiledProd == 0 {
		t.Fatalf("%s: expected `### Production Configuration` Go block", relPath)
	}
}

func TestGoSDKDocsSchemaAndKinds(t *testing.T) {
	repoRoot := goSDKRepoRoot(t)

	ruleFiles, err := filepath.Glob(filepath.Join(repoRoot, "sdks", "go", "docs", "rules", "*.md"))
	if err != nil {
		t.Fatalf("glob rules docs: %v", err)
	}
	sort.Strings(ruleFiles)

	jsonDocPaths := append([]string{filepath.Join(repoRoot, "sdks", "go", "docs", "skill.md")}, ruleFiles...)
	totalJSONValidated := 0

	for _, absPath := range jsonDocPaths {
		relPath, _ := filepath.Rel(repoRoot, absPath)
		raw, err := os.ReadFile(absPath)
		if err != nil {
			t.Fatalf("read %s: %v", relPath, err)
		}
		blocks := extractMarkdownCodeBlocks(t, relPath, string(raw))
		for _, block := range blocks {
			if block.Lang != "json" {
				continue
			}
			totalJSONValidated++
			if err := contract.ValidateEventBytes([]byte(block.Content), true); err != nil {
				t.Errorf("%s:%d: JSON event sample failed strict v1 contract validation: %v\n---\n%s",
					relPath, block.StartLine, err, block.Content)
			}
		}
	}
	if totalJSONValidated == 0 {
		t.Fatal("expected at least one JSON event sample across skill.md and rules/*.md")
	}

	kindDocPaths := append(append([]string{}, jsonDocPaths...), filepath.Join(repoRoot, "sdks", "go", "docs", "instrumentation.md"))
	kindLiteralRe := regexp.MustCompile(`\bKind:\s*"([^"]+)"`)
	totalKindsChecked := 0

	for _, absPath := range kindDocPaths {
		relPath, _ := filepath.Rel(repoRoot, absPath)
		raw, err := os.ReadFile(absPath)
		if err != nil {
			t.Fatalf("read %s: %v", relPath, err)
		}
		for _, m := range kindLiteralRe.FindAllStringSubmatch(string(raw), -1) {
			kind := m[1]
			totalKindsChecked++
			if _, ok := contract.AllowedKinds[kind]; !ok {
				t.Errorf("%s: unsupported Kind literal %q (not in contract.AllowedKinds)", relPath, kind)
			}
		}
	}
	if totalKindsChecked == 0 {
		t.Fatal("expected at least one Kind literal in Go SDK docs")
	}

	// Verify the Event Kinds table in skill.md only lists supported kinds.
	skillPath := filepath.Join(repoRoot, "sdks", "go", "docs", "skill.md")
	skillRaw, err := os.ReadFile(skillPath)
	if err != nil {
		t.Fatalf("read skill.md: %v", err)
	}
	skillLines := strings.Split(strings.ReplaceAll(string(skillRaw), "\r\n", "\n"), "\n")
	inKindsSection := false
	tableRowRe := regexp.MustCompile(`^\|\s*` + "`" + `([a-z0-9_-]+)` + "`" + `\s*\|`)
	tableKinds := 0
	for i, line := range skillLines {
		trimmed := strings.TrimSpace(line)
		if trimmed == "## Event Kinds" {
			inKindsSection = true
			continue
		}
		if inKindsSection && strings.HasPrefix(trimmed, "## ") {
			break
		}
		if !inKindsSection {
			continue
		}
		if m := tableRowRe.FindStringSubmatch(trimmed); m != nil {
			tableKinds++
			if _, ok := contract.AllowedKinds[m[1]]; !ok {
				t.Errorf("sdks/go/docs/skill.md:%d: Event Kinds table lists unsupported kind %q", i+1, m[1])
			}
		}
	}
	if tableKinds == 0 {
		t.Fatal("sdks/go/docs/skill.md: expected Event Kinds table rows")
	}
}

func TestGoSDKDocsNoStaleImportsOrEndpoints(t *testing.T) {
	repoRoot := goSDKRepoRoot(t)
	docsRoot := filepath.Join(repoRoot, "sdks", "go", "docs")

	var mdFiles []string
	mdFiles = append(mdFiles, filepath.Join(repoRoot, "sdks", "go", "README.md"))
	err := filepath.WalkDir(docsRoot, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() && strings.HasSuffix(d.Name(), ".md") {
			mdFiles = append(mdFiles, path)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk sdks/go/docs: %v", err)
	}

	forbidden := []string{
		"github.com/yourorg/loza",
		":9309/ingest",
	}

	for _, absPath := range mdFiles {
		relPath, _ := filepath.Rel(repoRoot, absPath)
		raw, err := os.ReadFile(absPath)
		if err != nil {
			t.Fatalf("read %s: %v", relPath, err)
		}
		text := string(raw)
		for _, bad := range forbidden {
			if strings.Contains(text, bad) {
				t.Errorf("%s: contains forbidden stale reference %q", relPath, bad)
			}
		}
	}

	instrRaw, err := os.ReadFile(filepath.Join(docsRoot, "instrumentation.md"))
	if err != nil {
		t.Fatalf("read instrumentation.md: %v", err)
	}
	if !strings.Contains(string(instrRaw), ":9308/events") {
		t.Error("sdks/go/docs/instrumentation.md: expected collector HTTP endpoint using :9308/events")
	}
}

func extractExportedEventStates(t *testing.T, repoRoot string) map[string]string {
	t.Helper()
	fset := token.NewFileSet()

	// 1. Parse core/event.go to map EventState constant names -> string values.
	coreEventPath := filepath.Join(repoRoot, "sdks", "go", "src", "core", "event.go")
	coreFile, err := parser.ParseFile(fset, coreEventPath, nil, 0)
	if err != nil {
		t.Fatalf("parse core/event.go: %v", err)
	}
	coreValues := make(map[string]string)
	for _, decl := range coreFile.Decls {
		gen, ok := decl.(*ast.GenDecl)
		if !ok || gen.Tok != token.CONST {
			continue
		}
		for _, spec := range gen.Specs {
			vs, ok := spec.(*ast.ValueSpec)
			if !ok {
				continue
			}
			for idx, ident := range vs.Names {
				if !strings.HasPrefix(ident.Name, "EventState") || idx >= len(vs.Values) {
					continue
				}
				lit, ok := vs.Values[idx].(*ast.BasicLit)
				if !ok || lit.Kind != token.STRING {
					continue
				}
				val, err := strconv.Unquote(lit.Value)
				if err != nil {
					t.Fatalf("unquote %s: %v", ident.Name, err)
				}
				coreValues[ident.Name] = val
			}
		}
	}

	// 2. Parse sdks/go/loza.go to ensure every exported EventState* constant is covered.
	lozaGoPath := filepath.Join(repoRoot, "sdks", "go", "loza.go")
	lozaFile, err := parser.ParseFile(fset, lozaGoPath, nil, 0)
	if err != nil {
		t.Fatalf("parse loza.go: %v", err)
	}
	exported := make(map[string]string)
	for _, decl := range lozaFile.Decls {
		gen, ok := decl.(*ast.GenDecl)
		if !ok || gen.Tok != token.CONST {
			continue
		}
		for _, spec := range gen.Specs {
			vs, ok := spec.(*ast.ValueSpec)
			if !ok {
				continue
			}
			for _, ident := range vs.Names {
				if !strings.HasPrefix(ident.Name, "EventState") {
					continue
				}
				val, ok := coreValues[ident.Name]
				if !ok {
					t.Fatalf("exported constant %s in sdks/go/loza.go not found in core/event.go", ident.Name)
				}
				exported[ident.Name] = val
			}
		}
	}
	if len(exported) == 0 {
		t.Fatal("failed to extract any EventState constants from sdks/go/loza.go")
	}
	return exported
}

func TestGoSDKDocsStateMachineCoverage(t *testing.T) {
	repoRoot := goSDKRepoRoot(t)
	exportedStates := extractExportedEventStates(t, repoRoot)

	stateMachinePath := filepath.Join(repoRoot, "sdks", "go", "docs", "state-machine.md")
	raw, err := os.ReadFile(stateMachinePath)
	if err != nil {
		t.Fatalf("read state-machine.md: %v", err)
	}
	doc := string(raw)

	names := make([]string, 0, len(exportedStates))
	for name := range exportedStates {
		names = append(names, name)
	}
	sort.Strings(names)

	for _, name := range names {
		val := exportedStates[name]
		if _, ok := contract.AllowedEventStates[val]; !ok {
			t.Errorf("exported %s = %q is missing from contract.AllowedEventStates", name, val)
		}
		if !strings.Contains(doc, name) {
			t.Errorf("sdks/go/docs/state-machine.md: missing exported constant %s", name)
		}
		if !strings.Contains(doc, fmt.Sprintf("%q", val)) {
			t.Errorf("sdks/go/docs/state-machine.md: missing string value %q for %s", val, name)
		}
	}
}
