package archtest

import (
	"fmt"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
)

// Layer identifies the architectural ring/port layer of a Go source file under internal/.
type Layer string

const (
	LayerDomain          Layer = "internal/domain"
	LayerUsecase         Layer = "internal/usecase"
	LayerAdapterInbound  Layer = "internal/adapter/inbound"
	LayerAdapterOutbound Layer = "internal/adapter/outbound"
	LayerAdapterOther    Layer = "internal/adapter"
	LayerOther           Layer = "internal"
)

// Violation describes a single architectural dependency rule violation discovered by AST inspection.
type Violation struct {
	File       string
	Line       int
	Layer      Layer
	ImportPath string
	Rule       string
}

// String formats a human-readable violation diagnostic.
func (v Violation) String() string {
	return fmt.Sprintf("%s:%d [%s] forbidden import %q: %s", v.File, v.Line, v.Layer, v.ImportPath, v.Rule)
}

var forbiddenDriverPrefixes = []string{
	"database/sql",
	"github.com/jackc/pgx",
	"go.mongodb.org/mongo-driver",
	"github.com/redis/go-redis",
	"github.com/twmb/franz-go",
	"go.etcd.io/etcd",
	"google.golang.org/grpc",
	"gorm.io/gorm",
	"github.com/jmoiron/sqlx",
	"github.com/gin-gonic/gin",
}

var forbiddenModuleInfraSubpaths = []string{
	"pkg/storage",
	"pkg/mq",
	"pkg/discovery",
}

type testingReporter interface {
	Helper()
	Fatalf(format string, args ...any)
	Errorf(format string, args ...any)
}

// AssertServiceCleanHexagonal scans every .go file under <serviceRoot>/internal/
// and fails t if any Clean Architecture or Hexagonal dependency rule is violated.
func AssertServiceCleanHexagonal(t *testing.T, serviceRoot string, modulePath string) {
	t.Helper()
	assertServiceCleanHexagonal(t, serviceRoot, modulePath)
}

func assertServiceCleanHexagonal(t testingReporter, serviceRoot string, modulePath string) {
	t.Helper()
	violations, err := CheckServiceCleanHexagonal(serviceRoot, modulePath)
	if err != nil {
		t.Fatalf("archtest: failed to inspect %q: %v", serviceRoot, err)
		return
	}
	for _, v := range violations {
		t.Errorf("architecture violation: %s", v.String())
	}
}

// CheckServiceCleanHexagonal parses all .go files under <serviceRoot>/internal/ using go/parser
// and returns all Clean Architecture + Hexagonal dependency violations in deterministic order.
func CheckServiceCleanHexagonal(serviceRoot string, modulePath string) ([]Violation, error) {
	internalDir := filepath.Join(serviceRoot, "internal")
	info, err := os.Stat(internalDir)
	if err != nil {
		return nil, fmt.Errorf("stat internal dir %q: %w", internalDir, err)
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("%q is not a directory", internalDir)
	}

	modulePath = strings.TrimRight(strings.TrimSpace(modulePath), "/")
	fset := token.NewFileSet()
	var violations []Violation

	err = filepath.WalkDir(internalDir, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			if strings.HasPrefix(d.Name(), ".") || d.Name() == "testdata" {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(d.Name(), ".go") {
			return nil
		}

		relPath, err := filepath.Rel(serviceRoot, path)
		if err != nil {
			return err
		}
		relSlash := filepath.ToSlash(relPath)
		layer := classifyFileLayer(relSlash)
		if layer == LayerOther || layer == LayerAdapterOther {
			return nil
		}

		fileAST, err := parser.ParseFile(fset, path, nil, parser.ImportsOnly)
		if err != nil {
			return fmt.Errorf("parse %s: %w", relSlash, err)
		}

		for _, imp := range fileAST.Imports {
			importPath, err := strconv.Unquote(imp.Path.Value)
			if err != nil {
				continue
			}
			line := fset.Position(imp.Pos()).Line
			if rule := checkImportRule(layer, importPath, modulePath); rule != "" {
				violations = append(violations, Violation{
					File:       relSlash,
					Line:       line,
					Layer:      layer,
					ImportPath: importPath,
					Rule:       rule,
				})
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	sort.Slice(violations, func(i, j int) bool {
		if violations[i].File != violations[j].File {
			return violations[i].File < violations[j].File
		}
		if violations[i].Line != violations[j].Line {
			return violations[i].Line < violations[j].Line
		}
		return violations[i].ImportPath < violations[j].ImportPath
	})

	return violations, nil
}

func classifyFileLayer(relSlash string) Layer {
	switch {
	case hasPathPrefix(relSlash, "internal/domain"):
		return LayerDomain
	case hasPathPrefix(relSlash, "internal/usecase"):
		return LayerUsecase
	case hasPathPrefix(relSlash, "internal/adapter/inbound"):
		return LayerAdapterInbound
	case hasPathPrefix(relSlash, "internal/adapter/outbound"):
		return LayerAdapterOutbound
	case hasPathPrefix(relSlash, "internal/adapter"):
		return LayerAdapterOther
	default:
		return LayerOther
	}
}

func checkImportRule(fileLayer Layer, importPath, modulePath string) string {
	targetLayer := classifyInternalImportLayer(importPath, modulePath)
	isForbiddenInfra := isForbiddenDriver(importPath) || isForbiddenModuleInfra(importPath, modulePath)

	switch fileLayer {
	case LayerDomain:
		if targetLayer == LayerUsecase {
			return "internal/domain must not depend on internal/usecase"
		}
		if targetLayer == LayerAdapterInbound || targetLayer == LayerAdapterOutbound || targetLayer == LayerAdapterOther {
			return "internal/domain must not depend on internal/adapter"
		}
		if isForbiddenInfra {
			return "internal/domain must not depend on storage, messaging, discovery, or network drivers"
		}
	case LayerUsecase:
		if targetLayer == LayerAdapterInbound || targetLayer == LayerAdapterOutbound || targetLayer == LayerAdapterOther {
			return "internal/usecase must not depend on internal/adapter"
		}
		if isForbiddenInfra {
			return "internal/usecase must not depend on storage, messaging, discovery, or network drivers"
		}
	case LayerAdapterInbound:
		if targetLayer == LayerAdapterOutbound {
			return "internal/adapter/inbound must not depend on internal/adapter/outbound"
		}
	case LayerAdapterOutbound:
		if targetLayer == LayerAdapterInbound {
			return "internal/adapter/outbound must not depend on internal/adapter/inbound"
		}
	}
	return ""
}

func classifyInternalImportLayer(importPath, modulePath string) Layer {
	if modulePath != "" && !hasPathPrefix(importPath, modulePath) {
		return ""
	}
	trimmed := importPath
	if modulePath != "" {
		trimmed = strings.TrimPrefix(importPath, modulePath)
		trimmed = strings.TrimPrefix(trimmed, "/")
	}

	var internalRel string
	switch {
	case hasPathPrefix(trimmed, "internal"):
		internalRel = trimmed
	default:
		idx := strings.Index(trimmed, "/internal/")
		if idx >= 0 {
			internalRel = trimmed[idx+1:]
		} else if strings.HasSuffix(trimmed, "/internal") {
			internalRel = "internal"
		} else {
			return ""
		}
	}

	return classifyFileLayer(internalRel)
}

func isForbiddenDriver(importPath string) bool {
	for _, prefix := range forbiddenDriverPrefixes {
		if hasPathPrefix(importPath, prefix) {
			return true
		}
	}
	return false
}

func isForbiddenModuleInfra(importPath, modulePath string) bool {
	if modulePath == "" || !hasPathPrefix(importPath, modulePath) {
		return false
	}
	rel := strings.TrimPrefix(importPath, modulePath)
	rel = strings.TrimPrefix(rel, "/")
	for _, sub := range forbiddenModuleInfraSubpaths {
		if hasPathPrefix(rel, sub) {
			return true
		}
	}
	return false
}

func hasPathPrefix(path, prefix string) bool {
	if path == prefix {
		return true
	}
	return strings.HasPrefix(path, prefix+"/")
}
