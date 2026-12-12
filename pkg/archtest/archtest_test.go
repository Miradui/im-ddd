package archtest

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const testModulePath = "github.com/example/demo"

func writeTestGoFile(t *testing.T, root, relPath, content string) {
	t.Helper()
	full := filepath.Join(root, filepath.FromSlash(relPath))
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", full, err)
	}
	if err := os.WriteFile(full, []byte(content), 0o600); err != nil {
		t.Fatalf("write %s: %v", full, err)
	}
}

func createCompliantService(t *testing.T) string {
	t.Helper()
	root := t.TempDir()

	writeTestGoFile(t, root, "internal/domain/model/item.go", `package model

import (
	"time"
	"github.com/example/demo/pkg/ddd"
)

var _ = time.UTC
var _ ddd.Clock
`)

	writeTestGoFile(t, root, "internal/usecase/port/outbound/repo.go", `package outbound

import (
	"context"
	"github.com/example/demo/services/sample/internal/domain/model"
)

var _ context.Context
var _ = model.Item{}
`)

	writeTestGoFile(t, root, "internal/usecase/command/create.go", `package command

import (
	"context"
	"github.com/example/demo/pkg/obs"
	"github.com/example/demo/services/sample/internal/domain/model"
	"github.com/example/demo/services/sample/internal/usecase/port/outbound"
)

var _ = context.Background
var _ = obs.TraceIDFromContext
var _ = model.Item{}
var _ = outbound.Repo(nil)
`)

	writeTestGoFile(t, root, "internal/adapter/inbound/grpc/handler.go", `package grpc

import (
	"google.golang.org/grpc"
	"github.com/example/demo/services/sample/internal/usecase/command"
)

var _ *grpc.Server
var _ = command.Handler{}
`)

	writeTestGoFile(t, root, "internal/adapter/outbound/postgres/repo.go", `package postgres

import (
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/example/demo/pkg/storage/postgres"
	"github.com/example/demo/services/sample/internal/domain/model"
	"github.com/example/demo/services/sample/internal/usecase/port/outbound"
)

var _ *pgxpool.Pool
var _ *postgres.TxManager
var _ = model.Item{}
var _ = outbound.Repo(nil)
`)

	return root
}

func TestAssertServiceCleanHexagonalPassesCompliantService(t *testing.T) {
	serviceRoot := createCompliantService(t)
	AssertServiceCleanHexagonal(t, serviceRoot, testModulePath)
}

func TestCheckServiceCleanHexagonalViolations(t *testing.T) {
	cases := []struct {
		name         string
		file         string
		imports      []string
		wantLayer    Layer
		wantContains string
	}{
		{
			name:         "domain imports usecase",
			file:         "internal/domain/model/bad.go",
			imports:      []string{testModulePath + "/services/sample/internal/usecase/command"},
			wantLayer:    LayerDomain,
			wantContains: "internal/usecase",
		},
		{
			name:         "domain imports adapter",
			file:         "internal/domain/service/bad.go",
			imports:      []string{testModulePath + "/services/sample/internal/adapter/outbound/postgres"},
			wantLayer:    LayerDomain,
			wantContains: "internal/adapter",
		},
		{
			name:         "domain imports database/sql",
			file:         "internal/domain/model/sql.go",
			imports:      []string{"database/sql"},
			wantLayer:    LayerDomain,
			wantContains: "drivers",
		},
		{
			name:         "domain imports pgx",
			file:         "internal/domain/model/pgx.go",
			imports:      []string{"github.com/jackc/pgx/v5/pgxpool"},
			wantLayer:    LayerDomain,
			wantContains: "drivers",
		},
		{
			name:         "domain imports mongo-driver",
			file:         "internal/domain/model/mongo.go",
			imports:      []string{"go.mongodb.org/mongo-driver/v2/mongo"},
			wantLayer:    LayerDomain,
			wantContains: "drivers",
		},
		{
			name:         "domain imports go-redis",
			file:         "internal/domain/model/redis.go",
			imports:      []string{"github.com/redis/go-redis/v9"},
			wantLayer:    LayerDomain,
			wantContains: "drivers",
		},
		{
			name:         "domain imports franz-go",
			file:         "internal/domain/model/kafka.go",
			imports:      []string{"github.com/twmb/franz-go/pkg/kgo"},
			wantLayer:    LayerDomain,
			wantContains: "drivers",
		},
		{
			name:         "domain imports etcd",
			file:         "internal/domain/model/etcd.go",
			imports:      []string{"go.etcd.io/etcd/client/v3"},
			wantLayer:    LayerDomain,
			wantContains: "drivers",
		},
		{
			name:         "domain imports grpc",
			file:         "internal/domain/model/grpc.go",
			imports:      []string{"google.golang.org/grpc"},
			wantLayer:    LayerDomain,
			wantContains: "drivers",
		},
		{
			name:         "domain imports module pkg/storage",
			file:         "internal/domain/model/storage.go",
			imports:      []string{testModulePath + "/pkg/storage/postgres"},
			wantLayer:    LayerDomain,
			wantContains: "drivers",
		},
		{
			name:         "usecase imports adapter",
			file:         "internal/usecase/command/bad.go",
			imports:      []string{testModulePath + "/services/sample/internal/adapter/outbound/mongo"},
			wantLayer:    LayerUsecase,
			wantContains: "internal/adapter",
		},
		{
			name:         "usecase imports third-party driver",
			file:         "internal/usecase/query/bad.go",
			imports:      []string{"github.com/jackc/pgx/v5"},
			wantLayer:    LayerUsecase,
			wantContains: "drivers",
		},
		{
			name:         "adapter inbound imports adapter outbound",
			file:         "internal/adapter/inbound/grpc/bad.go",
			imports:      []string{testModulePath + "/services/sample/internal/adapter/outbound/postgres"},
			wantLayer:    LayerAdapterInbound,
			wantContains: "internal/adapter/outbound",
		},
		{
			name:         "adapter outbound imports adapter inbound",
			file:         "internal/adapter/outbound/acl/bad.go",
			imports:      []string{testModulePath + "/services/sample/internal/adapter/inbound/grpc"},
			wantLayer:    LayerAdapterOutbound,
			wantContains: "internal/adapter/inbound",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := createCompliantService(t)
			var impLines []string
			for _, imp := range tc.imports {
				impLines = append(impLines, fmt.Sprintf("\t_ %q", imp))
			}
			src := fmt.Sprintf("package violation\n\nimport (\n%s\n)\n", strings.Join(impLines, "\n"))
			writeTestGoFile(t, root, tc.file, src)

			violations, err := CheckServiceCleanHexagonal(root, testModulePath)
			if err != nil {
				t.Fatalf("CheckServiceCleanHexagonal returned unexpected error: %v", err)
			}
			if len(violations) != len(tc.imports) {
				t.Fatalf("expected %d violation(s), got %d: %+v", len(tc.imports), len(violations), violations)
			}
			v := violations[0]
			if v.File != tc.file {
				t.Fatalf("expected file %q, got %q", tc.file, v.File)
			}
			if v.Layer != tc.wantLayer {
				t.Fatalf("expected layer %q, got %q", tc.wantLayer, v.Layer)
			}
			if v.ImportPath != tc.imports[0] {
				t.Fatalf("expected import %q, got %q", tc.imports[0], v.ImportPath)
			}
			if !strings.Contains(v.Rule, tc.wantContains) {
				t.Fatalf("expected rule to contain %q, got %q", tc.wantContains, v.Rule)
			}

			// Verify assertion helper reports errors to testingReporter.
			rec := &recordingReporter{}
			assertServiceCleanHexagonal(rec, root, testModulePath)
			if len(rec.errors) != len(tc.imports) {
				t.Fatalf("expected reporter to record %d error(s), got %d (%v)", len(tc.imports), len(rec.errors), rec.errors)
			}
		})
	}
}

type recordingReporter struct {
	errors []string
	fatals []string
}

func (r *recordingReporter) Helper() {}
func (r *recordingReporter) Errorf(format string, args ...any) {
	r.errors = append(r.errors, fmt.Sprintf(format, args...))
}
func (r *recordingReporter) Fatalf(format string, args ...any) {
	r.fatals = append(r.fatals, fmt.Sprintf(format, args...))
}
