package architecture_test

import (
	"errors"
	"fmt"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path"
	"strconv"
	"strings"
	"testing"
	"testing/fstest"
)

const internalPrefix = "github.com/lyeith/eventbus/internal/"

// Classes express ownership, rather than recording today's full import graph.
// New state owners must be classified explicitly; wiring belongs in app.
var ownerClasses = map[string]string{
	".": "entrypoint", "cmd/gateway": "gateway",
	"app":     "composition",
	"server":  "dispatcher",
	"cognito": "service", "messaging": "service", "ses": "service",
	"firehose": "service", "scheduler": "service", "events": "service", "ssm": "service", "kms": "service",
	"secrets": "service", "lambda": "service", "eventsource": "service",
	"gateway": "gateway", "consumer": "consumer",
	"cognitotrigger": "runner", "devquiescence": "coordinator",
	"awsprotocol": "shared", "devcapture": "shared", "devactivity": "shared",
	"listen": "shared", "localexec": "shared", "sqsevent": "shared", "testperf": "shared",
	"s3delivery": "transport", "registration": "shared", "lifecycle": "shared",
}

func allowedInternalImport(owner, dependency string) bool {
	class, known := ownerClasses[owner]
	dependencyClass, dependencyKnown := ownerClasses[dependency]
	if !known || !dependencyKnown {
		return false
	}
	if owner == dependency || class == "composition" {
		return true
	}
	// Signed object delivery is shared by Firehose and the app-composed Lambda
	// destination. Other services still consume their own ports.
	if dependency == "s3delivery" {
		return owner == "firehose"
	}
	switch class {
	case "entrypoint":
		return dependency == "app"
	case "dispatcher":
		return dependency == "awsprotocol"
	case "gateway":
		return dependency == "gateway" || dependency == "devquiescence" || dependencyClass == "shared"
	case "consumer":
		// QueueBroker currently consumes messaging's detached queue/message types.
		return dependencyClass == "shared" || dependency == "messaging"
	default:
		return dependencyClass == "shared"
	}
}

func TestProductionOwnershipBoundaries(t *testing.T) {
	root := os.DirFS("..")
	module, err := fs.ReadFile(root, "go.mod")
	if err != nil || !strings.HasPrefix(string(module), "module github.com/lyeith/eventbus\n") {
		t.Fatalf("expected EventBus repository root: %v", err)
	}
	if err := checkProductionOwnership(root); err != nil {
		t.Error(err)
	}
}

// Check all root, cmd and internal sources, regardless of build tags.
// Tests and examples may compose real services.
func checkProductionOwnership(root fs.FS) error {
	var violations []error
	err := fs.WalkDir(root, ".", func(name string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			if path.Dir(name) == "." && name != "." && name != "cmd" && name != "internal" {
				return fs.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			return nil
		}
		owner := path.Dir(name)
		if relative, ok := strings.CutPrefix(name, "internal/"); ok {
			owner, _, _ = strings.Cut(relative, "/")
		}
		if _, known := ownerClasses[owner]; !known {
			violations = append(violations, fmt.Errorf("%s: classify new production owner %q", name, owner))
			return nil
		}
		src, err := fs.ReadFile(root, name)
		if err != nil {
			return err
		}
		file, err := parser.ParseFile(token.NewFileSet(), name, src, parser.ImportsOnly)
		if err != nil {
			return err
		}
		for _, spec := range file.Imports {
			importPath, err := strconv.Unquote(spec.Path.Value)
			if err != nil {
				return fmt.Errorf("%s: %w", name, err)
			}
			relative, ok := strings.CutPrefix(importPath, internalPrefix)
			if !ok {
				continue
			}
			dependency, _, _ := strings.Cut(relative, "/")
			if !allowedInternalImport(owner, dependency) {
				violations = append(violations, fmt.Errorf("%s: internal import %q crosses the documented ownership boundary", name, importPath))
			}
		}
		return nil
	})
	return errors.Join(append(violations, err)...)
}

func TestProductionOwnershipScope(t *testing.T) {
	serviceImport := &fstest.MapFile{Data: []byte(`//go:build optional

package main
import _ "github.com/lyeith/eventbus/internal/messaging"
`)}
	root := fstest.MapFS{
		"wiring_test.go":         serviceImport,
		"examples/main.go":       serviceImport,
		"internal/app/wiring.go": serviceImport,
	}
	if err := checkProductionOwnership(root); err != nil {
		t.Fatal(err)
	}
	forbidden := fstest.MapFS{
		"wiring_windows.go":               serviceImport,
		"cmd/gateway/optional.go":         serviceImport,
		"cmd/unclassified/main.go":        {Data: []byte("package main")},
		"internal/server/nested/route.go": serviceImport,
		"internal/unclassified/store.go":  {Data: []byte("package unclassified")},
	}
	for name, file := range forbidden {
		if err := checkProductionOwnership(fstest.MapFS{name: file}); err == nil || !strings.Contains(err.Error(), name) {
			t.Errorf("want ownership violation in %s, got %v", name, err)
		}
	}
}

func TestOwnershipRules(t *testing.T) {
	for _, test := range []struct {
		owner, dependency string
		allowed           bool
	}{
		{".", "app", true}, {".", "awsprotocol", false},
		{"cmd/gateway", "gateway", true}, {"cmd/gateway", "devquiescence", true},
		{"cmd/gateway", "listen", true}, {"cmd/gateway", "app", false},
		{"app", "cognito", true}, {"server", "awsprotocol", true},
		{"server", "cognito", false}, {"cognito", "localexec", true},
		{"cognito", "messaging", false}, {"lambda", "app", false},
		{"messaging", "consumer", false}, {"consumer", "messaging", true},
		{"messaging", "registration", true}, {"registration", "messaging", false},
		{"registration", "app", false}, {"server", "registration", false},
		{"gateway", "lifecycle", true}, {"events", "lifecycle", true},
		{"lifecycle", "lambda", false}, {"lifecycle", "app", false},
		{"consumer", "lambda", false}, {"gateway", "devquiescence", true},
		{"gateway", "cognito", false}, {"cognitotrigger", "cognito", false},
		{"devcapture", "lambda", false}, {"devquiescence", "devactivity", true},
		{"newservice", "awsprotocol", false}, {"app", "newservice", false},
		{"messaging", "messaging", true},
		{"firehose", "s3delivery", true}, {"app", "s3delivery", true},
		{"lambda", "s3delivery", false}, {"server", "s3delivery", false},
	} {
		t.Run(test.owner+"/"+test.dependency, func(t *testing.T) {
			if got := allowedInternalImport(test.owner, test.dependency); got != test.allowed {
				t.Fatalf("allowed=%v, want %v", got, test.allowed)
			}
		})
	}
}
