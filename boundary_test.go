// Copyright 2026 traffic-hunter
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package gaebolg

import (
	"go/build"
	"path/filepath"
	"strings"
	"testing"
)

const module = "github.com/traffic-hunter/gaebolg"

// yaml is the module that reads the settings file. Only the gaebolg command links it.
const yaml = "go.yaml.in/yaml/v3"

// The compiler stops an import cycle, but not a one-way import across a boundary: transport
// may not import dispatch even though dispatch does not import it. This test stops that.
func TestPackageBoundaries(t *testing.T) {
	forbidden := map[string][]string{
		".":                     {"internal/config", yaml},
		"internal/transport":    {"internal/dispatch", "internal/stomp", "internal/transport/ws", "internal/config", "internal/monitor"},
		"internal/transport/ws": {"internal/dispatch", "internal/stomp", "internal/config", "internal/monitor"},
		"internal/dispatch":     {"internal/transport", "internal/transport/ws", "internal/stomp", "internal/config", "internal/monitor"},
		"internal/stomp":        {"internal/transport/ws", "internal/config", "internal/monitor"},
		"internal/monitor":      {"internal/transport", "internal/transport/ws", "internal/dispatch", "internal/stomp", "internal/config"},
	}
	for pkg, others := range forbidden {
		got := deps(t, pkg)
		for _, other := range others {
			if got[other] {
				t.Errorf("%s must not import %s", pkg, importPath(other))
			}
		}
	}
}

// deps returns the packages that pkg imports, directly or through a package of this module.
// Packages of this module are given relative to it, others by their import path. Test files
// are left out.
func deps(t *testing.T, pkg string) map[string]bool {
	t.Helper()

	deps := make(map[string]bool)
	var visit func(string)
	visit = func(pkg string) {
		p, err := build.ImportDir(filepath.FromSlash(pkg), 0)
		if err != nil {
			t.Fatalf("reading %s: %v", pkg, err)
		}
		for _, path := range p.Imports {
			dep, ours := strings.CutPrefix(path, module+"/")
			if deps[dep] {
				continue
			}
			deps[dep] = true
			if ours {
				visit(dep)
			}
		}
	}
	visit(pkg)
	return deps
}

// importPath turns a package given as deps gives it back into an import path.
func importPath(pkg string) string {
	if strings.HasPrefix(pkg, "internal/") {
		return module + "/" + pkg
	}
	return pkg
}
