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

// The compiler stops an import cycle, but not a one-way import across a boundary: transport
// may not import dispatch even though dispatch does not import it. This test stops that.
func TestPackageBoundaries(t *testing.T) {
	forbidden := map[string][]string{
		"internal/transport":    {"internal/dispatch", "internal/stomp", "internal/transport/ws"},
		"internal/transport/ws": {"internal/dispatch", "internal/stomp"},
		"internal/dispatch":     {"internal/transport", "internal/transport/ws", "internal/stomp"},
		"internal/stomp":        {"internal/transport/ws"},
	}
	for pkg, others := range forbidden {
		deps := moduleDeps(t, pkg)
		for _, other := range others {
			if deps[other] {
				t.Errorf("%s must not import %s/%s", pkg, module, other)
			}
		}
	}
}

// moduleDeps returns the packages of this module that pkg imports, directly or through
// another, as paths relative to the module. Test files are left out.
func moduleDeps(t *testing.T, pkg string) map[string]bool {
	t.Helper()

	deps := make(map[string]bool)
	var visit func(string)
	visit = func(pkg string) {
		p, err := build.ImportDir(filepath.FromSlash(pkg), 0)
		if err != nil {
			t.Fatalf("reading %s: %v", pkg, err)
		}
		for _, path := range p.Imports {
			dep, ok := strings.CutPrefix(path, module+"/")
			if !ok || deps[dep] {
				continue
			}
			deps[dep] = true
			visit(dep)
		}
	}
	visit(pkg)
	return deps
}
