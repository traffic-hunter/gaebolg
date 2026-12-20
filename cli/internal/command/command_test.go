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

package command

import (
	"bytes"
	"context"
	"runtime/debug"
	"strings"
	"testing"
)

// run runs the command line args and returns the exit status and what was written.
func run(args ...string) (code int, stdout, stderr string) {
	return runContext(context.Background(), args...)
}

func runContext(ctx context.Context, args ...string) (code int, stdout, stderr string) {
	var out, errOut bytes.Buffer
	code = Run(ctx, args, strings.NewReader(""), &out, &errOut)
	return code, out.String(), errOut.String()
}

func TestVersion(t *testing.T) {
	code, out, errOut := run("version")
	if code != 0 {
		t.Fatalf("exit status %d, stderr %q", code, errOut)
	}
	if want := "gaebolg-cli " + version() + "\n"; out != want {
		t.Errorf("stdout %q, want %q", out, want)
	}
}

func TestVersionTakesNoArguments(t *testing.T) {
	code, _, errOut := run("version", "extra")
	if code != 2 {
		t.Errorf("exit status %d, want 2", code)
	}
	if !strings.Contains(errOut, "--help") {
		t.Errorf("stderr %q does not point to --help", errOut)
	}
}

func TestUnknownCommand(t *testing.T) {
	code, _, errOut := run("nope")
	if code != 2 {
		t.Errorf("exit status %d, want 2", code)
	}
	if !strings.Contains(errOut, `unknown command "nope"`) {
		t.Errorf("stderr %q does not name the command", errOut)
	}
}

func TestHelp(t *testing.T) {
	code, out, errOut := run("--help")
	if code != 0 {
		t.Fatalf("exit status %d, stderr %q", code, errOut)
	}
	for _, want := range []string{"monitor", "queue", "settings", "version", "GAEBOLG_MONITOR_TOKEN"} {
		if !strings.Contains(out, want) {
			t.Errorf("help does not mention %s:\n%s", want, out)
		}
	}
	if strings.Contains(out, "completion") {
		t.Errorf("help lists the completion command:\n%s", out)
	}
}

func TestVersionOf(t *testing.T) {
	tests := []struct {
		name string
		info *debug.BuildInfo
		ok   bool
		want string
	}{
		{"no build information", nil, false, "devel"},
		{"a release", &debug.BuildInfo{Main: debug.Module{Version: "v0.1.0"}}, true, "v0.1.0"},
		{"a local build", &debug.BuildInfo{Main: debug.Module{Version: "(devel)"}}, true, "devel"},
		{"no version", &debug.BuildInfo{}, true, "devel"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := versionOf(tc.info, tc.ok); got != tc.want {
				t.Errorf("versionOf = %q, want %q", got, tc.want)
			}
		})
	}
}
