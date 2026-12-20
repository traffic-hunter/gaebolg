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

package main

import (
	"strings"
	"testing"
	"unicode/utf8"
)

func TestBannerArtIsAligned(t *testing.T) {
	lines := strings.Split(banner, "\n")
	if len(lines) != 6 {
		t.Fatalf("the banner has %d lines, want 6", len(lines))
	}
	width := 0
	for _, line := range lines {
		width = max(width, utf8.RuneCountInString(line))
	}
	if width > 80 {
		t.Errorf("the banner is %d columns wide; keep it within 80", width)
	}
	for i, line := range lines {
		if line != strings.TrimRight(line, " ") {
			t.Errorf("line %d ends with spaces", i+1)
		}
	}
}

func TestPrintBanner(t *testing.T) {
	var plain strings.Builder
	printBanner(&plain, "v0.1.0", false)
	got := plain.String()
	if !strings.HasPrefix(got, banner+"\n") {
		t.Errorf("the output does not start with the banner:\n%s", got)
	}
	if !strings.Contains(got, ":: Gaebolg v0.1.0 ::") {
		t.Errorf("the output has no version line:\n%s", got)
	}
	if strings.Contains(got, "\033[") {
		t.Errorf("the output has color codes without color:\n%q", got)
	}

	var colored strings.Builder
	printBanner(&colored, "v0.1.0", true)
	if !strings.Contains(colored.String(), "\033[") || !strings.Contains(colored.String(), "\033[0m") {
		t.Errorf("the output has no color codes with color:\n%q", colored.String())
	}
}

func TestVersion(t *testing.T) {
	if v := version(); v == "" {
		t.Error("version is empty")
	}
}

func TestBannerFlag(t *testing.T) {
	_, show, err := settings(nil)
	if err != nil || !show {
		t.Errorf("by default: show %v, err %v; want the banner shown", show, err)
	}
	_, show, err = settings([]string{"-banner=false"})
	if err != nil || show {
		t.Errorf("with -banner=false: show %v, err %v; want no banner", show, err)
	}
}
