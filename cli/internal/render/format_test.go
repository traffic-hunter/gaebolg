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

package render

import (
	"testing"
	"time"
)

func TestByteSize(t *testing.T) {
	tests := []struct {
		in   uint64
		want string
	}{
		{0, "0B"},
		{1023, "1023B"},
		{1024, "1.0KiB"},
		{1536, "1.5KiB"},
		{8 << 20, "8.0MiB"},
		{3 << 30, "3.0GiB"},
	}
	for _, tc := range tests {
		if got := byteSize(tc.in); got != tc.want {
			t.Errorf("byteSize(%d) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestCompact(t *testing.T) {
	tests := []struct {
		in   uint64
		want string
	}{
		{0, "0"},
		{999, "999"},
		{1000, "1.0K"},
		{12345, "12.3K"},
		{2_500_000, "2.5M"},
		{7_000_000_000, "7.0B"},
	}
	for _, tc := range tests {
		if got := compact(tc.in); got != tc.want {
			t.Errorf("compact(%d) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestUptime(t *testing.T) {
	tests := []struct {
		in   time.Duration
		want string
	}{
		{0, "0s"},
		{42 * time.Second, "42s"},
		{90 * time.Second, "1m30s"},
		{time.Hour + 2*time.Minute + 3*time.Second, "1h02m03s"},
		{50*time.Hour + 4*time.Second, "2d02h00m04s"},
	}
	for _, tc := range tests {
		if got := uptime(tc.in.Milliseconds()); got != tc.want {
			t.Errorf("uptime(%v) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestTruncate(t *testing.T) {
	tests := []struct {
		in   string
		n    int
		want string
	}{
		{"/orders", 10, "/orders"},
		{"/orders", 7, "/orders"},
		{"/orders/eu", 7, "/order~"},
		{"/주문/유럽", 4, "/주문~"},
	}
	for _, tc := range tests {
		if got := truncate(tc.in, tc.n); got != tc.want {
			t.Errorf("truncate(%q, %d) = %q, want %q", tc.in, tc.n, got, tc.want)
		}
	}
}

func TestBar(t *testing.T) {
	tests := []struct {
		in   float64
		want string
	}{
		{-1, "[..........]"},
		{0, "[..........]"},
		{0.5, "[#####.....]"},
		{1, "[##########]"},
		{1.3, "[##########]"},
	}
	for _, tc := range tests {
		if got := bar(tc.in, 10, Options{}); got != tc.want {
			t.Errorf("bar(%v) = %q, want %q", tc.in, got, tc.want)
		}
	}
}
