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
	"fmt"
	"strconv"
	"strings"
	"time"
)

const (
	reset  = "\033[0m"
	bold   = "\033[1m"
	muted  = "\033[2m"
	red    = "\033[31m"
	green  = "\033[32m"
	yellow = "\033[33m"
	cyan   = "\033[36m"
)

func paint(s, color string, o Options) string {
	if !o.Color || s == "" {
		return s
	}
	return color + s + reset
}

func label(s string, o Options) string {
	return paint(fmt.Sprintf("%-12s", s), cyan, o)
}

// bar draws value, from 0 to 1, as a bar of width characters.
func bar(value float64, width int, o Options) string {
	value = min(max(value, 0), 1)
	filled := int(value * float64(width))
	fill := strings.Repeat("#", filled)
	empty := strings.Repeat(".", width-filled)
	return "[" + paint(fill, level(value), o) + paint(empty, muted, o) + "]"
}

// meter is a bar followed by its percentage.
func meter(value float64, width int, o Options) string {
	return fmt.Sprintf("%s %5.1f%%", bar(value, width, o), min(max(value, 0), 1)*100)
}

// level colors a share of a limit: green while there is room, red near the top.
func level(value float64) string {
	switch {
	case value >= 0.85:
		return red
	case value >= 0.65:
		return yellow
	default:
		return green
	}
}

func ratio(used, limit float64) float64 {
	if limit <= 0 {
		return 0
	}
	return used / limit
}

// byteSize writes n bytes in binary units: 1536 is 1.5KiB.
func byteSize(n uint64) string {
	const unit = 1024
	if n < unit {
		return strconv.FormatUint(n, 10) + "B"
	}
	div, exp := uint64(unit), 0
	for m := n / unit; m >= unit; m /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f%ciB", float64(n)/float64(div), "KMGTPE"[exp])
}

// compact writes a count in at most five characters: 12345 is 12.3K.
func compact(n uint64) string {
	if n < 1000 {
		return strconv.FormatUint(n, 10)
	}
	v, unit := float64(n), 0
	for v >= 1000 && unit < 3 {
		v /= 1000
		unit++
	}
	return fmt.Sprintf("%.1f%c", v, " KMB"[unit])
}

// uptime writes a duration in milliseconds as 42s, 1m30s, 1h02m03s or 2d02h00m04s.
func uptime(millis int64) string {
	d := (time.Duration(millis) * time.Millisecond).Round(time.Second)
	days := int(d / (24 * time.Hour))
	h := int(d/time.Hour) % 24
	m := int(d/time.Minute) % 60
	s := int(d/time.Second) % 60
	switch {
	case days > 0:
		return fmt.Sprintf("%dd%02dh%02dm%02ds", days, h, m, s)
	case h > 0:
		return fmt.Sprintf("%dh%02dm%02ds", h, m, s)
	case m > 0:
		return fmt.Sprintf("%dm%02ds", m, s)
	default:
		return fmt.Sprintf("%ds", s)
	}
}

// truncate cuts s to n characters, marking the cut with a tilde.
func truncate(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n-1]) + "~"
}

// truncateLeft cuts s to n characters from the left, so the end of an address stays.
func truncateLeft(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return "~" + string(r[len(r)-n+1:])
}
