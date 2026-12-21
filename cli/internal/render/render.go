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
	"cmp"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/traffic-hunter/gaebolg/cli/internal/client"
)

// width is the width of the dashboard, in characters.
const width = 86

// View is one page of the dashboard.
type View string

const (
	ViewOverview View = "overview"
	ViewQueues   View = "queues"
	ViewRuntime  View = "runtime"
)

// ValidView reports whether v is a view the dashboard has.
func ValidView(v View) bool {
	return v == ViewOverview || v == ViewQueues || v == ViewRuntime
}

// Options says how to write.
type Options struct {
	Color bool
	Group string // show only the queues of this group; empty shows them all
}

// Dashboard writes view of the snapshot s, taken from the monitor at addr. rates is nil
// when there is no earlier snapshot to compare with.
func Dashboard(w io.Writer, s client.Snapshot, rates *Rates, view View, addr string, o Options) {
	header(w, "Gaebolg Monitor", addr, o)
	meta(w, s, view, o)
	switch view {
	case ViewQueues:
		section(w, "Queues", o)
		Queues(w, s.Queues, o)
	case ViewRuntime:
		section(w, "Runtime", o)
		runtimeView(w, s.Runtime, o)
	default:
		section(w, "Server", o)
		server(w, s, o)
		section(w, "Messages", o)
		messages(w, s.Dispatch, rates, o)
		section(w, "Errors sent", o)
		errorsSent(w, s.Stomp, o)
		section(w, "Queues", o)
		Queues(w, s.Queues, o)
	}
	footer(w, o)
}

// Error writes the dashboard of a monitor at addr that could not be read.
func Error(w io.Writer, addr string, err error, o Options) {
	header(w, "Gaebolg Monitor", addr, o)
	section(w, "Connection", o)
	fmt.Fprintf(w, "  %s %s\n", label("status", o), paint("unreachable", red, o))
	fmt.Fprintf(w, "  %s %v\n", label("reason", o), err)
	footer(w, o)
}

// queueRow lays out the queue table to the width of the dashboard. A queue is named by its
// group and destination together, so each has a column.
const queueRow = "%-10s %-20s %4s %5s %8s %9s  %-6s %s"

// Queues writes the queue table, sorted by group and destination. A limit marked with * is
// the queue's own rather than the settings'.
func Queues(w io.Writer, queues []client.Queue, o Options) {
	var shown []client.Queue
	for _, q := range queues {
		if o.Group == "" || q.Group == o.Group {
			shown = append(shown, q)
		}
	}
	if len(shown) == 0 {
		msg := "No queues."
		if o.Group != "" {
			msg = "No queues in group " + o.Group + "."
		}
		fmt.Fprintf(w, "  %s\n", paint(msg, muted, o))
		return
	}
	slices.SortFunc(shown, func(a, b client.Queue) int {
		return cmp.Or(cmp.Compare(a.Group, b.Group), cmp.Compare(a.Destination, b.Destination))
	})

	head := fmt.Sprintf(queueRow, "GROUP", "DESTINATION", "SUBS", "MSGS", "PENDING", "LIMIT", "STATE", "PRESSURE")
	fmt.Fprintf(w, "  %s\n", paint(head, cyan, o))
	fmt.Fprintf(w, "  %s\n", paint(strings.Repeat("-", len(head)), muted, o))
	custom := false
	for _, q := range shown {
		limit, pressure := "none", "-"
		if q.MaxPendingBytes > 0 {
			limit = byteSize(uint64(q.MaxPendingBytes))
			share := ratio(float64(q.PendingBytes), float64(q.MaxPendingBytes))
			pressure = fmt.Sprintf("%s %3.0f%%", bar(share, 7, o), min(share, 1)*100)
		}
		if q.Custom {
			limit = "*" + limit
			custom = true
		}
		state := paint("open  ", green, o)
		switch {
		case q.Paused:
			state = paint("paused", yellow, o)
		case q.Full:
			state = paint("full  ", red, o)
		}
		fmt.Fprintf(w, "  %-10s %-20s %4d %5s %8s %9s  %s %s\n",
			truncate(q.Group, 10),
			truncate(q.Destination, 20),
			q.Subscribers,
			compact(uint64(q.Messages)),
			byteSize(uint64(q.PendingBytes)),
			limit,
			state,
			pressure,
		)
	}
	if custom {
		fmt.Fprintf(w, "  %s\n", paint("* a policy of its own; 'gaebolg-cli queue reset' puts it back on the settings.", muted, o))
	}
}

func server(w io.Writer, s client.Snapshot, o Options) {
	c := s.Connections
	fmt.Fprintf(w, "  %s %s\n", label("version", o), s.Server.Version)
	fmt.Fprintf(w, "  %s %s\n", label("uptime", o), uptime(s.Server.UptimeMillis))
	fmt.Fprintf(w, "  %s %d open   %d accepted   %d closed\n", label("connections", o), c.Current, c.Accepted, c.Closed)
	fmt.Fprintf(w, "  %s %d sessions   %d subscriptions\n", label("stomp", o), c.Sessions, c.Subscriptions)
	fmt.Fprintf(w, "  %s %s pending   %d not writable\n", label("send queues", o),
		byteSize(uint64(s.SendQueues.PendingBytes)), s.SendQueues.NotWritable)
	heap(w, s.Runtime, 24, o)
	fmt.Fprintf(w, "  %s %d\n", label("goroutines", o), s.Runtime.Goroutines)
}

// messages writes the dispatch counters, each with its rate per second when it is known.
func messages(w io.Writer, d client.Dispatch, r *Rates, o Options) {
	rate := func(f func(Rates) float64) string {
		if r == nil {
			return "-"
		}
		return strconv.FormatFloat(f(*r), 'f', 1, 64)
	}
	row := func(name string, total uint64, perSec, note string) {
		line := fmt.Sprintf("  %s %12d %12s  %s", label(name, o), total, perSec, paint(note, muted, o))
		fmt.Fprintln(w, strings.TrimRight(line, " "))
	}

	fmt.Fprintf(w, "  %-12s %12s %12s\n", "", paint("total", muted, o), paint("per second", muted, o))
	row("received", d.Received, rate(func(r Rates) float64 { return r.Received }),
		fmt.Sprintf("%d to a pattern", d.Patterns))
	row("queued", d.Queued, rate(func(r Rates) float64 { return r.Queued }), "")
	row("delivered", d.Delivered, rate(func(r Rates) float64 { return r.Delivered }), "one per subscriber")
	row("dropped", d.Dropped, rate(func(r Rates) float64 { return r.Dropped }), "no subscriber")
	row("refused", refused(d), rate(func(r Rates) float64 { return r.Refused }),
		fmt.Sprintf("%d full, %d too large, %d closing, %d paused",
			d.RefusedFull, d.RefusedTooLarge, d.RefusedClosed, d.RefusedPaused))
	row("purged", d.Purged, rate(func(r Rates) float64 { return r.Purged }), "dropped by a purge")
	row("skipped", d.Skipped, rate(func(r Rates) float64 { return r.Skipped }), "subscriber too slow")
}

// errorsSent writes the ERROR frames sent, by code in numeric order.
func errorsSent(w io.Writer, st client.Stomp, o Options) {
	if len(st.ErrorsSent) == 0 {
		fmt.Fprintf(w, "  %s\n", paint("none", muted, o))
		return
	}
	codes := make([]string, 0, len(st.ErrorsSent))
	for code := range st.ErrorsSent {
		codes = append(codes, code)
	}
	slices.SortFunc(codes, func(a, b string) int {
		x, _ := strconv.Atoi(a)
		y, _ := strconv.Atoi(b)
		return cmp.Or(cmp.Compare(x, y), cmp.Compare(a, b))
	})
	parts := make([]string, len(codes))
	for i, code := range codes {
		parts[i] = fmt.Sprintf("%s: %d", paint(code, cyan, o), st.ErrorsSent[code])
	}
	fmt.Fprintf(w, "  %s\n", strings.Join(parts, "   "))
}

func runtimeView(w io.Writer, r client.Runtime, o Options) {
	fmt.Fprintf(w, "  %s %d\n", label("goroutines", o), r.Goroutines)
	fmt.Fprintf(w, "  %s %d of %d CPUs\n", label("gomaxprocs", o), r.GOMAXPROCS, r.NumCPU)
	heap(w, r, 32, o)
	fmt.Fprintf(w, "  %s %s\n", label("heap objects", o), compact(r.HeapObjects))
	fmt.Fprintf(w, "  %s %d cycles, %v paused in all\n", label("gc", o), r.GCCycles, time.Duration(r.GCPauseTotalNanos))
}

// heap writes the heap in use against the heap taken from the system.
func heap(w io.Writer, r client.Runtime, barWidth int, o Options) {
	fmt.Fprintf(w, "  %s %s %s / %s\n", label("heap", o),
		meter(ratio(float64(r.HeapAlloc), float64(r.HeapSys)), barWidth, o), byteSize(r.HeapAlloc), byteSize(r.HeapSys))
}

func header(w io.Writer, title, addr string, o Options) {
	rule := paint(strings.Repeat("=", width), cyan, o)
	fmt.Fprintln(w, rule)
	fmt.Fprintf(w, "%s %s\n", paint(fmt.Sprintf("%-42s", title), bold, o),
		paint(fmt.Sprintf("%43s", truncateLeft(addr, 43)), muted, o))
	fmt.Fprintln(w, rule)
}

// meta writes one line on what is shown: the view, the server's clock when the snapshot
// was taken, and the queues counted.
func meta(w io.Writer, s client.Snapshot, view View, o Options) {
	queues := 0
	for _, q := range s.Queues {
		if o.Group == "" || q.Group == o.Group {
			queues++
		}
	}
	fields := []string{
		paint("view", muted, o) + "=" + paint(string(view), green, o),
		paint("at", muted, o) + "=" + s.Server.Timestamp.Format(time.TimeOnly),
		paint("queues", muted, o) + "=" + strconv.Itoa(queues),
	}
	if o.Group != "" {
		fields = append(fields, paint("group", muted, o)+"="+o.Group)
	}
	fmt.Fprintln(w, strings.Join(fields, "  "))
}

func section(w io.Writer, title string, o Options) {
	fmt.Fprintln(w)
	fmt.Fprintln(w, paint("-- "+title+" "+strings.Repeat("-", max(0, width-len(title)-4)), cyan, o))
}

func footer(w io.Writer, o Options) {
	fmt.Fprintln(w)
	fmt.Fprintln(w, paint("Ctrl+C to quit. --view overview|queues|runtime picks the view.", muted, o))
}
