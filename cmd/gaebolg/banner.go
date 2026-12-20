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
	"fmt"
	"io"
	"os"
	"runtime/debug"
)

// banner is printed when the server starts.
const banner = ` ██████╗   █████╗  ███████╗ ██████╗   ██████╗  ██╗       ██████╗
██╔════╝  ██╔══██╗ ██╔════╝ ██╔══██╗ ██╔═══██╗ ██║      ██╔════╝
██║  ███╗ ███████║ █████╗   ██████╔╝ ██║   ██║ ██║      ██║  ███╗
██║   ██║ ██╔══██║ ██╔══╝   ██╔══██╗ ██║   ██║ ██║      ██║   ██║
╚██████╔╝ ██║  ██║ ███████╗ ██████╔╝ ╚██████╔╝ ███████╗ ╚██████╔╝
 ╚═════╝  ╚═╝  ╚═╝ ╚══════╝ ╚═════╝   ╚═════╝  ╚══════╝  ╚═════╝`

const (
	cyanBold = "\033[1;36m"
	faint    = "\033[2m"
	reset    = "\033[0m"
)

// printBanner writes the banner and the version to w, in color when color is true.
func printBanner(w io.Writer, version string, color bool) {
	paint := func(s, code string) string {
		if !color {
			return s
		}
		return code + s + reset
	}
	fmt.Fprintln(w, paint(banner, cyanBold))
	fmt.Fprintf(w, "%s\n\n", paint(":: Gaebolg "+version+" ::", faint))
}

// version returns the version the binary was built from, or "devel" when the build does
// not say.
func version() string {
	if info, ok := debug.ReadBuildInfo(); ok && info.Main.Version != "" && info.Main.Version != "(devel)" {
		return info.Main.Version
	}
	return "devel"
}

// colorful reports whether f is a terminal and NO_COLOR (https://no-color.org) is not set.
func colorful(f *os.File) bool {
	if _, ok := os.LookupEnv("NO_COLOR"); ok {
		return false
	}
	fi, err := f.Stat()
	return err == nil && fi.Mode()&os.ModeCharDevice != 0
}
