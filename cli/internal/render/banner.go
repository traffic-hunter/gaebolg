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
	"io"
)

// banner is the server's banner; the line under it says this is the command-line tool.
const banner = ` ██████╗   █████╗  ███████╗ ██████╗   ██████╗  ██╗       ██████╗
██╔════╝  ██╔══██╗ ██╔════╝ ██╔══██╗ ██╔═══██╗ ██║      ██╔════╝
██║  ███╗ ███████║ █████╗   ██████╔╝ ██║   ██║ ██║      ██║  ███╗
██║   ██║ ██╔══██║ ██╔══╝   ██╔══██╗ ██║   ██║ ██║      ██║   ██║
╚██████╔╝ ██║  ██║ ███████╗ ██████╔╝ ╚██████╔╝ ███████╗ ╚██████╔╝
 ╚═════╝  ╚═╝  ╚═╝ ╚══════╝ ╚═════╝   ╚═════╝  ╚══════╝  ╚═════╝`

// Banner writes the banner and the version of the tool.
func Banner(w io.Writer, version string, o Options) {
	fmt.Fprintln(w, paint(banner, cyan+bold, o))
	fmt.Fprintf(w, "%s\n\n", paint(":: Gaebolg CLI "+version+" ::", muted, o))
}
