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

// Package render writes monitor snapshots as text for a terminal: a dashboard with an
// overview, a queue and a runtime view, and the queue table on its own. Color is optional,
// so the output can also go to a file or a pipe.
//
// The golden files under testdata hold the expected output; go test -update rewrites them.
package render
