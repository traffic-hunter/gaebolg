# Contributing to Gaebolg

Thanks for taking the time to improve Gaebolg.

Gaebolg is a community project.
We welcome contributions from everyone.

For a substantial change, open an issue first. This gives maintainers and
contributors a place to agree on the problem and the shape of the solution
before implementation begins.

- Environment: the Go version in [`go.mod`](go.mod) or newer (Go 1.26 today)

## Code Style

- Format every Go file with `gofmt`. CI fails when `gofmt -l .` lists a file.
- Every Go file starts with the Apache 2.0 notice below, followed by a blank
  line. In a file with a `//go:build` line the notice comes first. A new file
  carries the year it is written in. The `goheader` linter checks the notice.

```go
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
```

- Every package has a package comment in its `doc.go`. The comment says what
  the package does and what it leaves to other packages. A new package gets a
  `doc.go`, and a package whose role changes gets its comment updated. The
  `cmd/gaebolg` command keeps its comment above `package main`.
- Keep the package boundaries. `internal/transport` moves bytes and knows
  nothing about STOMP. `internal/dispatch` delivers messages and does not
  import `internal/transport`, and `internal/transport` does not import it.
  `internal/stomp` is the only package that may know both.
- Handle the errors you receive. `errcheck` fails the lint job on a dropped
  error outside `_test.go` files. Errors the caller can do nothing about, such
  as the one from `Close`, are exempt.
- Treat the wire behavior as a contract. Error codes, headers, and receipts
  that clients rely on must not change. When a change makes Gaebolg behave
  differently on the wire, say so in the pull request.

## Contribution Convention

Keep each contribution small enough to review with confidence.
If a change touches unrelated behavior, split it into separate commits or separate pull requests.

Use branch names that describe the change in plain kebab-case.
For example, `add-stomp-frame-codec` or `add-tls-and-socket-options`.

Write commit messages as short imperative sentences.
Do not use prefixes such as `feat:`, `fix:`, or `test:`.
Good examples:

- `Add a STOMP frame codec with a frame size limit`
- `Shut the server down gracefully and recover from handler panics`
- `Run golangci-lint with a license header check in CI`

## Checks

CI runs four jobs on every pull request, defined in
[`.github/workflows/ci.yml`](.github/workflows/ci.yml). Run the same commands
before opening a pull request.

The `Build and test` job:

```bash
gofmt -l .
go vet ./...
go build ./...
go test -race ./...
```

`gofmt -l .` must print nothing. Run `gofmt -w` on the files it lists.

Run the server from its source with the example settings, which hold the
defaults:

```bash
go run ./cmd/gaebolg -config gaebolg.example.yml
```

The command-line tool under `cli/` is a module of its own, so the server does
not carry its dependencies, and `./...` at the root leaves it out. The
`Build and test the CLI` job runs the same commands in it:

```bash
cd cli
go vet ./...
go build ./...
go test -race ./...
```

The tool keeps its own copy of the monitor's JSON types. The fixtures under
`internal/monitor/testdata` (`snapshot.json`, `settings.json`,
`queue-policy.json` and `purged.json`) are checked by the tests of both
modules, so a change to the monitor's JSON must change the fixtures and the
tool together. The expected output of the dashboard, the settings view and the
queue policy view is in golden files under
`cli/internal/render/testdata`; after changing the output, rewrite them with
`go test ./internal/render -update` from `cli/` and review the diff.

The `Lint` job runs golangci-lint v2.16 with the settings in
[`.golangci.yml`](.golangci.yml): the standard linters (`errcheck`, `govet`,
`ineffassign`, `staticcheck`, `unused`) and `goheader` for the license notice.
Without a local installation, run it through the Go toolchain:

```bash
go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.16.0 run ./...
(cd cli && go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.16.0 run ./...)
```

The `Build the release files and images` job builds what a release publishes and
starts the images. It needs Docker, and matters when you change `scripts/`, a
`Dockerfile`, or the dependencies. [`RELEASING.md`](RELEASING.md) has its
commands and describes how maintainers make a release.

`internal/stomp` has fuzz tests for the frame decoder and the header escapes.
`go test` runs them on their seed inputs only. After changing the decoder, run
them for a while:

```bash
go test -run='^$' -fuzz=FuzzDecoder -fuzztime=30s ./internal/stomp
go test -run='^$' -fuzz=FuzzHeaderEscape -fuzztime=30s ./internal/stomp
```

## Compatibility

While the major version is 0, a minor version may change the settings or the Go
API; [`RELEASING.md`](RELEASING.md) has the rules. Everything under `internal/`
can change at any time.

What a STOMP client sees is the contract that matters now: frames, headers,
error codes, receipts, and default values. Treat a change to any of them as a
public contract change and describe it in the pull request.

## Pull Requests

Open pull requests as drafts while the design is still changing.
Mark the pull request ready only after the implementation, tests, and documentation are aligned.

Use the repository
[pull request template](.github/pull_request_template.md).
Keep the sections focused:

- `Motivation`: explain the problem or reason for the change.
- `Modification`: describe what changed in the code.
- `Result`: describe the outcome and include validation commands.

Do not include local editor files, generated caches, secrets, or unrelated formatting changes.
If a change requires follow-up work, mention it clearly in the pull request body instead of hiding it in the diff.

## Licensing

Gaebolg is distributed under the [Apache License 2.0](LICENSE). By submitting
a contribution, you confirm that you have the right to provide it and agree
that it may be distributed under the same license.

## Community

All contributors are expected to follow the
[Code of Conduct](CODE_OF_CONDUCT.md). Security issues should be reported
privately as described in the [Security Policy](SECURITY.md).
