# Releasing Gaebolg

A maintainer pushes two tags, and
[`.github/workflows/release.yml`](.github/workflows/release.yml) does the rest.
A release consists of:

- archives of `gaebolg` and `gaebolg-cli` for Linux and macOS (amd64 and arm64)
  and Windows (amd64), with `SHA256SUMS`, on GitHub Releases;
- the images `ghcr.io/traffic-hunter/gaebolg` and
  `ghcr.io/traffic-hunter/gaebolg-cli` for Linux on amd64 and arm64;
- the Go modules `github.com/traffic-hunter/gaebolg` and
  `github.com/traffic-hunter/gaebolg/cli`, which Go reads from the tags.

## Versions

Versions follow [Semantic Versioning](https://semver.org). While the major
version is 0, a minor version may change the settings or the Go API, and its
release notes say so. A patch version only fixes. The wire contract under
"Project Scope" in [`README.md`](README.md) holds in every version.

A release has two tags on one commit of `main`: `v0.1.0` for the server and
`cli/v0.1.0` for the command-line tool, whose module is in a directory of its
own. The `v` is required: Go does not take `0.1.0` for a version. A release
candidate is `v0.1.0-rc.1` with `cli/v0.1.0-rc.1`. It is marked as a
pre-release, and its images do not become `latest` or `0.1`.

Never move or reuse a tag that has been public. The Go module proxy and its
checksum database keep the first content they saw, so a moved tag breaks
`go install` for others. Release the next version instead.

## Steps

1. Merge a pull request that prepares the documents: the status note in
   [`README.md`](README.md), the supported versions in
   [`SECURITY.md`](SECURITY.md), and [`ROADMAP.md`](ROADMAP.md).
   Raise the `go` line of `go.mod` and `cli/go.mod` to the newest patch version
   of Go in the same pull request. The released binaries are built with that
   version and carry its security fixes.

2. Wait for CI to pass on `main`, then tag that commit and push both tags at
   once:

   ```bash
   git switch main && git pull --ff-only
   git tag v0.1.0
   git tag cli/v0.1.0
   scripts/check-release-tags.sh v0.1.0
   git push --atomic origin v0.1.0 cli/v0.1.0
   ```

3. Watch the `Release` workflow. It checks the tags, runs CI, builds the
   archives, starts both images, drafts the GitHub release, pushes the images,
   and publishes the release.

4. Try what was published:

   ```bash
   go install github.com/traffic-hunter/gaebolg/cmd/gaebolg@v0.1.0
   go install github.com/traffic-hunter/gaebolg/cli/cmd/gaebolg-cli@v0.1.0
   gaebolg-cli version
   docker run --rm -p 61613:61613 ghcr.io/traffic-hunter/gaebolg:0.1.0
   ```

5. Edit the generated release notes. Put changes that users must act on first.

Make a release candidate the same way before a release that changes the
workflow, the images, or the wire behavior.

## The first release

- The repository must be public before the first tag that others should use.
  Until then `go install` and the downloads work only for members.
- Release candidate tags pushed while the repository is private may be deleted
  before it becomes public, since the Go module proxy has not seen them.
- GitHub creates each container package as private. After the first push, make
  both public under the package's settings.

## When something goes wrong

- **The workflow failed before the release was published.** If the cause is
  outside the repository, run the failed jobs again; the workflow replaces its
  draft. If the code has to change, release the next version.
- **A published release is broken.** Fix it on `main` and release the next
  patch version. Say in the notes of the broken one which version replaces it.
  If nobody should use the Go module at that version, add a
  [`retract`](https://go.dev/ref/mod#go-mod-file-retract) line to `go.mod` in
  the new version.

## Building the files locally

```bash
scripts/build-release.sh
docker build --tag gaebolg --file Dockerfile dist
docker build --tag gaebolg-cli --file cli/Dockerfile dist
scripts/smoke-test-images.sh gaebolg gaebolg-cli
```

Without a tag as its argument, `build-release.sh` names the files `devel` and
does not check the version in the binaries. CI runs these commands on every pull
request.
