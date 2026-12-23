#!/usr/bin/env bash
# Builds the server and the command-line tool for every released platform into dist/:
# a directory and an archive for each, and SHA256SUMS.
#
# Usage: scripts/build-release.sh [tag]
#
# With a tag such as v0.1.0, the build fails unless both binaries carry that version. Go
# takes the version from the git tags of the checked-out commit, v0.1.0 for the server and
# cli/v0.1.0 for the tool. Without a tag, the files are named "devel" and nothing is checked.
set -euo pipefail

tag="${1:-}"
version="${tag#v}"
version="${version:-devel}"

root="$(cd "$(dirname "$0")/.." && pwd)"
dist="${root}/dist"
rm -rf "${dist}"
mkdir -p "${dist}"

# licenses writes the license and notice files of Go and of every module that a package is
# built from for GOOS and GOARCH.
licenses() {
  local package="$1" module dir file found

  echo "This program includes the software below, under the licenses that follow."
  printf '\n==== The Go standard library and runtime ====\n\n'
  cat "$(go env GOROOT)/LICENSE"

  go list -deps -f '{{with .Module}}{{if not .Main}}{{.Path}} {{.Version}}|{{.Dir}}{{end}}{{end}}' "${package}" |
    sort -u | sed '/^$/d' |
    while IFS='|' read -r module dir; do
      found=""
      for file in "${dir}"/LICENSE* "${dir}"/COPYING* "${dir}"/NOTICE*; do
        [ -f "${file}" ] || continue
        case "$(basename "${file}")" in NOTICE*) ;; *) found=yes ;; esac
        printf '\n==== %s: %s ====\n\n' "${module}" "$(basename "${file}")"
        cat "${file}"
      done
      if [ -z "${found}" ]; then
        echo "no license file in ${module}" >&2
        exit 1
      fi
    done
}

# build builds one command for one platform and archives it.
build() {
  local name="$1" module="$2" os="$3" arch="$4"
  local out="${name}-${version}-${os}-${arch}" binary="${name}" stamped

  if [ "${os}" = windows ]; then
    binary="${name}.exe"
  fi
  mkdir "${dist}/${out}"
  (
    cd "${root}/${module}"
    export CGO_ENABLED=0 GOOS="${os}" GOARCH="${arch}"
    go build -trimpath -ldflags "-s -w" -o "${dist}/${out}/${binary}" "./cmd/${name}"
    licenses "./cmd/${name}" >"${dist}/${out}/THIRD_PARTY_LICENSES"
  )

  if [ -n "${tag}" ]; then
    stamped="$(go version -m "${dist}/${out}/${binary}" | awk '$1 == "mod" { print $3 }')"
    if [ "${stamped}" != "${tag}" ]; then
      echo "${out} carries version ${stamped}, not ${tag}" >&2
      exit 1
    fi
  fi

  cp "${root}/LICENSE" "${root}/NOTICE" "${dist}/${out}/"
  if [ "${name}" = gaebolg ]; then
    cp "${root}/gaebolg.example.yml" "${dist}/${out}/"
  fi

  if [ "${os}" = windows ]; then
    (cd "${dist}" && zip -qr "${out}.zip" "${out}")
  else
    tar -C "${dist}" -czf "${dist}/${out}.tar.gz" "${out}"
  fi
  echo "built ${out}"
}

for platform in linux/amd64 linux/arm64 darwin/amd64 darwin/arm64 windows/amd64; do
  build gaebolg . "${platform%/*}" "${platform#*/}"
  build gaebolg-cli cli "${platform%/*}" "${platform#*/}"
done

(cd "${dist}" && shasum -a 256 -- *.tar.gz *.zip >SHA256SUMS)
