#!/usr/bin/env bash
# Checks that a release can be made from a tag: the tag is a version, the tag of the
# command-line tool's module is on the same commit, and that commit is on main.
#
# Usage: scripts/check-release-tags.sh v0.1.0
set -euo pipefail

tag="$1"

if ! [[ "${tag}" =~ ^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-rc\.[1-9][0-9]*)?$ ]]; then
  echo "${tag} is not a version such as v0.1.0 or v0.1.0-rc.1" >&2
  exit 1
fi

commit="$(git rev-parse --verify --quiet "refs/tags/${tag}^{commit}")" || {
  echo "there is no tag ${tag}" >&2
  exit 1
}
cli_commit="$(git rev-parse --verify --quiet "refs/tags/cli/${tag}^{commit}")" || {
  echo "there is no tag cli/${tag}; the module under cli/ needs one of its own" >&2
  exit 1
}
if [ "${commit}" != "${cli_commit}" ]; then
  echo "${tag} is on ${commit}, but cli/${tag} is on ${cli_commit}" >&2
  exit 1
fi
if ! git merge-base --is-ancestor "${commit}" refs/remotes/origin/main; then
  echo "${tag} is on ${commit}, which is not on main" >&2
  exit 1
fi
echo "${tag} and cli/${tag} are on ${commit}"
