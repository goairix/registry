#!/usr/bin/env bash
set -euo pipefail

TAG="${TAG:?TAG is required}"
REPO_URL="${REPO_URL:-https://github.com/goairix/registry}"
MODULE_ROOT="github.com/goairix/registry"

resolve_module() {
  if [[ "$TAG" =~ ^backend/([^/]+)/(v.+)$ ]]; then
    local name="${BASH_REMATCH[1]}"
    MODULE_DIR="backend/${name}"
    MODULE_PATH="${MODULE_ROOT}/backend/${name}"
    VERSION="${BASH_REMATCH[2]}"
    TAG_PREFIX="backend/${name}/v"
  elif [[ "$TAG" =~ ^grpc/(v.+)$ ]]; then
    MODULE_DIR="grpc"
    MODULE_PATH="${MODULE_ROOT}/grpc"
    VERSION="${BASH_REMATCH[1]}"
    TAG_PREFIX="grpc/v"
  elif [[ "$TAG" =~ ^(v.+)$ ]]; then
    MODULE_DIR="."
    MODULE_PATH="${MODULE_ROOT}"
    VERSION="${BASH_REMATCH[1]}"
    TAG_PREFIX="v"
  else
    echo "Unsupported tag format: $TAG (expected v*, grpc/v*, or backend/<name>/v*)" >&2
    exit 1
  fi

  if [[ ! -f "${MODULE_DIR}/go.mod" ]]; then
    echo "Module go.mod not found for ${TAG} at ${MODULE_DIR}/go.mod" >&2
    exit 1
  fi
}

cmd_resolve() {
  resolve_module
  if ! git rev-parse --verify --quiet "refs/tags/${TAG}" >/dev/null; then
    echo "Tag does not exist in repository: ${TAG}" >&2
    exit 1
  fi

  local notes_file="${RUNNER_TEMP:-/tmp}/release-notes.md"
  local is_prerelease=0
  if [[ "$VERSION" == *-* ]]; then
    is_prerelease=1
  fi

  # Restrict to tags merged into TAG so side-branch tags (e.g. release/v0.1-go125) are never picked.
  # For stable releases, also skip prerelease (-rc/-beta) tags when choosing the changelog baseline.
  local prev_tag
  prev_tag="$(git -c versionsort.suffix=- tag --list "${TAG_PREFIX}*" --merged "$TAG" --sort=-v:refname | awk -v cur="$TAG" -v pre="$is_prerelease" -v pfx="$TAG_PREFIX" '
    found {
      ver = $0
      if (substr(ver, 1, length(pfx)) == pfx) ver = substr(ver, length(pfx) + 1)
      if (pre == 0 && index(ver, "-") > 0) next
      print
      exit
    }
    $0 == cur { found = 1 }
  ' || true)"

  local pathspecs=()
  if [[ "$MODULE_DIR" == "." ]]; then
    pathspecs=(. ':(exclude)grpc' ':(exclude)backend')
  else
    pathspecs=("${MODULE_DIR}")
  fi

  {
    echo "## ${MODULE_PATH} ${VERSION}"
    echo ""
    echo "### Install / Upgrade"
    echo '```bash'
    echo "go get ${MODULE_PATH}@${VERSION}"
    echo '```'
    echo ""
    echo "### Changes"
    if [[ -n "$prev_tag" ]]; then
      git log --pretty=format:'- %s (%h)' "${prev_tag}..${TAG}" -- "${pathspecs[@]}"
      echo ""
      echo ""
      echo "**Full Changelog**: ${REPO_URL}/compare/${prev_tag}...${TAG}"
    else
      git log --pretty=format:'- %s (%h)' -n 30 "${TAG}" -- "${pathspecs[@]}"
      echo ""
    fi
  } > "$notes_file"

  if [[ -n "${GITHUB_OUTPUT:-}" ]]; then
    {
      echo "module_dir=${MODULE_DIR}"
      echo "module_path=${MODULE_PATH}"
      echo "version=${VERSION}"
      echo "notes_file=${notes_file}"
    } >> "$GITHUB_OUTPUT"
  fi
}

cmd_publish() {
  resolve_module
  local notes_file="${NOTES_FILE:?NOTES_FILE is required}"
  local prerelease_flag=()
  if [[ "$VERSION" == *-* ]]; then
    prerelease_flag+=(--prerelease)
  fi
  if gh release view "$TAG" >/dev/null 2>&1; then
    gh release edit "$TAG" --title "${TAG}" --notes-file "$notes_file"
  else
    gh release create "$TAG" --title "${TAG}" --notes-file "$notes_file" "${prerelease_flag[@]}"
  fi
}

cmd_warm() {
  resolve_module
  local url="https://proxy.golang.org/${MODULE_PATH}/@v/${VERSION}.info"
  echo "Warming Go module proxy: ${url}"
  curl -fsSL "$url" >/dev/null || true
}

case "${1:-}" in
  resolve) cmd_resolve ;;
  publish) cmd_publish ;;
  warm)    cmd_warm ;;
  *)
    echo "Usage: $0 {resolve|publish|warm}" >&2
    exit 1
    ;;
esac
