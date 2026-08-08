#!/bin/sh
set -eu

ROOT_DIR=$(CDPATH= cd -- "$(dirname "$0")/../.." && pwd)
# shellcheck disable=SC1091
. "$ROOT_DIR/scripts/release/version.sh"

BUMP=patch
PUSH=0

while [ $# -gt 0 ]; do
  case "$1" in
    patch|minor|major)
      BUMP=$1
      ;;
    --push)
      PUSH=1
      ;;
    -h|--help)
      cat <<'EOF'
Usage: scripts/release/create-release-tag.sh [patch|minor|major] [--push]

Bumps the workspace version, commits the change, and creates an annotated v<version> tag.
With --push, it also pushes the commit to main and the tag to origin.
EOF
      exit 0
      ;;
    *)
      echo "unknown argument: $1" >&2
      exit 1
      ;;
  esac
  shift
done

current_branch=$(git -C "$ROOT_DIR" branch --show-current)

if [ -n "$(git -C "$ROOT_DIR" status --porcelain)" ]; then
  echo "working tree must be clean before creating a release tag" >&2
  exit 1
fi

git -C "$ROOT_DIR" fetch origin main --tags
if [ "$(git -C "$ROOT_DIR" rev-parse HEAD)" != "$(git -C "$ROOT_DIR" rev-parse origin/main)" ]; then
  if [ -n "$current_branch" ]; then
    echo "run this from the current origin/main commit; $current_branch is not up to date" >&2
  else
    echo "run this from the current origin/main commit; checkout is not pointing at origin/main" >&2
  fi
  exit 1
fi

eval "$(sh "$ROOT_DIR/scripts/release/bump-version.sh" "$BUMP")"
TAG="v$new_version"

# Version bumps often replace same-length strings such as 0.1.2 -> 0.1.3.
# Refresh mtimes so Git cannot treat Cargo.lock as racily clean after a fast commit.
sleep 1
touch "$ROOT_DIR/Cargo.toml" "$ROOT_DIR/Cargo.lock"

for file in Cargo.toml Cargo.lock; do
  if ! git -C "$ROOT_DIR" diff --name-only -- "$file" | grep -qx "$file"; then
    echo "$file was not updated for $TAG" >&2
    exit 1
  fi
done

if git -C "$ROOT_DIR" rev-parse --verify "refs/tags/$TAG" >/dev/null 2>&1; then
  echo "tag already exists locally: $TAG" >&2
  exit 1
fi
if git -C "$ROOT_DIR" ls-remote --exit-code --tags origin "refs/tags/$TAG" >/dev/null 2>&1; then
  echo "tag already exists on origin: $TAG" >&2
  exit 1
fi

git -C "$ROOT_DIR" config user.name 'github-actions[bot]'
git -C "$ROOT_DIR" config user.email '41898282+github-actions[bot]@users.noreply.github.com'
git -C "$ROOT_DIR" add Cargo.toml Cargo.lock
for file in Cargo.toml Cargo.lock; do
  if ! git -C "$ROOT_DIR" diff --cached --name-only -- "$file" | grep -qx "$file"; then
    echo "$file was not staged for $TAG" >&2
    exit 1
  fi
done
git -C "$ROOT_DIR" commit -m "chore(release): $TAG"
if [ -n "$(git -C "$ROOT_DIR" status --porcelain -- Cargo.toml Cargo.lock)" ]; then
  echo "release version files are dirty after committing $TAG" >&2
  exit 1
fi
git -C "$ROOT_DIR" tag -a "$TAG" -m "$TAG"

if [ "$PUSH" -eq 1 ]; then
  git -C "$ROOT_DIR" push origin HEAD:main
  git -C "$ROOT_DIR" push origin "$TAG"
else
  cat <<EOF
Created local commit and tag:
  $TAG

To publish:
  git push origin HEAD:main
  git push origin $TAG
EOF
fi
