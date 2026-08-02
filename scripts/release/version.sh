#!/bin/sh

# Version helpers shared by local release scripts and GitHub Actions.
# The root workspace package version is the single source of truth.

workspace_version() {
  version=$(awk '
    /^\[workspace\.package\]$/ { in_workspace_package = 1; next }
    /^\[/ { in_workspace_package = 0 }
    in_workspace_package && $1 == "version" {
      value = $3
      gsub(/"/, "", value)
      print value
      exit
    }
  ' "$1/Cargo.toml")

  if [ -z "$version" ]; then
    echo "workspace.package.version is missing from $1/Cargo.toml" >&2
    return 1
  fi
  printf '%s\n' "$version"
}

validate_release_version() {
  version=$1
  if ! printf '%s\n' "$version" | grep -Eq '^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$'; then
    echo "release version must be SemVer MAJOR.MINOR.PATCH or a prerelease: $version" >&2
    return 1
  fi
}

next_release_version() {
  version=$1
  bump=${2:-patch}
  if ! printf '%s\n' "$version" | grep -Eq '^[0-9]+\.[0-9]+\.[0-9]+$'; then
    echo "automatic version bump requires a stable MAJOR.MINOR.PATCH version, got $version" >&2
    return 1
  fi

  old_ifs=$IFS
  IFS=.
  set -- $version
  IFS=$old_ifs

  major=$1
  minor=$2
  patch=$3

  case "$bump" in
    major)
      major=$((major + 1))
      minor=0
      patch=0
      ;;
    minor)
      minor=$((minor + 1))
      patch=0
      ;;
    patch)
      patch=$((patch + 1))
      ;;
    *)
      echo "version bump must be one of: patch, minor, major" >&2
      return 1
      ;;
  esac

  printf '%s.%s.%s\n' "$major" "$minor" "$patch"
}

debian_version() {
  version=$1
  validate_release_version "$version" || return 1

  case "$version" in
    *-*)
      printf '%s~%s\n' "${version%%-*}" "${version#*-}"
      ;;
    *)
      printf '%s\n' "$version"
      ;;
  esac
}

validate_release_tag() {
  version=$1
  tag=$2
  validate_release_version "$version" || return 1
  expected_tag="v$version"
  if [ "$tag" != "$expected_tag" ]; then
    echo "release tag must equal $expected_tag, got $tag" >&2
    return 1
  fi
}
