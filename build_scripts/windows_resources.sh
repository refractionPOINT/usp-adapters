#!/bin/bash
# Generate the Windows resources of the adapter: the version information shown
# in Explorer's Details tab (product name, company, copyright, version) and
# the executable's icon.
#
# The output is a .syso file in the adapter's package. `go build` links any
# .syso it finds there, and the _windows_amd64 suffix restricts this one to
# that target, so builds for other platforms sharing the checkout ignore it.
# Run this before building for Windows; without it the build still works, the
# executable just has no version information and the default icon.
#
# The static fields are in build_scripts/windows_resources/versioninfo.json.
# The version comes from the release tag: vMAJOR.MINOR.PATCH becomes the
# numeric file version MAJOR.MINOR.PATCH.0 and is displayed without the "v".
# A tag of another form is displayed as is, with a numeric version of 0.0.0.0.
#
# Usage: windows_resources.sh <version-tag> [package-dir]
set -euo pipefail

# The generator is fetched at a pinned version and checked against the Go
# checksum database like any module.
GOVERSIONINFO='github.com/josephspurrier/goversioninfo/cmd/goversioninfo@v1.7.0'

if [ $# -lt 1 ] || [ $# -gt 2 ] || [ -z "$1" ]; then
  echo "usage: $0 <version-tag> [package-dir]" >&2
  exit 1
fi
tag="$1"
root="$(cd "$(dirname "$0")/.." && pwd)"
pkg="${2:-$root/containers/general}"
res="$root/build_scripts/windows_resources"

major=0 minor=0 patch=0
display="$tag"
if [[ "$tag" =~ ^v?([0-9]+)\.([0-9]+)\.([0-9]+) ]]; then
  major="${BASH_REMATCH[1]}"
  minor="${BASH_REMATCH[2]}"
  patch="${BASH_REMATCH[3]}"
  display="${tag#v}"
fi
# Each part of a Windows version is 16 bits.
for part in "$major" "$minor" "$patch"; do
  if [ "$part" -gt 65535 ]; then
    echo "$0: version part $part of $tag does not fit a Windows version" >&2
    exit 1
  fi
done

# The generator runs on the build machine, whatever the target of the
# surrounding build step.
env -u GOOS -u GOARCH -u GOFLAGS go run "$GOVERSIONINFO" \
  -64 \
  -icon "$res/limacharlie.ico" \
  -ver-major "$major" -ver-minor "$minor" -ver-patch "$patch" -ver-build 0 \
  -product-ver-major "$major" -product-ver-minor "$minor" -product-ver-patch "$patch" -product-ver-build 0 \
  -file-version "$display" \
  -product-version "$display" \
  -copyright "Copyright (C) $(date -u +%Y) refractionPOINT" \
  -o "$pkg/resource_windows_amd64.syso" \
  "$res/versioninfo.json"

echo "wrote $pkg/resource_windows_amd64.syso for $tag"
