#!/usr/bin/env bash
# Prints the section of CHANGELOG.md for one version, without its heading.
#
#   release-notes.sh <version>
#
# Exits 1 if the changelog has no such section or the section is empty: a release whose notes are
# blank is a release nobody wrote down, and the place to find that out is before it is published.
set -u
version="${1:?usage: release-notes.sh <version>}"
changelog="$(dirname -- "$0")/../../CHANGELOG.md"

notes=$(awk -v heading="## [$version]" '
    index($0, heading) == 1 { found = 1; next }
    found && /^## \[/       { exit }
    found                   { print }
' "$changelog")

if [ -z "$(printf '%s' "$notes" | tr -d '[:space:]')" ]; then
    echo "CHANGELOG.md has no notes under '## [$version]'" >&2
    exit 1
fi
printf '%s\n' "$notes"
