#!/bin/sh
# Check both unpublished modules together without committing a local replacement.
set -eu
cd "$(dirname "$0")/.."
export GOWORK=off GOTOOLCHAIN=go1.26.1
candidate_dir=$(mktemp -d)
trap 'rm -rf "$candidate_dir"' EXIT
cp go.mod go.sum ./*.go "$candidate_dir/"
cp Makefile "$candidate_dir/"
cp -R plugin "$candidate_dir/plugin"
cd "$candidate_dir/plugin"
# First check the committed dependency metadata without a replacement. The
# subsequent candidate-only replacement raises the minimum Go version and
# changes the module graph. Tidy only the scratch SDK against that root.
go mod tidy -diff
go mod edit -replace="github.com/colony-2/pulse-provider-api=$candidate_dir"
go mod tidy -go=1.26.1
go list -m -json github.com/colony-2/pulse-provider-api
cd "$candidate_dir"
if [ "$#" -eq 0 ]; then
  set -- check-modules
fi
make "$@"
