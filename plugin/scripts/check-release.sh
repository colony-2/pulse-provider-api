#!/bin/sh
# Verify a published nested-module tag from an independent module and fresh cache.
# This script does not create, merge, tag, push, or release repository changes.
set -eu
version=${1:?published version such as v0.1.0 required}
case "$version" in v[0-9]*.[0-9]*.[0-9]*) ;; *) echo 'invalid module version' >&2; exit 1;; esac
sdk_root=$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)
root_module=github.com/colony-2/pulse-provider-api
sdk_module=$root_module/plugin
root_pin=$(awk -v module="$root_module" '$1 == module {print $2}' "$sdk_root/go.mod")
[ -n "$root_pin" ] || { echo 'expected root pin missing from SDK go.mod' >&2; exit 1; }
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
consumer_dir=$scratch/consumer
mkdir -p "$consumer_dir/author" "$consumer_dir/host" "$scratch/modcache"
cp "$sdk_root/examples/provider/main.go" "$consumer_dir/author/main.go"
cp "$sdk_root/examples/host/main.go" "$consumer_dir/host/main.go"
mkdir "$consumer_dir/reverse-host" "$consumer_dir/reverse-provider"
cp "$sdk_root/examples/reverse-host/main.go" "$consumer_dir/reverse-host/main.go"
cp "$sdk_root/examples/reverse-provider/main.go" "$consumer_dir/reverse-provider/main.go"
cp "$sdk_root/scripts/reverse-consumer.go" "$consumer_dir/reverse-consumer.go"

cd "$consumer_dir"
export GOWORK=off GOTOOLCHAIN=go1.26.1
export GOMODCACHE="$scratch/modcache"
printf 'module example.org/published-consumer\n\ngo 1.26.1\n' > go.mod
go get "$sdk_module@$version"
go mod tidy
replacements=$(go list -m -f '{{if .Replace}}{{.Path}}{{end}}' all)
[ -z "$replacements" ] || { echo 'replacement found' >&2; exit 1; }
selected_sdk=$(go list -m -f '{{.Version}}' "$sdk_module")
[ "$selected_sdk" = "$version" ] || { echo "SDK version: selected $selected_sdk, expected $version" >&2; exit 1; }
selected_root=$(go list -m -f '{{.Version}}' "$root_module")
[ "$selected_root" = "$root_pin" ] || { echo "root version: selected $selected_root, expected $root_pin" >&2; exit 1; }
go list -m -json "$sdk_module" "$root_module"
go build -o author-bin ./author
go build -o host-bin ./host
./host-bin "$consumer_dir/author-bin"

go build -o reverse-host-bin ./reverse-host
go build -o reverse-provider-bin ./reverse-provider
go run reverse-consumer.go "$consumer_dir/reverse-host-bin" "$consumer_dir/reverse-provider-bin"
