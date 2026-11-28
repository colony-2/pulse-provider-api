#!/bin/sh
set -eu

if [ "$#" -ne 2 ]; then
  echo "usage: sh $0 CANDIDATE_REPOSITORY OUTPUT_DIRECTORY" >&2
  exit 2
fi

mkdir -p "$2"
output=$(cd "$2" && pwd)
exec > "$output/summary.log" 2>&1
for logfile in environment baseline-plain baseline-race candidate-plain candidate-race; do
  printf 'Not run; see summary.log.\n' > "$output/$logfile.log"
done

scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
fixture_dir=$(cd "$(dirname "$0")" && pwd)
candidate=$(cd "$1" && pwd)
base=329688994b0be4f040a0a60986843ebd16a2cbe2
patch="$fixture_dir/shutdown-test-only.patch"
export GOWORK=off
export GOFLAGS=

(
  set -x
  uname -a
  go version
  go env GOHOSTOS GOHOSTARCH GOOS GOARCH CGO_ENABLED CC
  printf 'Execution base: %s\n' "${C2J_EXECUTION_BASE:-unknown}"
  printf 'Baseline commit: %s\n' "$base"
  git -C "$candidate" rev-parse HEAD
  git -C "$candidate" status --short
  GIT_INDEX_FILE="$scratch/index" git -C "$candidate" add -A
  GIT_INDEX_FILE="$scratch/index" git -C "$candidate" write-tree
  sha256sum "$patch" "$fixture_dir/run-shutdown-matrix.sh"
) > "$output/environment.log" 2>&1

if [ "$(uname -s)" != Linux ] ||
   { [ "$(uname -m)" != aarch64 ] && [ "$(uname -m)" != arm64 ]; } ||
   [ "$(go env GOHOSTOS)/$(go env GOHOSTARCH)" != linux/arm64 ] ||
   [ "$(go env GOOS)/$(go env GOARCH)" != linux/arm64 ] ||
   [ "$(go env CGO_ENABLED)" != 1 ]; then
  echo 'Native Linux ARM64 with CGO enabled is required; see environment.log.'
  exit 2
fi

mkdir "$scratch/baseline"
git -C "$candidate" archive "$base" > "$scratch/baseline.tar"
tar -xf "$scratch/baseline.tar" -C "$scratch/baseline"
git -C "$scratch/baseline" apply "$patch"

failed=0
for tree in baseline candidate; do
  if [ "$tree" = baseline ]; then
    cd "$scratch/baseline/plugin"
    cases=DisconnectBeforeSocketConfirmation
    run='^TestCollectorShutdownDisconnectBeforeSocketConfirmation$'
    expected_exit=1
    outcome=FAIL
  else
    cd "$candidate/plugin"
    cases='AlreadyDisconnected DisconnectBeforeSocketConfirmation CleanupCallbackError CleanupTimeoutTransportLoss'
    run='^TestCollectorShutdown(AlreadyDisconnected|DisconnectBeforeSocketConfirmation|CleanupCallbackError|CleanupTimeoutTransportLoss)$'
    expected_exit=0
    outcome=PASS
  fi
  modfile="$scratch/$tree.mod"
  cp go.mod "$modfile"
  cp go.sum "$scratch/$tree.sum"
  go mod edit -modfile "$modfile" -require google.golang.org/grpc@v1.83.2

  for mode in plain race; do
    set --
    if [ "$mode" = race ]; then set -- -race; fi
    log="$output/$tree-$mode.log"
    result=0
    (
      set -x
      version=$(go list -mod=mod -modfile "$modfile" -m -f '{{.Version}}' google.golang.org/grpc) || exit 2
      test "$version" = v1.83.2 || exit 2
      go test -mod=mod -modfile "$modfile" "$@" -v -count=10 -run "$run" .
    ) > "$log" 2>&1 || result=$?
    printf '%s %s go test exit: %s (expected %s)\n' "$tree" "$mode" "$result" "$expected_exit"
    if [ "$result" -ne "$expected_exit" ]; then failed=1; fi
    if [ "$tree" = baseline ]; then
      false_cleanup=$(awk '/false ErrCleanup: budget still valid and zero worker cleanup callbacks/ { count++ } END { print count+0 }' "$log")
      printf '%s %s expected false ErrCleanup: %s/30\n' "$tree" "$mode" "$false_cleanup"
      if [ "$false_cleanup" -ne 30 ]; then failed=1; fi
    fi
    for case_name in $cases; do
      for transport in mtls key-tls key-http; do
        test_name="TestCollectorShutdown$case_name/$transport"
        count=$(awk -v outcome="$outcome:" -v name="$test_name" '$1=="---" && $2==outcome && $3==name { count++ } END { print count+0 }' "$log")
        printf '%s %s %s %s %s/10\n' "$tree" "$mode" "$test_name" "$outcome" "$count"
        if [ "$count" -ne 10 ]; then failed=1; fi
      done
    done
  done
done
exit "$failed"
