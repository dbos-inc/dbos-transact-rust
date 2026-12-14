#!/usr/bin/env bash
# Runs the test selection `$TESTS` names, teeing cargo's output to `$RUNNER_TEST_LOG`:
#
#   all                 every test target and the doctests
#   migrations          only the `migrations` binary
#   all-but-migrations  every other test target, then the doctests
#
# The database is whatever the environment says: `DBOS_TEST_USE_COCKROACH_DB` and the image
# overrides `crates/test-support` reads. Used by the `test` job in ci.yml and by nightly.yml.
#
# Teed rather than piped away, so the run survives as a file the workflow uploads. `pipefail` is
# what makes that safe: a failing `cargo test` still fails the script instead of being masked by
# `tee`'s exit code.
#
# `--no-fail-fast` because each test file is its own binary and the first to fail aborts the rest:
# in #15 a failure in `children` hid an identical one in `events` and left nine binaries unrun. For
# the same reason the doctests, which need an invocation of their own once test targets are named,
# run whether or not the targets before them passed.
set -euo pipefail

: "${TESTS:?}" "${RUNNER_TEST_LOG:?}"

case "$TESTS" in
  all)
    cargo test --all-features --no-fail-fast 2>&1 | tee "$RUNNER_TEST_LOG"
    ;;
  migrations)
    cargo test --all-features --no-fail-fast -p dbos --test migrations 2>&1 \
      | tee "$RUNNER_TEST_LOG"
    ;;
  all-but-migrations)
    targets=$(cargo metadata --no-deps --format-version 1 | jq -r \
      '.packages[].targets[] | select(.kind == ["test"] and .name != "migrations")
       | "--test=\(.name)"')
    status=0
    # shellcheck disable=SC2086 # one argument per target
    cargo test --workspace --all-features --no-fail-fast --lib --bins $targets 2>&1 \
      | tee "$RUNNER_TEST_LOG" || status=$?
    cargo test --workspace --all-features --no-fail-fast --doc 2>&1 \
      | tee -a "$RUNNER_TEST_LOG" || status=$?
    exit "$status"
    ;;
  *)
    echo "::error::unknown test selection: $TESTS"
    exit 1
    ;;
esac
