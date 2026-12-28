#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$REPO_ROOT"

echo "==> Running SDK conformance tests via cargo test -p schedar --test sdk_conformance"
cargo test --offline -p schedar --test sdk_conformance -- --nocapture

echo "==> Running Go SDK unit tests"
(cd sdks/go && GOPROXY=off go test -v ./...)

echo "==> Running Python SDK unit tests"
PYTHONPATH=sdks/python python3 -m unittest discover -s sdks/python/tests -v

if command -v gradle >/dev/null 2>&1; then
  echo "==> Running Java SDK self-tests"
  gradle -p sdks/java --offline --no-daemon check
fi

if command -v clang++ >/dev/null 2>&1; then
  echo "==> Running C++ SDK core unit tests"
  tmp_cpp="$(mktemp)"
  clang++ -std=c++17 -Wall -Wextra -Werror -I sdks/cpp/include sdks/cpp/tests/test_sdk.cpp -o "$tmp_cpp"
  "$tmp_cpp"
  rm -f "$tmp_cpp"
fi
