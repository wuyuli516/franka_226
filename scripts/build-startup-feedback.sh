#!/usr/bin/env bash
set -euo pipefail

repo="$(CDPATH= cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
sdk="$(CDPATH= cd -- "${1:?usage: build-startup-feedback.sh LIBFRANKA_ROOT}" && pwd)"
mkdir -p -- "$repo/.native"
output="$(mktemp "$repo/.native/read_startup_pose.XXXXXX")"
trap 'rm -f -- "$output"' EXIT
"${CXX:-c++}" -std=c++17 -O2 -I"$sdk/include" -I/usr/include/eigen3 \
  "$repo/native/read_startup_pose.cpp" -L"$sdk/build" -Wl,-rpath,"$sdk/build" \
  -lfranka -pthread -o "$output"
chmod 700 "$output"
mv -f -- "$output" "$repo/.native/read_startup_pose"
