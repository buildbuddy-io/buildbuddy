#!/bin/bash

repo_hash=$(git rev-parse --show-toplevel | cksum | awk '{print $1}')
output_base="${BUILDFIX_OUTPUT_BASE:-${XDG_CACHE_HOME:-$HOME/.cache}/bazel-buildfix/$repo_hash}"

for bazel_cmd in bb bazelisk bazel; do
  if command -v "$bazel_cmd" >/dev/null 2>&1; then
    exec env BUILDFIX_OUTPUT_BASE="$output_base" \
			"$bazel_cmd" --output_base="$output_base" --max_idle_secs=60 \
			run -- //tools/lint -fix "$@" -bazel_output_base="$output_base"
  fi
done

echo "ERROR: couldn't find bb, bazel, or bazelisk in PATH" >&2
exit 1
