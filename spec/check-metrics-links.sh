#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cue_file="$repo_root/spec/metrics.cue"
source_root="$repo_root/pkg"

mapfile -t cue_ids < <({
  sed -n '/#MetricsMutationCoverage:/,/^})/p' "$cue_file"
  sed -n '/#MetricsInventoryMutationCoverage:/,/^})/p' "$cue_file"
} | sed -n 's/^[[:space:]]*"\([a-z0-9-]*\)":.*/\1/p' | sort -u)
mapfile -t implementation_ids < <(find "$source_root" -type f -name '*.go' ! -name '*_test.go' -print0 | xargs -0 grep -hoE 'Metrics(Mutation|InventoryMutation): [a-z0-9-]+' | awk '{print $2}' | sort -u)
mapfile -t test_ids < <(find "$source_root" -type f -name '*_test.go' -print0 | xargs -0 grep -hoE 'MetricsContractTest: [a-z0-9-]+' | awk '{print $2}' | sort -u)

if ((${#cue_ids[@]} == 0)); then
  echo "No Metrics mutation IDs found in $cue_file" >&2
  exit 1
fi

failed=0
for id in "${cue_ids[@]}"; do
  if ! printf '%s\n' "${implementation_ids[@]}" | grep -Fxq "$id"; then
    echo "Missing Go implementation link for Metrics mutation: $id" >&2
    failed=1
  fi
  if ! printf '%s\n' "${test_ids[@]}" | grep -Fxq "$id"; then
    echo "Missing Go test link for Metrics mutation: $id" >&2
    failed=1
  fi
done
for id in "${implementation_ids[@]}" "${test_ids[@]}"; do
  if ! printf '%s\n' "${cue_ids[@]}" | grep -Fxq "$id"; then
    echo "Unknown Go Metrics mutation/test link: $id" >&2
    failed=1
  fi
done

if ((failed)); then
  exit 1
fi
printf 'Metrics traceability: %d CUE mutations linked to Go implementation and tests.\n' "${#cue_ids[@]}"
