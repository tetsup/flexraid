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
mapfile -t cue_event_kinds < <({ sed -n '/queuedEventKinds:/p' "$cue_file"; sed -n '/domainEventKinds:/p' "$repo_root/spec/metrics_domains.cue"; } | grep -oE '"[a-z0-9-]+"' | tr -d '"' | sort -u)
mapfile -t implementation_event_kinds < <(find "$source_root" -type f -name '*.go' ! -name '*_test.go' -print0 | xargs -0 grep -hoE 'MetricsEventKind: [a-z0-9-]+' | awk '{print $2}' | sort -u)
mapfile -t test_event_kinds < <(find "$source_root" -type f -name '*_test.go' -print0 | xargs -0 grep -hoE 'MetricsEventContractTest: [a-z0-9-]+' | awk '{print $2}' | sort -u)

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

for kind in "${cue_event_kinds[@]}"; do
  if ! printf '%s\n' "${implementation_event_kinds[@]}" | grep -Fxq "$kind"; then
    echo "Missing Go event type link for Metrics event kind: $kind" >&2
    failed=1
  fi
  if ! printf '%s\n' "${test_event_kinds[@]}" | grep -Fxq "$kind"; then
    echo "Missing Go test link for Metrics event kind: $kind" >&2
    failed=1
  fi
done
for kind in "${implementation_event_kinds[@]}" "${test_event_kinds[@]}"; do
  if ! printf '%s\n' "${cue_event_kinds[@]}" | grep -Fxq "$kind"; then
    echo "Unknown Go Metrics event kind/test link: $kind" >&2
    failed=1
  fi
done

if ((failed)); then
  exit 1
fi
printf 'Metrics traceability: %d mutations and %d event kinds linked to Go types and tests.\n' "${#cue_ids[@]}" "${#cue_event_kinds[@]}"
