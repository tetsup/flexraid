#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cue_bin="${CUE_BIN:-cue}"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "$tmp_dir"' EXIT

if ! command -v "$cue_bin" >/dev/null 2>&1; then
  echo "CUE executable not found: $cue_bin" >&2
  exit 127
fi

passed=0
failed=0

run_case() {
  local name="$1"
  local schema="$2"
  local fixture="$3"
  local harness="$4"
  local expectation="$5"
  local dependency="${6:-}"
  local case_dir="$tmp_dir/$name"

  mkdir -p "$case_dir"
  cp "$repo_root/$schema" "$case_dir/schema.cue"
  if [[ -n "$dependency" ]]; then
    cp "$repo_root/$dependency" "$case_dir/dependency.cue"
  fi
  cp "$repo_root/$fixture" "$case_dir/input.json"
  printf 'package spec\n\n%s\n' "$harness" > "$case_dir/validation.cue"

  echo "::group::$name"
  if (cd "$case_dir" && {
    if [[ -n "$dependency" ]]; then
      "$cue_bin" vet -c schema.cue dependency.cue validation.cue input.json
    else
      "$cue_bin" vet -c schema.cue validation.cue input.json
    fi
  }); then
    if [[ "$expectation" == "pass" ]]; then
      echo "PASS: $name"
      ((passed += 1))
    else
      echo "FAIL: $name was expected to be rejected by cue vet" >&2
      ((failed += 1))
    fi
  else
    if [[ "$expectation" == "reject" ]]; then
      echo "PASS: $name was correctly rejected"
      ((passed += 1))
    else
      echo "FAIL: $name was expected to pass cue vet" >&2
      ((failed += 1))
    fi
  fi
  echo "::endgroup::"
}

run_case \
  "object-namespace-valid" \
  "spec/object_namespace.cue" \
  "spec/testdata/object_namespace_valid.json" \
  "namespace: #Namespace" \
  "pass"

run_case \
  "object-namespace-invalid" \
  "spec/object_namespace.cue" \
  "spec/testdata/object_namespace_invalid.json" \
  "namespace: #Namespace" \
  "reject"

run_case \
  "namespace-integrity-valid" \
  "spec/namespace_integrity.cue" \
  "spec/testdata/namespace_integrity_valid.json" \
  "namespace: #NamespaceSpecification" \
  "pass" \
  "spec/object_namespace.cue"

run_case \
  "namespace-integrity-invalid" \
  "spec/namespace_integrity.cue" \
  "spec/testdata/namespace_integrity_invalid.json" \
  "namespace: #NamespaceSpecification" \
  "reject" \
  "spec/object_namespace.cue"

run_case \
  "namespace-integrity-duplicate-name-invalid" \
  "spec/namespace_integrity.cue" \
  "spec/testdata/namespace_integrity_duplicate_name_invalid.json" \
  "namespace: #NamespaceSpecification" \
  "reject" \
  "spec/object_namespace.cue"

run_case \
  "namespace-integrity-detached-file-invalid" \
  "spec/namespace_integrity.cue" \
  "spec/testdata/namespace_integrity_detached_file_invalid.json" \
  "namespace: #NamespaceSpecification" \
  "reject" \
  "spec/object_namespace.cue"

run_case \
  "namespace-integrity-multiple-root-invalid" \
  "spec/namespace_integrity.cue" \
  "spec/testdata/namespace_integrity_multiple_root_invalid.json" \
  "namespace: #NamespaceSpecification" \
  "reject" \
  "spec/object_namespace.cue"

run_case \
  "namespace-integrity-missing-parent-invalid" \
  "spec/namespace_integrity.cue" \
  "spec/testdata/namespace_integrity_missing_parent_invalid.json" \
  "namespace: #NamespaceSpecification" \
  "reject" \
  "spec/object_namespace.cue"

run_case \
  "namespace-integrity-missing-target-invalid" \
  "spec/namespace_integrity.cue" \
  "spec/testdata/namespace_integrity_missing_target_invalid.json" \
  "namespace: #NamespaceSpecification" \
  "reject" \
  "spec/object_namespace.cue"

run_case \
  "namespace-integrity-non-file-target-invalid" \
  "spec/namespace_integrity.cue" \
  "spec/testdata/namespace_integrity_non_file_target_invalid.json" \
  "namespace: #NamespaceSpecification" \
  "reject" \
  "spec/object_namespace.cue"

run_case \
  "namespace-integrity-directory-cycle-invalid" \
  "spec/namespace_integrity.cue" \
  "spec/testdata/namespace_integrity_directory_cycle_invalid.json" \
  "namespace: #NamespaceSpecification" \
  "reject" \
  "spec/object_namespace.cue"

run_case \
  "namespace-integrity-directory-self-cycle-invalid" \
  "spec/namespace_integrity.cue" \
  "spec/testdata/namespace_integrity_directory_self_cycle_invalid.json" \
  "namespace: #NamespaceSpecification" \
  "reject" \
  "spec/object_namespace.cue"

run_case \
  "namespace-integrity-object-id-in-value-invalid" \
  "spec/namespace_integrity.cue" \
  "spec/testdata/namespace_integrity_object_id_in_value_invalid.json" \
  "namespace: #NamespaceSpecification" \
  "reject" \
  "spec/object_namespace.cue"

run_case \
  "namespace-integrity-invalid-object-key-invalid" \
  "spec/namespace_integrity.cue" \
  "spec/testdata/namespace_integrity_invalid_object_key_invalid.json" \
  "namespace: #NamespaceSpecification" \
  "reject" \
  "spec/object_namespace.cue"

run_case \
  "namespace-integrity-parent-not-directory-invalid" \
  "spec/namespace_integrity.cue" \
  "spec/testdata/namespace_integrity_parent_not_directory_invalid.json" \
  "namespace: #NamespaceSpecification" \
  "reject" \
  "spec/object_namespace.cue"

run_case \
  "namespace-integrity-name-empty-invalid" \
  "spec/namespace_integrity.cue" \
  "spec/testdata/namespace_integrity_name_empty_invalid.json" \
  "namespace: #NamespaceSpecification" \
  "reject" \
  "spec/object_namespace.cue"

run_case \
  "namespace-integrity-name-dot-invalid" \
  "spec/namespace_integrity.cue" \
  "spec/testdata/namespace_integrity_name_dot_invalid.json" \
  "namespace: #NamespaceSpecification" \
  "reject" \
  "spec/object_namespace.cue"

run_case \
  "namespace-integrity-name-dotdot-invalid" \
  "spec/namespace_integrity.cue" \
  "spec/testdata/namespace_integrity_name_dotdot_invalid.json" \
  "namespace: #NamespaceSpecification" \
  "reject" \
  "spec/object_namespace.cue"

run_case \
  "namespace-integrity-name-slash-invalid" \
  "spec/namespace_integrity.cue" \
  "spec/testdata/namespace_integrity_name_slash_invalid.json" \
  "namespace: #NamespaceSpecification" \
  "reject" \
  "spec/object_namespace.cue"

run_case \
  "namespace-integrity-name-nul-invalid" \
  "spec/namespace_integrity.cue" \
  "spec/testdata/namespace_integrity_name_nul_invalid.json" \
  "namespace: #NamespaceSpecification" \
  "reject" \
  "spec/object_namespace.cue"

run_case \
  "namespace-integrity-name-too-long-invalid" \
  "spec/namespace_integrity.cue" \
  "spec/testdata/namespace_integrity_name_too_long_invalid.json" \
  "namespace: #NamespaceSpecification" \
  "reject" \
  "spec/object_namespace.cue"

run_case \
  "namespace-integrity-name-multibyte-too-long-invalid" \
  "spec/namespace_integrity.cue" \
  "spec/testdata/namespace_integrity_name_multibyte_too_long_invalid.json" \
  "namespace: #NamespaceSpecification" \
  "reject" \
  "spec/object_namespace.cue"

run_case \
  "lifecycle-valid" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_valid.json" \
  $'snapshot: #LifecycleSnapshot\ntransition: #Transition' \
  "pass"

run_case \
  "lifecycle-invalid" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_invalid.json" \
  "rule: #AdmissionRule" \
  "reject"

run_case \
  "layout-new-placement-valid" \
  "spec/layout.cue" \
  "spec/testdata/layout_new_placement_valid.json" \
  "placement: #NewPlacementCandidate" \
  "pass"

run_case \
  "layout-recovered-valid" \
  "spec/layout.cue" \
  "spec/testdata/layout_recovered_valid.json" \
  "object: #RecoveredObjectLayout" \
  "pass"

run_case \
  "layout-small-mirror-valid" \
  "spec/layout.cue" \
  "spec/testdata/layout_small_mirror_valid.json" \
  "object: #RecoveredObjectLayout" \
  "pass"

run_case \
  "layout-stripe-mismatch-invalid" \
  "spec/layout.cue" \
  "spec/testdata/layout_stripe_mismatch_invalid.json" \
  "object: #RecoveredObjectLayout" \
  "reject"

run_case \
  "layout-header-mismatch-invalid" \
  "spec/layout.cue" \
  "spec/testdata/layout_header_mismatch_invalid.json" \
  "object: #RecoveredObjectLayout" \
  "reject"

run_case \
  "layout-chunk-size-mismatch-invalid" \
  "spec/layout.cue" \
  "spec/testdata/layout_chunk_size_mismatch_invalid.json" \
  "object: #RecoveredObjectLayout" \
  "reject"

run_case \
  "layout-size-mode-mismatch-invalid" \
  "spec/layout.cue" \
  "spec/testdata/layout_size_mode_mismatch_invalid.json" \
  "object: #RecoveredObjectLayout" \
  "reject"

run_case \
  "distribution-version-ownership-valid" \
  "spec/distribution.cue" \
  "spec/testdata/distribution_version_ownership_valid.json" \
  "ownership: #VersionOwnership" \
  "pass" \
  "spec/object_namespace.cue"

run_case \
  "distribution-version-ownership-invalid-object-id" \
  "spec/distribution.cue" \
  "spec/testdata/distribution_version_ownership_invalid_object_id.json" \
  "ownership: #VersionOwnership" \
  "reject" \
  "spec/object_namespace.cue"

run_case \
  "distribution-version-ownership-invalid-stripe-id" \
  "spec/distribution.cue" \
  "spec/testdata/distribution_version_ownership_invalid_stripe_id.json" \
  "ownership: #VersionOwnership" \
  "reject" \
  "spec/object_namespace.cue"

run_case \
  "distribution-version-ownership-invalid-version" \
  "spec/distribution.cue" \
  "spec/testdata/distribution_version_ownership_invalid_version.json" \
  "ownership: #VersionOwnership" \
  "reject" \
  "spec/object_namespace.cue"

run_case \
  "distribution-version-ownership-uint64-overflow-invalid" \
  "spec/distribution.cue" \
  "spec/testdata/distribution_version_ownership_uint64_overflow_invalid.json" \
  "ownership: #VersionOwnership" \
  "reject" \
  "spec/object_namespace.cue"

echo "CUE validation: $passed passed, $failed failed."
if [[ -n "${GITHUB_STEP_SUMMARY:-}" ]]; then
  {
    echo "## CUE validation"
    echo
    echo "- Passed: $passed"
    echo "- Failed: $failed"
  } >> "$GITHUB_STEP_SUMMARY"
fi

if (( failed > 0 )); then
  exit 1
fi