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
  shift 5
  local dependencies=("$@")
  local dependency_files=()
  local case_dir="$tmp_dir/$name"

  mkdir -p "$case_dir"
  cp "$repo_root/$schema" "$case_dir/schema.cue"
  local dependency_index=0
  for dependency in "${dependencies[@]}"; do
    local dependency_file="dependency-${dependency_index}.cue"
    cp "$repo_root/$dependency" "$case_dir/$dependency_file"
    dependency_files+=("$dependency_file")
    ((dependency_index += 1))
  done
  cp "$repo_root/$fixture" "$case_dir/input.json"
  printf 'package spec\n\n%s\n' "$harness" > "$case_dir/validation.cue"
  case "$harness" in
    "placement: #NewPlacementCandidate")
      cat >> "$case_dir/validation.cue" <<'CUE'
let c = placement.capacity
capacityFormula: c & {
	if c.mode == "Mirror" {
		stripe0DataCapacity: c.stripe0ChunkSize - c.headerSize
		regularStripeCapacity: c.chunkSize
	}
	if c.mode == "Stripe" {
		stripe0DataCapacity: c.stripe0ChunkSize*c.dataChunks - c.headerSize
		regularStripeCapacity: c.chunkSize*c.dataChunks
	}
	driveCount: c.dataChunks + c.parityChunks
	if c.stripeCount == 1 {
		minimumDataSize: 0
	}
	if c.stripeCount > 1 {
		minimumDataSize: c.stripe0DataCapacity + (c.stripeCount-2)*c.regularStripeCapacity
	}
	maximumDataSize: c.stripe0DataCapacity + (c.stripeCount-1)*c.regularStripeCapacity
}
CUE
      ;;
    "object: #RecoveredObjectLayout")
      cat >> "$case_dir/validation.cue" <<'CUE'
let c = object.capacity
capacityFormula: c & {
	if c.mode == "Mirror" {
		stripe0DataCapacity: c.stripe0ChunkSize - c.headerSize
		regularStripeCapacity: c.chunkSize
	}
	if c.mode == "Stripe" {
		stripe0DataCapacity: c.stripe0ChunkSize*c.dataChunks - c.headerSize
		regularStripeCapacity: c.chunkSize*c.dataChunks
	}
	driveCount: c.dataChunks + c.parityChunks
	if c.stripeCount == 1 {
		minimumDataSize: 0
	}
	if c.stripeCount > 1 {
		minimumDataSize: c.stripe0DataCapacity + (c.stripeCount-2)*c.regularStripeCapacity
	}
	maximumDataSize: c.stripe0DataCapacity + (c.stripeCount-1)*c.regularStripeCapacity
}
CUE
      ;;
  esac

  echo "::group::$name"
  if (cd "$case_dir" && "$cue_bin" vet -c schema.cue "${dependency_files[@]}" validation.cue input.json); then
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

admission_harness=$'rule: #AdmissionRule\ncheck: true & (rule.accepted == admissionMatrix[rule.phase][rule.operation])'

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
  $'snapshot: #LifecycleSnapshotIntegrity\ntransition: #Transition' \
  "pass"

run_case \
  "lifecycle-transition-failed-to-draining-valid" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_transition_failed_to_draining_valid.json" \
  "transition: #Transition" \
  "pass"

run_case \
  "lifecycle-transition-maintenance-to-initializing-valid" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_transition_maintenance_to_initializing_valid.json" \
  "transition: #Transition" \
  "pass"

run_case \
  "lifecycle-transition-initialization-recoverable-failure-valid" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_transition_initialization_recoverable_failure_valid.json" \
  "transition: #Transition" \
  "pass"

run_case \
  "lifecycle-transition-initialization-system-failure-valid" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_transition_initialization_system_failure_valid.json" \
  "transition: #Transition" \
  "pass"

run_case \
  "lifecycle-transition-maintenance-to-ready-invalid" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_transition_maintenance_to_ready_invalid.json" \
  "transition: #Transition" \
  "reject"

run_case \
  "lifecycle-transition-failed-to-maintenance-invalid" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_transition_failed_to_maintenance_invalid.json" \
  "transition: #Transition" \
  "reject"

run_case \
  "lifecycle-snapshot-initializing-invalid" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_snapshot_initializing_invalid.json" \
  "snapshot: #LifecycleSnapshotIntegrity" \
  "reject"

run_case \
  "lifecycle-snapshot-maintenance-invalid" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_snapshot_maintenance_invalid.json" \
  "snapshot: #LifecycleSnapshotIntegrity" \
  "reject"

run_case \
  "lifecycle-snapshot-exclusive-phase-invalid" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_snapshot_exclusive_phase_invalid.json" \
  "snapshot: #LifecycleSnapshotIntegrity" \
  "reject"

run_case \
  "lifecycle-admission-initializing-status-valid" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_admission_initializing_status_valid.json" \
  "$admission_harness" \
  "pass"

run_case \
  "lifecycle-admission-initializing-stop-valid" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_admission_initializing_stop_valid.json" \
  "$admission_harness" \
  "pass"

run_case \
  "lifecycle-admission-initializing-bookkeeping-invalid" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_admission_initializing_bookkeeping_invalid.json" \
  "$admission_harness" \
  "pass"

run_case \
  "lifecycle-admission-initializing-observation-invalid" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_admission_initializing_observation_invalid.json" \
  "$admission_harness" \
  "pass"

run_case \
  "lifecycle-admission-initializing-task-control-invalid" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_admission_initializing_task_control_invalid.json" \
  "$admission_harness" \
  "pass"

run_case \
  "lifecycle-admission-initializing-policy-mutation-invalid" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_admission_initializing_policy_mutation_invalid.json" \
  "$admission_harness" \
  "pass"

run_case \
  "lifecycle-admission-failed-observation-valid" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_admission_failed_observation_valid.json" \
  "$admission_harness" \
  "pass"

run_case \
  "lifecycle-admission-failed-bookkeeping-valid" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_admission_failed_bookkeeping_valid.json" \
  "$admission_harness" \
  "pass"

run_case \
  "lifecycle-admission-failed-audit-valid" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_admission_failed_audit_valid.json" \
  "$admission_harness" \
  "pass"

run_case \
  "lifecycle-admission-draining-audit-invalid" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_admission_draining_audit_invalid.json" \
  "$admission_harness" \
  "reject"

run_case \
  "lifecycle-admission-maintenance-reinitialize-valid" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_admission_maintenance_reinitialize_valid.json" \
  "$admission_harness" \
  "pass"

run_case \
  "lifecycle-admission-ready-reinitialize-invalid" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_admission_ready_reinitialize_invalid.json" \
  "$admission_harness" \
  "reject"

run_case \
  "lifecycle-admission-failed-cleanup-invalid" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_admission_failed_cleanup_invalid.json" \
  "$admission_harness" \
  "reject"

run_case \
  "lifecycle-admission-maintenance-cleanup-denied-valid" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_admission_maintenance_cleanup_denied_valid.json" \
  "$admission_harness" \
  "pass"

run_case \
  "lifecycle-admission-failed-policy-mutation-valid" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_admission_failed_policy_mutation_valid.json" \
  "$admission_harness" \
  "pass"

run_case \
  "lifecycle-admission-failed-task-control-valid" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_admission_failed_task_control_valid.json" \
  "$admission_harness" \
  "pass"

run_case \
  "lifecycle-admission-failed-maintenance-request-valid" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_admission_failed_maintenance_request_valid.json" \
  "$admission_harness" \
  "pass"

run_case \
  "lifecycle-operation-observation-valid" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_operation_observation_valid.json" \
  "definition: #OperationDefinition" \
  "pass"

run_case \
  "lifecycle-operation-recovery-valid" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_operation_recovery_valid.json" \
  "definition: #OperationDefinition" \
  "pass"

run_case \
  "lifecycle-operation-recovery-ready-invalid" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_operation_recovery_ready_invalid.json" \
  "definition: #OperationDefinition" \
  "reject"

run_case \
  "object-cache-sync-valid" \
  "spec/object_cache_resolution.cue" \
  "spec/testdata/object_cache_sync_valid.json" \
  "sync: #ObjectCacheSync" \
  "pass" \
  "spec/logical_object.cue" \
  "spec/distribution.cue" \
  "spec/physical_layout.cue" \
  "spec/object_namespace.cue" \
  "spec/write.cue" \
  "spec/layout.cue"

run_case \
  "object-cache-sync-dirty-stripes-not-synced-invalid" \
  "spec/object_cache_resolution.cue" \
  "spec/testdata/object_cache_sync_dirty_stripes_not_synced_invalid.json" \
  "sync: #ObjectCacheSync" \
  "reject" \
  "spec/logical_object.cue" \
  "spec/distribution.cue" \
  "spec/physical_layout.cue" \
  "spec/object_namespace.cue" \
  "spec/write.cue" \
  "spec/layout.cue"

run_case \
  "object-cache-sync-before-data-ready-invalid" \
  "spec/object_cache_resolution.cue" \
  "spec/testdata/object_cache_sync_before_data_ready_invalid.json" \
  "sync: #ObjectCacheSync" \
  "reject" \
  "spec/logical_object.cue" \
  "spec/distribution.cue" \
  "spec/physical_layout.cue" \
  "spec/object_namespace.cue" \
  "spec/write.cue" \
  "spec/layout.cue"

run_case \
  "object-cache-sync-data-unrecoverable-invalid" \
  "spec/object_cache_resolution.cue" \
  "spec/testdata/object_cache_sync_data_unrecoverable_invalid.json" \
  "sync: #ObjectCacheSync" \
  "reject" \
  "spec/logical_object.cue" \
  "spec/distribution.cue" \
  "spec/physical_layout.cue" \
  "spec/object_namespace.cue" \
  "spec/write.cue" \
  "spec/layout.cue"

run_case \
  "object-cache-sync-data-write-failed-invalid" \
  "spec/object_cache_resolution.cue" \
  "spec/testdata/object_cache_sync_data_write_failed_invalid.json" \
  "sync: #ObjectCacheSync" \
  "reject" \
  "spec/logical_object.cue" \
  "spec/distribution.cue" \
  "spec/physical_layout.cue" \
  "spec/object_namespace.cue" \
  "spec/write.cue" \
  "spec/layout.cue"

run_case \
  "object-cache-sync-duplicate-data-stripe-invalid" \
  "spec/object_cache_resolution.cue" \
  "spec/testdata/object_cache_sync_duplicate_data_stripe_invalid.json" \
  "sync: #ObjectCacheSync" \
  "reject" \
  "spec/logical_object.cue" \
  "spec/distribution.cue" \
  "spec/physical_layout.cue" \
  "spec/object_namespace.cue" \
  "spec/write.cue" \
  "spec/layout.cue"

run_case \
  "object-cache-sync-missing-dirty-stripe-invalid" \
  "spec/object_cache_resolution.cue" \
  "spec/testdata/object_cache_sync_missing_dirty_stripe_invalid.json" \
  "sync: #ObjectCacheSync" \
  "reject" \
  "spec/logical_object.cue" \
  "spec/distribution.cue" \
  "spec/physical_layout.cue" \
  "spec/object_namespace.cue" \
  "spec/write.cue" \
  "spec/layout.cue"

run_case \
  "object-cache-sync-uncached-data-invalid" \
  "spec/object_cache_resolution.cue" \
  "spec/testdata/object_cache_sync_uncached_data_invalid.json" \
  "sync: #ObjectCacheSync" \
  "reject" \
  "spec/logical_object.cue" \
  "spec/distribution.cue" \
  "spec/physical_layout.cue" \
  "spec/object_namespace.cue" \
  "spec/write.cue" \
  "spec/layout.cue"

run_case \
  "object-cache-sync-wrong-data-version-invalid" \
  "spec/object_cache_resolution.cue" \
  "spec/testdata/object_cache_sync_wrong_data_version_invalid.json" \
  "sync: #ObjectCacheSync" \
  "reject" \
  "spec/logical_object.cue" \
  "spec/distribution.cue" \
  "spec/physical_layout.cue" \
  "spec/object_namespace.cue" \
  "spec/write.cue" \
  "spec/layout.cue"

run_case \
  "object-cache-sync-wrong-stripe0-version-invalid" \
  "spec/object_cache_resolution.cue" \
  "spec/testdata/object_cache_sync_wrong_stripe0_version_invalid.json" \
  "sync: #ObjectCacheSync" \
  "reject" \
  "spec/logical_object.cue" \
  "spec/distribution.cue" \
  "spec/physical_layout.cue" \
  "spec/object_namespace.cue" \
  "spec/write.cue" \
  "spec/layout.cue"

run_case \
  "object-cache-sync-object-lock-released-invalid" \
  "spec/object_cache_resolution.cue" \
  "spec/testdata/object_cache_sync_object_lock_released_invalid.json" \
  "sync: #ObjectCacheSync" \
  "reject" \
  "spec/logical_object.cue" \
  "spec/distribution.cue" \
  "spec/physical_layout.cue" \
  "spec/object_namespace.cue" \
  "spec/write.cue" \
  "spec/layout.cue"

run_case \
  "object-cache-sync-stripe-cache-released-before-io-invalid" \
  "spec/object_cache_resolution.cue" \
  "spec/testdata/object_cache_sync_stripe_cache_released_before_io_invalid.json" \
  "sync: #ObjectCacheSync" \
  "reject" \
  "spec/logical_object.cue" \
  "spec/distribution.cue" \
  "spec/physical_layout.cue" \
  "spec/object_namespace.cue" \
  "spec/write.cue" \
  "spec/layout.cue"

run_case \
  "object-cache-sync-concurrent-write-during-commit-invalid" \
  "spec/object_cache_resolution.cue" \
  "spec/testdata/object_cache_sync_concurrent_write_during_commit_invalid.json" \
  "sync: #ObjectCacheSync" \
  "reject" \
  "spec/logical_object.cue" \
  "spec/distribution.cue" \
  "spec/physical_layout.cue" \
  "spec/object_namespace.cue" \
  "spec/write.cue" \
  "spec/layout.cue"

run_case \
  "lifecycle-operation-background-writeback-valid" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_operation_background_writeback_valid.json" \
  "definition: #OperationDefinition" \
  "pass"

run_case \
  "lifecycle-operation-background-cleanup-valid" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_operation_background_cleanup_valid.json" \
  "definition: #OperationDefinition" \
  "pass"

run_case \
  "lifecycle-operation-background-response-invalid" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_operation_background_response_invalid.json" \
  "definition: #OperationDefinition" \
  "reject"

run_case \
  "lifecycle-invalid" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_invalid.json" \
  "$admission_harness" \
  "reject"

run_case \
  "layout-new-placement-valid" \
  "spec/layout.cue" \
  "spec/testdata/layout_new_placement_valid.json" \
  "placement: #NewPlacementCandidate" \
  "pass" \
  "spec/physical_layout.cue"

run_case \
  "layout-new-placement-minimum-mirror-valid" \
  "spec/layout.cue" \
  "spec/testdata/layout_new_placement_minimum_mirror_valid.json" \
  "placement: #NewPlacementCandidate" \
  "pass" \
  "spec/physical_layout.cue"

run_case \
  "layout-new-placement-custom-block-valid" \
  "spec/layout.cue" \
  "spec/testdata/layout_new_placement_custom_block_valid.json" \
  "placement: #NewPlacementCandidate" \
  "pass" \
  "spec/physical_layout.cue"

run_case \
  "layout-new-placement-variable-chunk-valid" \
  "spec/layout.cue" \
  "spec/testdata/layout_new_placement_variable_chunk_valid.json" \
  "placement: #NewPlacementCandidate" \
  "pass" \
  "spec/physical_layout.cue"

run_case \
  "layout-new-placement-multiple-stripes-nonmax-invalid" \
  "spec/layout.cue" \
  "spec/testdata/layout_new_placement_multiple_stripes_nonmax_invalid.json" \
  "placement: #NewPlacementCandidate" \
  "reject" \
  "spec/physical_layout.cue"

run_case \
  "layout-new-placement-stripe0-chunk-size-mismatch-invalid" \
  "spec/layout.cue" \
  "spec/testdata/layout_new_placement_stripe0_chunk_size_mismatch_invalid.json" \
  "placement: #NewPlacementCandidate" \
  "reject" \
  "spec/physical_layout.cue"

run_case \
  "layout-new-placement-stripe0-unaligned-invalid" \
  "spec/layout.cue" \
  "spec/testdata/layout_new_placement_stripe0_unaligned_invalid.json" \
  "placement: #NewPlacementCandidate" \
  "reject" \
  "spec/physical_layout.cue"

run_case \
  "layout-new-placement-unaligned-chunk-invalid" \
  "spec/layout.cue" \
  "spec/testdata/layout_new_placement_unaligned_chunk_invalid.json" \
  "placement: #NewPlacementCandidate" \
  "reject" \
  "spec/physical_layout.cue"

run_case \
  "layout-new-placement-trailing-empty-stripe-invalid" \
  "spec/layout.cue" \
  "spec/testdata/layout_new_placement_trailing_empty_stripe_invalid.json" \
  "placement: #NewPlacementCandidate" \
  "reject" \
  "spec/physical_layout.cue"

run_case \
  "layout-new-placement-drive-count-invalid" \
  "spec/layout.cue" \
  "spec/testdata/layout_new_placement_drive_count_invalid.json" \
  "placement: #NewPlacementCandidate" \
  "reject" \
  "spec/physical_layout.cue"

run_case \
  "layout-new-placement-capacity-invalid" \
  "spec/layout.cue" \
  "spec/testdata/layout_new_placement_capacity_invalid.json" \
  "placement: #NewPlacementCandidate" \
  "reject" \
  "spec/physical_layout.cue"

run_case \
  "placement-reservation-admission-valid" \
  "spec/placement.cue" \
  "spec/testdata/placement_reservation_admission_valid.json" \
  "reservation: #PlacementReservationAdmission" \
  "pass" \
  "spec/drive_state.cue" \
  "spec/layout.cue" \
  "spec/physical_layout.cue"

run_case \
  "placement-reservation-rejection-atomic-valid" \
  "spec/placement.cue" \
  "spec/testdata/placement_reservation_rejection_atomic_valid.json" \
  "reservation: #PlacementReservationAdmission" \
  "pass" \
  "spec/drive_state.cue" \
  "spec/layout.cue" \
  "spec/physical_layout.cue"

run_case \
  "placement-reservation-partial-admission-invalid" \
  "spec/placement.cue" \
  "spec/testdata/placement_reservation_partial_admission_invalid.json" \
  "reservation: #PlacementReservationAdmission" \
  "reject" \
  "spec/drive_state.cue" \
  "spec/layout.cue" \
  "spec/physical_layout.cue"

run_case \
  "placement-reservation-duplicate-id-invalid" \
  "spec/placement.cue" \
  "spec/testdata/placement_reservation_duplicate_id_invalid.json" \
  "reservation: #PlacementReservationAdmission" \
  "reject" \
  "spec/drive_state.cue" \
  "spec/layout.cue" \
  "spec/physical_layout.cue"

run_case \
  "placement-aborted-partial-write-capacity-accounted-valid" \
  "spec/placement.cue" \
  "spec/testdata/placement_aborted_partial_write_capacity_accounted_valid.json" \
  "plan: #VersionPlacementPlan" \
  "pass" \
  "spec/drive_state.cue" \
  "spec/layout.cue" \
  "spec/physical_layout.cue"

run_case \
  "placement-committed-write-reservation-released-valid" \
  "spec/placement.cue" \
  "spec/testdata/placement_committed_write_reservation_released_valid.json" \
  "plan: #VersionPlacementPlan" \
  "pass" \
  "spec/drive_state.cue" \
  "spec/layout.cue" \
  "spec/physical_layout.cue"

run_case \
  "placement-committed-write-reservation-retained-invalid" \
  "spec/placement.cue" \
  "spec/testdata/placement_committed_write_reservation_retained_invalid.json" \
  "plan: #VersionPlacementPlan" \
  "reject" \
  "spec/drive_state.cue" \
  "spec/layout.cue" \
  "spec/physical_layout.cue"

run_case \
  "placement-physical-chunk-reservation-size-short-mirror-valid" \
  "spec/placement.cue" \
  "spec/testdata/placement_physical_chunk_reservation_size_short_mirror_valid.json" \
  "physicalChunk: #PhysicalChunkReservationSize" \
  "pass" \
  "spec/drive_state.cue" \
  "spec/layout.cue" \
  "spec/physical_layout.cue"

run_case \
  "placement-physical-chunk-reservation-size-underreserved-invalid" \
  "spec/placement.cue" \
  "spec/testdata/placement_physical_chunk_reservation_size_underreserved_invalid.json" \
  "physicalChunk: #PhysicalChunkReservationSize" \
  "reject" \
  "spec/drive_state.cue" \
  "spec/layout.cue" \
  "spec/physical_layout.cue"

run_case \
  "placement-physical-file-release-valid" \
  "spec/placement.cue" \
  "spec/testdata/placement_physical_file_release_valid.json" \
  "release: #PhysicalFileReservationRelease" \
  "pass" \
  "spec/drive_state.cue" \
  "spec/layout.cue" \
  "spec/physical_layout.cue"

run_case \
  "placement-physical-file-release-other-entry-invalid" \
  "spec/placement.cue" \
  "spec/testdata/placement_physical_file_release_other_entry_invalid.json" \
  "release: #PhysicalFileReservationRelease" \
  "reject" \
  "spec/drive_state.cue" \
  "spec/layout.cue" \
  "spec/physical_layout.cue"

run_case \
  "placement-reservation-unavailable-io-invalid" \
  "spec/placement.cue" \
  "spec/testdata/placement_reservation_unavailable_drive_invalid.json" \
  "reservation: #PlacementReservationAdmission" \
  "reject" \
  "spec/drive_state.cue" \
  "spec/layout.cue" \
  "spec/physical_layout.cue"

run_case \
  "layout-flexraid-format-constants-valid" \
  "spec/layout.cue" \
  "spec/testdata/layout_flexraid_format_constants_valid.json" \
  "constants: #FlexRAIDFormatConstants" \
  "pass" \
  "spec/physical_layout.cue"

run_case \
  "placement-geometry-mirror-boundary-valid" \
  "spec/layout.cue" \
  "spec/testdata/placement_geometry_mirror_boundary_valid.json" \
  "geometry: #PlacementGeometrySelection" \
  "pass" \
  "spec/physical_layout.cue"

run_case \
  "placement-geometry-parity-boundary-valid" \
  "spec/layout.cue" \
  "spec/testdata/placement_geometry_parity_boundary_valid.json" \
  "geometry: #PlacementGeometrySelection" \
  "pass" \
  "spec/physical_layout.cue"

run_case \
  "placement-geometry-stripe0-capacity-valid" \
  "spec/layout.cue" \
  "spec/testdata/placement_geometry_stripe0_capacity_valid.json" \
  "geometry: #PlacementGeometrySelection" \
  "pass" \
  "spec/physical_layout.cue"

run_case \
  "placement-geometry-variable-first-stripe-valid" \
  "spec/layout.cue" \
  "spec/testdata/placement_geometry_variable_first_stripe_valid.json" \
  "geometry: #PlacementGeometrySelection" \
  "pass" \
  "spec/physical_layout.cue"

run_case \
  "placement-geometry-max-first-stripe-valid" \
  "spec/layout.cue" \
  "spec/testdata/placement_geometry_max_first_stripe_valid.json" \
  "geometry: #PlacementGeometrySelection" \
  "pass" \
  "spec/physical_layout.cue"

run_case \
  "placement-geometry-additional-stripe-valid" \
  "spec/layout.cue" \
  "spec/testdata/placement_geometry_additional_stripe_valid.json" \
  "geometry: #PlacementGeometrySelection" \
  "pass" \
  "spec/physical_layout.cue"

run_case \
  "placement-geometry-intermediate-n-valid" \
  "spec/layout.cue" \
  "spec/testdata/placement_geometry_intermediate_n_valid.json" \
  "geometry: #PlacementGeometrySelection" \
  "pass" \
  "spec/physical_layout.cue"

run_case \
  "placement-geometry-custom-values-valid" \
  "spec/layout.cue" \
  "spec/testdata/placement_geometry_custom_values_valid.json" \
  "geometry: #PlacementGeometrySelection" \
  "pass" \
  "spec/physical_layout.cue"

run_case \
  "placement-geometry-nonminimal-n-invalid" \
  "spec/layout.cue" \
  "spec/testdata/placement_geometry_nonminimal_n_invalid.json" \
  "geometry: #PlacementGeometrySelection" \
  "reject" \
  "spec/physical_layout.cue"

run_case \
  "placement-geometry-wrong-stripe-count-invalid" \
  "spec/layout.cue" \
  "spec/testdata/placement_geometry_wrong_stripe_count_invalid.json" \
  "geometry: #PlacementGeometrySelection" \
  "reject" \
  "spec/physical_layout.cue"

run_case \
  "layout-recovered-variable-first-data-stripe-valid" \
  "spec/layout.cue" \
  "spec/testdata/layout_recovered_variable_first_data_stripe_valid.json" \
  "object: #RecoveredObjectLayout" \
  "pass" \
  "spec/physical_layout.cue"

run_case \
  "layout-recovered-multiple-stripes-nonmax-invalid" \
  "spec/layout.cue" \
  "spec/testdata/layout_recovered_multiple_stripes_nonmax_invalid.json" \
  "object: #RecoveredObjectLayout" \
  "reject" \
  "spec/physical_layout.cue"

run_case \
  "layout-recovered-second-data-stripe-nonmax-invalid" \
  "spec/layout.cue" \
  "spec/testdata/layout_recovered_second_data_stripe_nonmax_invalid.json" \
  "object: #RecoveredObjectLayout" \
  "reject" \
  "spec/physical_layout.cue"

run_case \
  "layout-recovered-valid" \
  "spec/layout.cue" \
  "spec/testdata/layout_recovered_valid.json" \
  "object: #RecoveredObjectLayout" \
  "pass" \
  "spec/physical_layout.cue"

run_case \
  "layout-small-mirror-valid" \
  "spec/layout.cue" \
  "spec/testdata/layout_small_mirror_valid.json" \
  "object: #RecoveredObjectLayout" \
  "pass" \
  "spec/physical_layout.cue"

run_case \
  "layout-stripe0-chunk-size-mismatch-invalid" \
  "spec/layout.cue" \
  "spec/testdata/layout_stripe0_chunk_size_mismatch_invalid.json" \
  "object: #RecoveredObjectLayout" \
  "reject" \
  "spec/physical_layout.cue"

run_case \
  "layout-stripe-id-gap-invalid" \
  "spec/layout.cue" \
  "spec/testdata/layout_stripe_id_gap_invalid.json" \
  "object: #RecoveredObjectLayout" \
  "reject" \
  "spec/physical_layout.cue"

run_case \
  "layout-stripe-count-mismatch-invalid" \
  "spec/layout.cue" \
  "spec/testdata/layout_stripe_count_mismatch_invalid.json" \
  "object: #RecoveredObjectLayout" \
  "reject" \
  "spec/physical_layout.cue"

run_case \
  "layout-stripe-mismatch-invalid" \
  "spec/layout.cue" \
  "spec/testdata/layout_stripe_mismatch_invalid.json" \
  "object: #RecoveredObjectLayout" \
  "reject" \
  "spec/physical_layout.cue"

run_case \
  "layout-header-mismatch-invalid" \
  "spec/layout.cue" \
  "spec/testdata/layout_header_mismatch_invalid.json" \
  "object: #RecoveredObjectLayout" \
  "reject" \
  "spec/physical_layout.cue"

run_case \
  "layout-chunk-size-mismatch-invalid" \
  "spec/layout.cue" \
  "spec/testdata/layout_chunk_size_mismatch_invalid.json" \
  "object: #RecoveredObjectLayout" \
  "reject" \
  "spec/physical_layout.cue"

run_case \
  "layout-data-size-below-capacity-range-invalid" \
  "spec/layout.cue" \
  "spec/testdata/layout_data_size_below_capacity_range_invalid.json" \
  "object: #RecoveredObjectLayout" \
  "reject" \
  "spec/physical_layout.cue"

run_case \
  "placement-object-plan-variable-first-stripe-valid" \
  "spec/placement.cue" \
  "spec/testdata/placement_object_plan_variable_first_stripe_valid.json" \
  "plan: #ObjectPlacementPlan" \
  "pass" \
  "spec/layout.cue" \
  "spec/physical_layout.cue" \
  "spec/drive_state.cue"

run_case \
  "placement-object-plan-first-stripe-nonmax-invalid" \
  "spec/placement.cue" \
  "spec/testdata/placement_object_plan_first_stripe_nonmax_invalid.json" \
  "plan: #ObjectPlacementPlan" \
  "reject" \
  "spec/layout.cue" \
  "spec/physical_layout.cue" \
  "spec/drive_state.cue"

run_case \
  "placement-object-plan-second-data-stripe-nonmax-invalid" \
  "spec/placement.cue" \
  "spec/testdata/placement_object_plan_second_data_stripe_nonmax_invalid.json" \
  "plan: #ObjectPlacementPlan" \
  "reject" \
  "spec/layout.cue" \
  "spec/physical_layout.cue" \
  "spec/drive_state.cue"

run_case \
  "distribution-version-ownership-valid" \
  "spec/distribution.cue" \
  "spec/testdata/distribution_version_ownership_valid.json" \
  "ownership: #VersionOwnership" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue"

run_case \
  "distribution-version-ownership-invalid-object-id" \
  "spec/distribution.cue" \
  "spec/testdata/distribution_version_ownership_invalid_object_id.json" \
  "ownership: #VersionOwnership" \
  "reject" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue"

run_case \
  "distribution-version-ownership-invalid-stripe-id" \
  "spec/distribution.cue" \
  "spec/testdata/distribution_version_ownership_invalid_stripe_id.json" \
  "ownership: #VersionOwnership" \
  "reject" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue"

run_case \
  "distribution-version-ownership-invalid-version" \
  "spec/distribution.cue" \
  "spec/testdata/distribution_version_ownership_invalid_version.json" \
  "ownership: #VersionOwnership" \
  "reject" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue"

run_case \
  "distribution-version-ownership-uint64-overflow-invalid" \
  "spec/distribution.cue" \
  "spec/testdata/distribution_version_ownership_uint64_overflow_invalid.json" \
  "ownership: #VersionOwnership" \
  "reject" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue"

run_case \
  "distribution-stripe-structure-valid" \
  "spec/distribution.cue" \
  "spec/testdata/distribution_stripe_structure_valid.json" \
  "stripe: #StripeDataStructure" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue"

run_case \
  "distribution-stripe-structure-invalid" \
  "spec/distribution.cue" \
  "spec/testdata/distribution_stripe_structure_invalid.json" \
  "stripe: #StripeDataStructure" \
  "reject" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue"

run_case \
  "distribution-stripe-structure-uint64-overflow-invalid" \
  "spec/distribution.cue" \
  "spec/testdata/distribution_stripe_structure_uint64_overflow_invalid.json" \
  "stripe: #StripeDataStructure" \
  "reject" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue"

run_case \
  "distribution-chunk-structure-valid" \
  "spec/distribution.cue" \
  "spec/testdata/distribution_chunk_structure_valid.json" \
  "chunk: #ChunkStructure" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue"

run_case \
  "distribution-chunk-structure-invalid" \
  "spec/distribution.cue" \
  "spec/testdata/distribution_chunk_structure_invalid.json" \
  "chunk: #ChunkStructure" \
  "reject" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue"

run_case \
  "distribution-physical-chunk-file-raw-payload-valid" \
  "spec/physical_chunk.cue" \
  "spec/testdata/distribution_physical_chunk_file_raw_payload_valid.json" \
  "chunkFile: #PhysicalChunkFile" \
  "pass"

run_case \
  "distribution-physical-chunk-file-prefix-invalid" \
  "spec/physical_chunk.cue" \
  "spec/testdata/distribution_physical_chunk_file_prefix_invalid.json" \
  "chunkFile: #PhysicalChunkFile" \
  "reject"

run_case \
  "physical-layout-mirror-drive-count-invalid" \
  "spec/physical_layout.cue" \
  "spec/testdata/physical_layout_mirror_drive_count_invalid.json" \
  "layout: #PhysicalLayout" \
  "reject"

run_case \
  "physical-layout-parity-drive-count-minimum-valid" \
  "spec/physical_layout.cue" \
  "spec/testdata/physical_layout_parity_drive_count_minimum_valid.json" \
  "layout: #PhysicalLayout" \
  "pass"

run_case \
  "physical-layout-parity-drive-count-invalid" \
  "spec/physical_layout.cue" \
  "spec/testdata/physical_layout_parity_drive_count_invalid.json" \
  "layout: #PhysicalLayout" \
  "reject"

run_case \
  "distribution-version-validity-valid" \
  "spec/distribution.cue" \
  "spec/testdata/distribution_version_validity_valid.json" \
  "validity: #VersionValidity" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue"

run_case \
  "distribution-version-validity-invalid" \
  "spec/distribution.cue" \
  "spec/testdata/distribution_version_validity_invalid.json" \
  "validity: #VersionValidity" \
  "reject" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue"

run_case \
  "distribution-version-validity-empty-invalid" \
  "spec/distribution.cue" \
  "spec/testdata/distribution_version_validity_empty_invalid.json" \
  "validity: #VersionValidity" \
  "reject" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue"

run_case \
  "distribution-version-validity-mirror-payload-mismatch-invalid" \
  "spec/distribution.cue" \
  "spec/testdata/distribution_version_validity_mirror_payload_mismatch_invalid.json" \
  "validity: #VersionValidity" \
  "reject" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue"

run_case \
  "distribution-version-validity-data-index-out-of-range-invalid" \
  "spec/distribution.cue" \
  "spec/testdata/distribution_version_validity_data_index_out_of_range_invalid.json" \
  "validity: #VersionValidity" \
  "reject" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue"

run_case \
  "distribution-version-validity-parity-index-invalid" \
  "spec/distribution.cue" \
  "spec/testdata/distribution_version_validity_parity_index_invalid.json" \
  "validity: #VersionValidity" \
  "reject" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue"

run_case \
  "distribution-version-validity-mirror-index-out-of-range-invalid" \
  "spec/distribution.cue" \
  "spec/testdata/distribution_version_validity_mirror_index_out_of_range_invalid.json" \
  "validity: #VersionValidity" \
  "reject" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue"

run_case \
  "distribution-version-data-match-reordered-valid" \
  "spec/distribution.cue" \
  "spec/testdata/distribution_version_data_match_reordered_valid.json" \
  "match: #VersionDataMatch" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue"

run_case \
  "lifecycle-scheduler-contract" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_scheduler_contract_valid.json" \
  "contract: #ExecutionSchedulerContract" \
  "pass"

run_case \
  "lifecycle-scheduler-idle-background" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_scheduler_idle_background_valid.json" \
  "admission: #ExecutionAdmission" \
  "pass"

run_case \
  "lifecycle-scheduler-foreground-active-claims-background-start" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_scheduler_foreground_active_claims_background_start_invalid.json" \
  "admission: #ExecutionAdmission" \
  "reject"

run_case \
  "lifecycle-scheduler-foreground-active-blocks-background" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_scheduler_foreground_active_blocks_background_valid.json" \
  "admission: #ExecutionAdmission" \
  "pass"

run_case \
  "lifecycle-scheduler-foreground-waiting-blocks-background" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_scheduler_foreground_waiting_blocks_background_valid.json" \
  "admission: #ExecutionAdmission" \
  "pass"

run_case \
  "lifecycle-scheduler-background-unit-allows-foreground" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_scheduler_background_unit_allows_foreground_valid.json" \
  "admission: #ExecutionAdmission" \
  "pass"

run_case \
  "lifecycle-scheduler-background-yields-to-foreground" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_scheduler_background_yields_to_foreground_valid.json" \
  "admission: #ExecutionAdmission" \
  "pass"

run_case \
  "lifecycle-scheduler-exclusive-closes-foreground" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_scheduler_exclusive_closes_foreground_valid.json" \
  "admission: #ExecutionAdmission" \
  "pass"

run_case \
  "lifecycle-scheduler-bookkeeping-during-exclusive" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_scheduler_bookkeeping_during_exclusive_valid.json" \
  "admission: #ExecutionAdmission" \
  "pass"

run_case \
  "lifecycle-scheduler-exclusive-closes-background" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_scheduler_exclusive_closes_background_valid.json" \
  "admission: #ExecutionAdmission" \
  "pass"

run_case \
  "lifecycle-scheduler-exclusive-active-blocks-foreground" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_scheduler_exclusive_active_blocks_foreground_valid.json" \
  "admission: #ExecutionAdmission" \
  "pass"

run_case \
  "lifecycle-scheduler-exclusive-active-blocks-background" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_scheduler_exclusive_active_blocks_background_valid.json" \
  "admission: #ExecutionAdmission" \
  "pass"

run_case \
  "lifecycle-scheduler-exclusive-waits-for-background" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_scheduler_exclusive_waits_background_valid.json" \
  "exclusive: #ExclusiveAdmission" \
  "pass"

run_case \
  "lifecycle-scheduler-exclusive-starts-after-drain" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_scheduler_exclusive_starts_after_drain_valid.json" \
  "exclusive: #ExclusiveAdmission" \
  "pass"

run_case \
  "lifecycle-scheduler-exclusive-waits-for-background-queues" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_scheduler_exclusive_waits_background_queues_invalid.json" \
  "exclusive: #ExclusiveAdmission" \
  "reject"

run_case \
  "lifecycle-scheduler-background-drains-existing-queue" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_scheduler_background_drain_existing_queue_valid.json" \
  "admission: #ExecutionAdmission" \
  "pass"

run_case \
  "lifecycle-scheduler-exclusive-active-overlap" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_scheduler_exclusive_active_overlap_invalid.json" \
  "exclusive: #ExclusiveAdmission" \
  "reject"

run_case \
  "lifecycle-scheduler-exclusive-queue-open-admission" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_scheduler_exclusive_queue_open_admission_invalid.json" \
  "exclusive: #ExclusiveAdmission" \
  "reject"

run_case \
  "lifecycle-scheduler-multiple-foreground-blocks-background" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_scheduler_multiple_foreground_blocks_background_valid.json" \
  "admission: #ExecutionAdmission" \
  "pass"

run_case \
  "lifecycle-scheduler-multiple-foreground-waiters-block-background" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_scheduler_multiple_foreground_waiters_blocks_background_valid.json" \
  "admission: #ExecutionAdmission" \
  "pass"

run_case \
  "lifecycle-scheduler-exclusive-waits-for-foreground" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_scheduler_exclusive_waits_foreground_valid.json" \
  "exclusive: #ExclusiveAdmission" \
  "pass"

run_case \
  "lifecycle-scheduler-multiple-background-units-invalid" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_scheduler_background_units_multiple_invalid.json" \
  "admission: #ExecutionAdmission" \
  "reject"

run_case \
  "lifecycle-scheduler-bookkeeping-waits-for-exclusive-boundary" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_scheduler_bookkeeping_waits_for_exclusive_boundary_valid.json" \
  "admission: #ExecutionAdmission" \
  "pass"

run_case \
  "lifecycle-scheduler-stop-closes-background" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_scheduler_stop_closes_background_valid.json" \
  "admission: #ExecutionAdmission" \
  "pass"

run_case \
  "lifecycle-scheduler-stop-waits-for-background" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_scheduler_stop_waits_background_valid.json" \
  "exclusive: #ExclusiveAdmission" \
  "pass"

run_case \
  "lifecycle-scheduler-stop-starts-after-drain" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_scheduler_stop_starts_after_drain_valid.json" \
  "exclusive: #ExclusiveAdmission" \
  "pass"

run_case \
  "lifecycle-scheduler-exclusive-active-foreground-overlap" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_scheduler_exclusive_active_foreground_overlap_invalid.json" \
  "exclusive: #ExclusiveAdmission" \
  "reject"

run_case \
  "distribution-version-data-match-reordered-valid" \
  "spec/distribution.cue" \
  "spec/testdata/distribution_version_data_match_reordered_valid.json" \
  "match: #VersionDataMatch" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue"

run_case \
  "writeback-queue-duplicates-valid" \
  "spec/writeback.cue" \
  "spec/testdata/writeback_queue_duplicates_valid.json" \
  "state: #BackgroundWritebackQueue" \
  "pass" \
  "spec/object_namespace.cue"

run_case \
  "writeback-dequeue-dirty-valid" \
  "spec/writeback.cue" \
  "spec/testdata/writeback_dequeue_dirty_valid.json" \
  "state: #BackgroundWritebackDequeue" \
  "pass" \
  "spec/object_namespace.cue"

run_case \
  "writeback-dequeue-clean-noop-valid" \
  "spec/writeback.cue" \
  "spec/testdata/writeback_dequeue_clean_noop_valid.json" \
  "state: #BackgroundWritebackDequeue" \
  "pass" \
  "spec/object_namespace.cue"

run_case \
  "writeback-dequeue-non-fifo-invalid" \
  "spec/writeback.cue" \
  "spec/testdata/writeback_dequeue_non_fifo_invalid.json" \
  "state: #BackgroundWritebackDequeue" \
  "reject" \
  "spec/object_namespace.cue"

run_case \
  "writeback-fsync-ignores-queue-valid" \
  "spec/writeback.cue" \
  "spec/testdata/writeback_fsync_ignores_queue_valid.json" \
  "state: #BackgroundWritebackFsync" \
  "pass" \
  "spec/object_namespace.cue"

run_case \
  "writeback-fsync-clean-valid" \
  "spec/writeback.cue" \
  "spec/testdata/writeback_fsync_clean_valid.json" \
  "state: #BackgroundWritebackFsync" \
  "pass" \
  "spec/object_namespace.cue"

run_case \
  "writeback-failure-preserves-dirty-valid" \
  "spec/writeback.cue" \
  "spec/testdata/writeback_failure_preserves_dirty_valid.json" \
  "state: #BackgroundWritebackFailure" \
  "pass" \
  "spec/object_namespace.cue"

run_case \
  "writeback-coalescing-deferred-valid" \
  "spec/writeback.cue" \
  "spec/testdata/writeback_coalescing_deferred_valid.json" \
  "writeback: #BackgroundWritebackCoalescingDeferred" \
  "pass" \
  "spec/object_namespace.cue"

run_case \
  "writeback-coalescing-deferred-invalid" \
  "spec/writeback.cue" \
  "spec/testdata/writeback_coalescing_deferred_invalid.json" \
  "writeback: #BackgroundWritebackCoalescingDeferred" \
  "reject" \
  "spec/object_namespace.cue"

run_case \
  "writeback-coalescing-eligible-valid" \
  "spec/writeback.cue" \
  "spec/testdata/writeback_coalescing_eligible_valid.json" \
  "writeback: #BackgroundWritebackCoalescingEligible" \
  "pass" \
  "spec/object_namespace.cue"

run_case \
  "writeback-commit-success-valid" \
  "spec/writeback.cue" \
  "spec/testdata/writeback_commit_success_valid.json" \
  "state: #BackgroundWritebackCommit" \
  "pass" \
  "spec/object_namespace.cue"

run_case \
  "writeback-stripe0-not-last-invalid" \
  "spec/writeback.cue" \
  "spec/testdata/writeback_stripe0_not_last_invalid.json" \
  "state: #BackgroundWritebackCommit" \
  "reject" \
  "spec/object_namespace.cue"

run_case \
  "writeback-independent-workers-valid" \
  "spec/writeback.cue" \
  "spec/testdata/writeback_independent_workers_valid.json" \
  "state: #BackgroundWorkIndependence" \
  "pass" \
  "spec/object_namespace.cue"

run_case \
  "background-arbitration-writeback-first-valid" \
  "spec/writeback.cue" \
  "spec/testdata/background_arbitration_writeback_first_valid.json" \
  "state: #BackgroundWorkArbitration" \
  "pass" \
  "spec/object_namespace.cue"

run_case \
  "background-arbitration-cleanup-when-no-writeback-valid" \
  "spec/writeback.cue" \
  "spec/testdata/background_arbitration_cleanup_when_no_writeback_valid.json" \
  "state: #BackgroundWorkArbitration" \
  "pass" \
  "spec/object_namespace.cue"

run_case \
  "background-arbitration-none-valid" \
  "spec/writeback.cue" \
  "spec/testdata/background_arbitration_none_valid.json" \
  "state: #BackgroundWorkArbitration" \
  "pass" \
  "spec/object_namespace.cue"

run_case \
  "background-worker-failure-defers-retry-valid" \
  "spec/writeback.cue" \
  "spec/testdata/background_worker_failure_defers_retry_valid.json" \
  "state: #BackgroundWorkerFailure" \
  "pass" \
  "spec/object_namespace.cue"

run_case \
  "background-worker-failure-retries-when-alone-valid" \
  "spec/writeback.cue" \
  "spec/testdata/background_worker_failure_retries_when_alone_valid.json" \
  "state: #BackgroundWorkerFailure" \
  "pass" \
  "spec/object_namespace.cue"

run_case \
  "background-worker-failure-retries-immediately-invalid" \
  "spec/writeback.cue" \
  "spec/testdata/background_worker_failure_retries_immediately_invalid.json" \
  "state: #BackgroundWorkerFailure" \
  "reject" \
  "spec/object_namespace.cue"

run_case \
  "lifecycle-scheduler-accepted-foreground-after-closure" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_scheduler_accepted_foreground_after_closure_valid.json" \
  "admission: #ExecutionAdmission" \
  "pass"

run_case \
  "lifecycle-scheduler-failed-rejects-accepted-foreground" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_scheduler_failed_rejects_accepted_foreground_valid.json" \
  "admission: #ExecutionAdmission" \
  "pass"

run_case \
  "operation-flow-read-cache-hit-valid" \
  "spec/operation_flows.cue" \
  "spec/testdata/operation_flow_read_cache_hit_valid.json" \
  $'trace: #OperationFlowTrace\ncheck: true & (trace.operation == "Read" && trace.fuseCallback == "Read" && trace.managementAPI == "Read" && trace.orchestrationAPI == "Read" && trace.syncMode == "None" && trace.distributionReadStripeCalls == trace.cacheMissCount && trace.ioReadCalls >= trace.cacheMissCount && (trace.cacheMissCount > 0 || trace.ioReadCalls == 0) && trace.distributionWriteStripeSetCalls == 0 && trace.ioWriteCalls == 0 && trace.persistedDirtyStripeIDs == [] && !trace.dirtyAfter && !trace.commitSucceeded && !trace.watermarkAdvanced)' \
  "pass"
run_case \
  "operation-flow-read-cache-hit-distribution-read-invalid" \
  "spec/operation_flows.cue" \
  "spec/testdata/operation_flow_read_cache_hit_distribution_read_invalid.json" \
  $'trace: #OperationFlowTrace\ncheck: true & (trace.operation == "Read" && trace.cacheMissCount == 0 && trace.distributionReadStripeCalls == trace.cacheMissCount && (trace.cacheMissCount > 0 || trace.ioReadCalls == 0))' \
  "reject"
run_case \
  "operation-flow-write-buffered-valid" \
  "spec/operation_flows.cue" \
  "spec/testdata/operation_flow_write_buffered_valid.json" \
  $'trace: #OperationFlowTrace\ncheck: true & (trace.operation == "Write" && trace.fuseCallback == "Write" && trace.managementAPI == "Write" && trace.orchestrationAPI == "Write" && trace.syncMode == "None" && trace.distributionReadStripeCalls == trace.cacheMissCount && (!trace.fullOverwrite || trace.cacheMissCount == 0) && trace.distributionWriteStripeSetCalls == 0 && trace.ioWriteCalls == 0 && trace.ioWriteSyncCalls == 0 && trace.dirtyStripeCount > 0 && trace.dirtyAfter && !trace.commitSucceeded && !trace.watermarkAdvanced)' \
  "pass"
run_case \
  "operation-flow-write-buffered-commits-invalid" \
  "spec/operation_flows.cue" \
  "spec/testdata/operation_flow_write_buffered_commits_invalid.json" \
  $'trace: #OperationFlowTrace\ncheck: true & (trace.operation == "Write" && trace.fuseCallback == "Write" && trace.managementAPI == "Write" && trace.orchestrationAPI == "Write" && trace.syncMode == "None" && trace.distributionWriteStripeSetCalls == 0 && trace.ioWriteCalls == 0 && trace.dirtyAfter && !trace.watermarkAdvanced)' \
  "reject"
run_case \
  "operation-flow-write-sync-valid" \
  "spec/operation_flows.cue" \
  "spec/testdata/operation_flow_write_sync_valid.json" \
  $'trace: #OperationFlowTrace\ncheck: true & (trace.operation == "Write" && trace.fuseCallback == "Write" && trace.managementAPI == "Write" && trace.orchestrationAPI == "Write" && (trace.syncMode == "Full" || trace.syncMode == "Data") && trace.distributionWriteStripeSetCalls == 1 && trace.ioWriteCalls > 0 && trace.ioWriteSyncCalls == trace.ioWriteCalls && trace.persistedDirtyStripeIDs == trace.dirtyStripeIDs && trace.dirtyStripeCount > 0 && !trace.dirtyAfter && trace.commitSucceeded && trace.watermarkAdvanced)' \
  "pass"
run_case \
  "operation-flow-write-sync-double-sync-invalid" \
  "spec/operation_flows.cue" \
  "spec/testdata/operation_flow_write_sync_double_sync_invalid.json" \
  $'trace: #OperationFlowTrace\ncheck: true & (trace.operation == "Write" && trace.fuseCallback == "Write" && trace.managementAPI == "Write" && trace.orchestrationAPI == "Write" && trace.distributionWriteStripeSetCalls == 1 && trace.ioWriteSyncCalls == trace.ioWriteCalls && trace.distributionSyncObjectCalls == 0 && trace.ioSyncCalls == 0)' \
  "reject"
run_case \
  "operation-flow-flush-clean-valid" \
  "spec/operation_flows.cue" \
  "spec/testdata/operation_flow_flush_clean_valid.json" \
  $'trace: #OperationFlowTrace\ncheck: true & (trace.operation == "Flush" && trace.fuseCallback == "Flush" && trace.managementAPI == "Flush" && trace.orchestrationAPI == "Flush" && trace.dirtyStripeCount == 0 && trace.distributionWriteStripeSetCalls == 0 && trace.ioWriteCalls == 0 && trace.ioWriteSyncCalls == 0 && !trace.dirtyAfter && !trace.watermarkAdvanced)' \
  "pass"
run_case \
  "operation-flow-flush-dirty-valid" \
  "spec/operation_flows.cue" \
  "spec/testdata/operation_flow_flush_dirty_valid.json" \
  $'trace: #OperationFlowTrace\ncheck: true & (trace.operation == "Flush" && trace.fuseCallback == "Flush" && trace.managementAPI == "Flush" && trace.orchestrationAPI == "Flush" && trace.dirtyStripeCount > 0 && trace.dirtyStripeIDs[0] == 0 && trace.distributionWriteStripeSetCalls == 1 && trace.ioWriteCalls > 0 && trace.ioWriteSyncCalls == trace.ioWriteCalls && trace.persistedDirtyStripeIDs == trace.dirtyStripeIDs && !trace.dirtyAfter && trace.commitSucceeded && trace.watermarkAdvanced)' \
  "pass"
run_case \
  "operation-flow-fsync-clean-valid" \
  "spec/operation_flows.cue" \
  "spec/testdata/operation_flow_fsync_clean_valid.json" \
  $'trace: #OperationFlowTrace\ncheck: true & (trace.operation == "Fsync" && trace.fuseCallback == "Fsync" && trace.managementAPI == "Fsync" && trace.orchestrationAPI == "Fsync" && trace.dirtyStripeCount == 0 && trace.distributionWriteStripeSetCalls == 0 && trace.ioWriteCalls == 0 && trace.ioWriteSyncCalls == 0 && trace.distributionSyncObjectCalls == 0 && trace.ioSyncCalls == 0 && !trace.dirtyAfter && !trace.watermarkAdvanced)' \
  "pass"
run_case \
  "operation-flow-fsync-clean-sync-invalid" \
  "spec/operation_flows.cue" \
  "spec/testdata/operation_flow_fsync_clean_sync_invalid.json" \
  $'trace: #OperationFlowTrace\ncheck: true & (trace.operation == "Fsync" && trace.fuseCallback == "Fsync" && trace.managementAPI == "Fsync" && trace.orchestrationAPI == "Fsync" && trace.dirtyStripeCount == 0 && trace.distributionWriteStripeSetCalls == 0 && trace.ioSyncCalls == 0 && trace.distributionSyncObjectCalls == 0)' \
  "reject"
run_case \
  "operation-flow-fsync-dirty-valid" \
  "spec/operation_flows.cue" \
  "spec/testdata/operation_flow_fsync_dirty_valid.json" \
  $'trace: #OperationFlowTrace\ncheck: true & (trace.operation == "Fsync" && trace.fuseCallback == "Fsync" && trace.managementAPI == "Fsync" && trace.orchestrationAPI == "Fsync" && trace.dirtyStripeCount > 0 && trace.dirtyStripeIDs[0] == 0 && trace.distributionWriteStripeSetCalls == 1 && trace.ioWriteCalls > 0 && trace.ioWriteSyncCalls == trace.ioWriteCalls && trace.persistedDirtyStripeIDs == trace.dirtyStripeIDs && !trace.dirtyAfter && trace.commitSucceeded && trace.watermarkAdvanced)' \
  "pass"
run_case \
  "operation-flow-fsync-dirty-syncobject-invalid" \
  "spec/operation_flows.cue" \
  "spec/testdata/operation_flow_fsync_dirty_syncobject_invalid.json" \
  $'trace: #OperationFlowTrace\ncheck: true & (trace.operation == "Fsync" && trace.fuseCallback == "Fsync" && trace.managementAPI == "Fsync" && trace.orchestrationAPI == "Fsync" && trace.dirtyStripeCount > 0 && trace.dirtyStripeIDs[0] == 0 && trace.distributionWriteStripeSetCalls == 1 && trace.ioWriteSyncCalls == trace.ioWriteCalls && trace.distributionSyncObjectCalls == 0 && trace.ioSyncCalls == 0)' \
  "reject"
run_case \
  "operation-flow-fsync-dirty-missing-stripe-invalid" \
  "spec/operation_flows.cue" \
  "spec/testdata/operation_flow_fsync_dirty_missing_stripe_invalid.json" \
  $'trace: #OperationFlowTrace\ncheck: true & (trace.operation == "Fsync" && trace.fuseCallback == "Fsync" && trace.managementAPI == "Fsync" && trace.orchestrationAPI == "Fsync" && trace.dirtyStripeCount > 0 && trace.persistedDirtyStripeIDs == trace.dirtyStripeIDs)' \
  "reject"
run_case \
  "operation-flow-open-valid" \
  "spec/operation_flows.cue" \
  "spec/testdata/operation_flow_open_valid.json" \
  $'trace: #OperationFlowTrace\ncheck: true & (trace.operation == "Open" && trace.openSyncFlag == "O_DSYNC" && trace.syncMode == "Data" && trace.fuseCallback == "Open" && trace.managementAPI == "Open" && trace.orchestrationAPI == "Open" && trace.distributionReadStripeCalls == 0 && trace.distributionWriteStripeSetCalls == 0 && trace.ioReadCalls == 0 && trace.ioWriteCalls == 0)' \
  "pass"
run_case \
  "operation-flow-release-valid" \
  "spec/operation_flows.cue" \
  "spec/testdata/operation_flow_release_valid.json" \
  $'trace: #OperationFlowTrace\ncheck: true & (trace.operation == "Release" && trace.fuseCallback == "Release" && trace.managementAPI == "Release" && trace.orchestrationAPI == "Release" && trace.distributionReadStripeCalls == 0 && trace.distributionWriteStripeSetCalls == 0 && trace.ioReadCalls == 0 && trace.ioWriteCalls == 0 && trace.dirtyStripeCount == 0)' \
  "pass"

run_case \
  "operation-flow-write-partial-cache-miss-valid" \
  "spec/operation_flows.cue" \
  "spec/testdata/operation_flow_write_partial_cache_miss_valid.json" \
  $'trace: #OperationFlowTrace\ncheck: true & (trace.operation == "Write" && trace.syncMode == "None" && trace.cacheMissCount == 1 && trace.distributionReadStripeCalls == 1 && trace.ioReadCalls >= 1 && trace.distributionWriteStripeSetCalls == 0 && trace.dirtyAfter)' \
  "pass"
run_case \
  "operation-flow-write-full-overwrite-read-invalid" \
  "spec/operation_flows.cue" \
  "spec/testdata/operation_flow_write_full_overwrite_read_invalid.json" \
  $'trace: #OperationFlowTrace\ncheck: true & (!trace.fullOverwrite || trace.cacheMissCount == 0)' \
  "reject"
run_case \
  "operation-flow-write-dsync-valid" \
  "spec/operation_flows.cue" \
  "spec/testdata/operation_flow_write_dsync_valid.json" \
  $'trace: #OperationFlowTrace\ncheck: true & (trace.operation == "Write" && trace.openSyncFlag == "O_DSYNC" && trace.syncMode == "Data" && trace.distributionWriteStripeSetCalls == 1 && trace.ioWriteSyncCalls == trace.ioWriteCalls && trace.distributionSyncObjectCalls == 0 && trace.ioSyncCalls == 0)' \
  "pass"

run_case \
  "operation-flow-open-sync-full-valid" \
  "spec/operation_flows.cue" \
  "spec/testdata/operation_flow_open_sync_full_valid.json" \
  $'trace: #OperationFlowTrace\ncheck: true & (trace.operation == "Open" && trace.openSyncFlag == "O_SYNC" && trace.syncMode == "Full" && trace.distributionWriteStripeSetCalls == 0 && trace.ioWriteCalls == 0)' \
  "pass"
run_case \
  "operation-flow-open-normal-valid" \
  "spec/operation_flows.cue" \
  "spec/testdata/operation_flow_open_normal_valid.json" \
  $'trace: #OperationFlowTrace\ncheck: true & (trace.operation == "Open" && trace.openSyncFlag == "None" && trace.syncMode == "None" && trace.distributionWriteStripeSetCalls == 0 && trace.ioWriteCalls == 0)' \
  "pass"
run_case \
  "operation-flow-fsync-data-only-valid" \
  "spec/operation_flows.cue" \
  "spec/testdata/operation_flow_fsync_data_only_valid.json" \
  $'trace: #OperationFlowTrace\ncheck: true & (trace.operation == "Fsync" && trace.fsyncDataOnly && trace.dirtyStripeCount > 0 && trace.distributionWriteStripeSetCalls == 1 && trace.ioWriteSyncCalls == trace.ioWriteCalls && trace.distributionSyncObjectCalls == 0 && trace.ioSyncCalls == 0 && trace.persistedDirtyStripeIDs == trace.dirtyStripeIDs)' \
  "pass"


run_case \
  "zero-stripe-flags-layout-valid" \
  "spec/zero_stripe_flags.cue" \
  "spec/testdata/zero_stripe_flags_layout_valid.json" \
  "layout: #ZeroStripeFlagLayout" \
  "pass"
run_case \
  "zero-stripe-flags-layout-absent-valid" \
  "spec/zero_stripe_flags.cue" \
  "spec/testdata/zero_stripe_flags_layout_absent_valid.json" \
  "layout: #ZeroStripeFlagLayout" \
  "pass"
run_case \
  "zero-stripe-flags-layout-invalid-length" \
  "spec/zero_stripe_flags.cue" \
  "spec/testdata/zero_stripe_flags_layout_invalid_length.json" \
  "layout: #ZeroStripeFlagLayout" \
  "reject"
run_case \
  "zero-stripe-flags-layout-invalid-flag-stripe-id" \
  "spec/zero_stripe_flags.cue" \
  "spec/testdata/zero_stripe_flags_layout_invalid_flag_stripe_id.json" \
  "layout: #ZeroStripeFlagLayout" \
  "reject"
run_case \
  "zero-stripe-flags-commit-valid" \
  "spec/zero_stripe_flags.cue" \
  "spec/testdata/zero_stripe_flags_commit_valid.json" \
  "commit: #ZeroStripeFlagCommit" \
  "pass"
run_case \
  "zero-stripe-flags-commit-flag-write-failure-valid" \
  "spec/zero_stripe_flags.cue" \
  "spec/testdata/zero_stripe_flags_commit_flag_failure_valid.json" \
  "commit: #ZeroStripeFlagCommit" \
  "pass"
run_case \
  "zero-stripe-flags-commit-invalid-order" \
  "spec/zero_stripe_flags.cue" \
  "spec/testdata/zero_stripe_flags_commit_invalid_order.json" \
  "commit: #ZeroStripeFlagCommit" \
  "reject"
run_case \
  "zero-stripe-flags-version-valid" \
  "spec/zero_stripe_flags.cue" \
  "spec/testdata/zero_stripe_flags_version_valid.json" \
  "version: #ZeroStripeFlagVersion" \
  "pass"
run_case \
  "zero-stripe-flags-version-absent-valid" \
  "spec/zero_stripe_flags.cue" \
  "spec/testdata/zero_stripe_flags_version_absent_valid.json" \
  "version: #ZeroStripeFlagVersion" \
  "pass"
run_case \
  "zero-stripe-flags-version-invalid-redundancy" \
  "spec/zero_stripe_flags.cue" \
  "spec/testdata/zero_stripe_flags_version_invalid_redundancy.json" \
  "version: #ZeroStripeFlagVersion" \
  "reject"
run_case \
  "zero-stripe-flags-version-invalid-old" \
  "spec/zero_stripe_flags.cue" \
  "spec/testdata/zero_stripe_flags_version_invalid_old.json" \
  "version: #ZeroStripeFlagVersion" \
  "reject"
run_case \
  "zero-stripe-flags-commit-header-failure-valid" \
  "spec/zero_stripe_flags.cue" \
  "spec/testdata/zero_stripe_flags_commit_header_failure_valid.json" \
  "commit: #ZeroStripeFlagCommit" \
  "pass"
run_case \
  "zero-stripe-flags-lock-invalid-partial" \
  "spec/zero_stripe_flags.cue" \
  "spec/testdata/zero_stripe_flags_lock_invalid_partial.json" \
  "lock: #ZeroStripeFlagLock" \
  "reject"
run_case \
  "zero-stripe-flags-read-valid" \
  "spec/zero_stripe_flags.cue" \
  "spec/testdata/zero_stripe_flags_read_valid.json" \
  "read: #ZeroStripeFlagRead" \
  "pass"
run_case \
  "zero-stripe-flags-truncate-boundary-valid" \
  "spec/zero_stripe_flags.cue" \
  "spec/testdata/zero_stripe_flags_truncate_boundary_valid.json" \
  "truncate: #ZeroStripeFlagTruncate" \
  "pass"
run_case \
  "zero-stripe-flags-truncate-boundary-invalid" \
  "spec/zero_stripe_flags.cue" \
  "spec/testdata/zero_stripe_flags_truncate_boundary_invalid.json" \
  "truncate: #ZeroStripeFlagTruncate" \
  "reject"
run_case \
  "zero-stripe-flags-write-valid" \
  "spec/zero_stripe_flags.cue" \
  "spec/testdata/zero_stripe_flags_write_valid.json" \
  "write: #ZeroStripeFlagWrite" \
  "pass"

run_case \
  "metrics-aggregate-valid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_aggregate_valid.json" \
  "aggregate: #MetricsAggregate" \
  "pass"

run_case \
  "metrics-aggregate-mismatch-invalid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_aggregate_mismatch_invalid.json" \
  "aggregate: #MetricsAggregate" \
  "reject"

run_case \
  "metrics-aggregate-duplicate-protected-invalid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_aggregate_duplicate_protected_invalid.json" \
  "aggregate: #MetricsAggregate" \
  "reject"

run_case \
  "metrics-aggregate-duplicate-writeback-entry-invalid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_aggregate_duplicate_writeback_entry_invalid.json" \
  "aggregate: #MetricsAggregate" \
  "reject"

run_case \
  "metrics-aggregate-duplicate-warning-invalid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_aggregate_duplicate_warning_invalid.json" \
  "aggregate: #MetricsAggregate" \
  "reject"

run_case \
  "metrics-aggregate-warning-without-header-invalid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_aggregate_warning_without_header_invalid.json" \
  "aggregate: #MetricsAggregate" \
  "reject"

run_case \
  "metrics-aggregate-protected-numeric-invalid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_aggregate_protected_numeric_invalid.json" \
  "aggregate: #MetricsAggregate" \
  "reject"

run_case \
  "metrics-initial-state-valid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_initial_valid.json" \
  "state: #MetricsInitialState" \
  "pass"

run_case \
  "metrics-initial-cleanup-candidate-duplicate-invalid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_initial_cleanup_candidate_duplicate_invalid.json" \
  "state: #MetricsInitialState" \
  "reject"

run_case \
  "metrics-initial-cleanup-candidate-unknown-object-invalid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_initial_cleanup_candidate_unknown_object_invalid.json" \
  "state: #MetricsInitialState" \
  "reject"

run_case \
  "metrics-initial-cleanup-candidate-numeric-invalid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_initial_cleanup_candidate_numeric_invalid.json" \
  "state: #MetricsInitialState" \
  "reject"

run_case \
  "metrics-initial-state-incomplete-invalid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_initial_incomplete_invalid.json" \
  "state: #MetricsInitialState" \
  "reject"

run_case \
  "metrics-mutation-coverage-valid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_mutation_coverage_valid.json" \
  "coverage: #MetricsMutationCoverage" \
  "pass"

run_case \
  "metrics-mutation-coverage-missing-field-invalid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_mutation_coverage_missing_field_invalid.json" \
  "coverage: #MetricsMutationCoverage" \
  "reject"

run_case \
  "metrics-runtime-event-valid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_runtime_event_valid.json" \
  "event: #MetricsRuntimeIdentityEvent" \
  "pass"

run_case \
  "metrics-symlink-target-created-event-valid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_symlink_target_created_event_valid.json" \
  "event: #MetricsSymlinkTargetEvent" \
  "pass"

run_case \
  "metrics-symlink-target-removed-event-valid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_symlink_target_removed_event_valid.json" \
  "event: #MetricsSymlinkTargetEvent" \
  "pass"

run_case \
  "metrics-symlink-target-add-missing-length-invalid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_symlink_target_add_missing_length_invalid.json" \
  "event: #MetricsSymlinkTargetEvent" \
  "reject"

run_case \
  "metrics-symlink-target-remove-with-length-invalid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_symlink_target_remove_with_length_invalid.json" \
  "event: #MetricsSymlinkTargetEvent" \
  "reject"

run_case \
  "metrics-runtime-stripe-cache-entry-event-valid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_runtime_stripe_cache_entry_event_valid.json" \
  "event: #MetricsRuntimeIdentityEvent" \
  "pass"

run_case \
  "metrics-runtime-stripe-cache-entry-revision-zero-invalid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_runtime_stripe_cache_entry_revision_zero_invalid.json" \
  "event: #MetricsRuntimeIdentityEvent" \
  "reject"

run_case \
  "metrics-runtime-zero-stripe-range-event-valid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_runtime_zero_stripe_range_event_valid.json" \
  "event: #MetricsRuntimeIdentityEvent" \
  "pass"

run_case \
  "metrics-runtime-cache-lock-event-valid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_runtime_cache_lock_event_valid.json" \
  "event: #MetricsRuntimeIdentityEvent" \
  "pass"

run_case \
  "metrics-runtime-cache-lock-revision-zero-invalid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_runtime_cache_lock_revision_zero_invalid.json" \
  "event: #MetricsRuntimeIdentityEvent" \
  "reject"

run_case \
  "metrics-runtime-deletion-queue-event-valid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_runtime_deletion_queue_event_valid.json" \
  "event: #MetricsDeletionQueueEntryEvent" \
  "pass"

run_case \
  "metrics-runtime-deletion-queue-entry-empty-id-invalid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_runtime_deletion_queue_entry_empty_id_invalid.json" \
  "event: #MetricsDeletionQueueEntryEvent" \
  "reject"

run_case \
  "metrics-runtime-writeback-queue-entry-valid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_runtime_writeback_queue_entry_valid.json" \
  "event: #MetricsWritebackQueueEntryEvent" \
  "pass"

run_case \
  "metrics-runtime-writeback-queue-entry-zero-id-invalid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_runtime_writeback_queue_entry_zero_id_invalid.json" \
  "event: #MetricsWritebackQueueEntryEvent" \
  "reject"

run_case \
  "metrics-runtime-protected-object-event-valid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_runtime_protected_object_event_valid.json" \
  "event: #MetricsProtectedObjectEvent" \
  "pass"

run_case \
  "metrics-runtime-initialization-warning-event-valid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_runtime_initialization_warning_event_valid.json" \
  "event: #MetricsInitializationWarningEvent" \
  "pass"

run_case \
  "metrics-runtime-initialization-warning-event-invalid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_runtime_initialization_warning_event_invalid.json" \
  "event: #MetricsInitializationWarningEvent" \
  "reject"

run_case \
  "metrics-runtime-event-unrelated-field-invalid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_runtime_event_unrelated_field_invalid.json" \
  "event: #MetricsRuntimeIdentityEvent" \
  "reject"

run_case \
  "metrics-runtime-cleanup-event-valid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_runtime_cleanup_event_valid.json" \
  "event: #MetricsRuntimeIdentityEvent" \
  "pass"

run_case \
  "metrics-runtime-cleanup-event-revision-zero-invalid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_runtime_cleanup_event_revision_zero_invalid.json" \
  "event: #MetricsRuntimeIdentityEvent" \
  "reject"

run_case \
  "metrics-runtime-cleanup-event-mismatch-invalid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_runtime_cleanup_event_mismatch_invalid.json" \
  "event: #MetricsRuntimeIdentityEvent" \
  "reject"

run_case \
  "metrics-unified-aggregate-valid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_unified_aggregate_valid.json" \
  "aggregate: #MetricsUnifiedAggregate" \
  "pass"

run_case \
  "metrics-unified-aggregate-mismatch-invalid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_unified_aggregate_mismatch_invalid.json" \
  "aggregate: #MetricsUnifiedAggregate" \
  "reject"

run_case \
  "metrics-inventory-event-valid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_inventory_event_valid.json" \
  "event: #MetricsInventoryEvent" \
  "pass"

run_case \
  "metrics-inventory-physical-file-removed-present-event-valid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_inventory_physical_file_removed_present_event_valid.json" \
  "event: #MetricsInventoryEvent" \
  "pass"

run_case \
  "metrics-inventory-physical-file-removed-missing-event-valid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_inventory_physical_file_removed_missing_event_valid.json" \
  "event: #MetricsInventoryEvent" \
  "pass"

run_case \
  "metrics-inventory-physical-file-read-failed-event-valid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_inventory_physical_file_read_failed_event_valid.json" \
  "event: #MetricsInventoryEvent" \
  "pass"

run_case \
  "metrics-inventory-physical-file-restored-event-valid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_inventory_physical_file_restored_event_valid.json" \
  "event: #MetricsInventoryEvent" \
  "pass"

run_case \
  "metrics-namespace-unlinked-event-valid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_namespace_unlinked_event_valid.json" \
  "event: #MetricsNamespaceUnlinkedEvent" \
  "pass"

run_case \
  "metrics-operation-event-valid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_operation_event_valid.json" \
  "event: #MetricsOperationEvent" \
  "pass"

run_case \
  "metrics-operation-event-unknown-name-invalid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_operation_event_unknown_name_invalid.json" \
  "event: #MetricsOperationEvent" \
  "reject"

run_case \
  "metrics-operation-transition-valid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_operation_transition_valid.json" \
  "transition: #MetricsOperationTransition" \
  "pass"

run_case \
  "metrics-operation-transition-count-mismatch-invalid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_operation_transition_count_mismatch_invalid.json" \
  "transition: #MetricsOperationTransition" \
  "reject"

run_case \
  "metrics-operation-transition-failure-valid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_operation_transition_failure_valid.json" \
  "transition: #MetricsOperationTransition" \
  "pass"

run_case \
  "metrics-read-error-event-valid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_read_error_event_valid.json" \
  "event: #MetricsReadErrorEvent" \
  "pass"

run_case \
  "metrics-read-error-event-canceled-invalid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_read_error_event_canceled_invalid.json" \
  "event: #MetricsReadErrorEvent" \
  "reject"

run_case \
  "metrics-read-error-transition-valid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_read_error_transition_valid.json" \
  "transition: #MetricsReadErrorTransition" \
  "pass"

run_case \
  "metrics-read-error-transition-count-mismatch-invalid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_read_error_transition_count_mismatch_invalid.json" \
  "transition: #MetricsReadErrorTransition" \
  "reject"

run_case \
  "metrics-read-error-transition-new-object-valid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_read_error_transition_new_object_valid.json" \
  "transition: #MetricsReadErrorTransition" \
  "pass"

run_case \
  "metrics-event-contract-valid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_event_contract_valid.json" \
  "contract: #MetricsEventContract" \
  "pass"

run_case \
  "metrics-event-envelope-valid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_event_envelope_valid.json" \
  "envelope: #MetricsQueuedEventEnvelope" \
  "pass"

run_case \
  "metrics-reference-namespace-object-valid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_reference_namespace_object_valid.json" \
  "event: #MetricsQueuedEvent" \
  "pass"

run_case \
  "metrics-reference-worker-valid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_reference_worker_valid.json" \
  "event: #MetricsQueuedEvent" \
  "pass"

run_case \
  "metrics-reference-drive-observation-valid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_reference_drive_observation_valid.json" \
  "event: #MetricsQueuedEvent" \
  "pass"

run_case \
  "metrics-reference-drive-control-valid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_reference_drive_control_valid.json" \
  "event: #MetricsQueuedEvent" \
  "pass"

run_case \
  "metrics-get-metrics-state-valid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_get_metrics_state_valid.json" \
  "state: #MetricsGetMetricsState" \
  "pass"

run_case \
  "metrics-get-metrics-response-valid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_get_metrics_response_valid.json" \
  "response: #MetricsGetMetricsResponse" \
  "pass"

run_case \
  "metrics-unified-initial-state-valid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_unified_initial_state_valid.json" \
  "state: #MetricsUnifiedInitialState" \
  "pass"

run_case \
  "metrics-inventory-aggregate-from-snapshot-valid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_inventory_aggregate_from_snapshot_valid.json" \
  "value: #MetricsInventoryAggregateFromSnapshot" \
  "pass"

run_case \
  "metrics-inventory-aggregate-from-snapshot-mismatch-invalid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_inventory_aggregate_from_snapshot_mismatch_invalid.json" \
  "value: #MetricsInventoryAggregateFromSnapshot" \
  "reject"

run_case \
  "metrics-delta-replacement-valid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_delta_valid.json" \
  "application: #MetricsDeltaApplication" \
  "pass"

run_case \
  "metrics-delta-aggregate-mismatch-invalid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_delta_aggregate_mismatch_invalid.json" \
  "application: #MetricsDeltaApplication" \
  "reject"

run_case \
  "metrics-initial-state-aggregate-mismatch-invalid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_initial_aggregate_mismatch_invalid.json" \
  "state: #MetricsInitialState" \
  "reject"

run_case \
  "metrics-delta-unrelated-field-invalid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_delta_unrelated_field_invalid.json" \
  "application: #MetricsDeltaApplication" \
  "reject"

run_case \
  "metrics-delta-duplicate-event-invalid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_delta_duplicate_event_invalid.json" \
  "application: #MetricsDeltaApplication" \
  "reject"

run_case \
  "metrics-delta-double-apply-invalid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_delta_double_apply_invalid.json" \
  "application: #MetricsDeltaApplication" \
  "reject"

run_case \
  "metrics-delta-event-payload-mismatch-invalid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_delta_event_payload_mismatch_invalid.json" \
  "application: #MetricsDeltaApplication" \
  "reject"

run_case \
  "metrics-delta-event-source-mismatch-invalid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_delta_event_source_mismatch_invalid.json" \
  "application: #MetricsDeltaApplication" \
  "reject"

run_case \
  "metrics-delta-event-mutation-mismatch-invalid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_delta_event_mutation_mismatch_invalid.json" \
  "application: #MetricsDeltaApplication" \
  "reject"

run_case \
  "metrics-file-inventory-valid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_file_inventory_valid.json" \
  $'snapshot: #MetricsFileInventorySnapshot\ncheck: snapshot.objects["123e4567-e89b-42d3-a456-426614174000"].stripeCount == 3 && snapshot.objects["123e4567-e89b-42d3-a456-426614174000"].registeredPhysicalFileCount == 7 && snapshot.objects["123e4567-e89b-42d3-a456-426614174000"].confirmedMissingFileCount == 2 && snapshot.objects["123e4567-e89b-42d3-a456-426614174000"].recoverableMissingFiles == 0 && snapshot.objects["123e4567-e89b-42d3-a456-426614174000"].unrecoverableMissingFiles == 1 && snapshot.objects["323e4567-e89b-42d3-a456-426614174002"].recoverableMissingFiles == 1 && snapshot.objects["223e4567-e89b-42d3-a456-426614174001"].registeredPhysicalFileCount == 3 && snapshot.objects["223e4567-e89b-42d3-a456-426614174001"].recoverableMissingFiles == 0' \
  "pass"

run_case \
  "metrics-file-inventory-mutation-coverage-valid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_file_inventory_mutation_coverage_valid.json" \
  "coverage: #MetricsInventoryMutationCoverage" \
  "pass"

run_case \
  "metrics-file-inventory-unlink-does-not-mark-missing-invalid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_file_inventory_unlink_invalid.json" \
  "coverage: #MetricsInventoryMutationCoverage" \
  "reject"

run_case \
  "metrics-file-inventory-duplicate-missing-key-invalid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_file_inventory_duplicate_missing_key_invalid.json" \
  "snapshot: #MetricsFileInventorySnapshot" \
  "reject"

run_case \
  "metrics-file-inventory-missing-unclassified-invalid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_file_inventory_missing_unclassified_invalid.json" \
  "snapshot: #MetricsFileInventorySnapshot" \
  "reject"

run_case \
  "metrics-file-inventory-registered-count-mismatch-invalid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_file_inventory_registered_count_mismatch_invalid.json" \
  "snapshot: #MetricsFileInventorySnapshot" \
  "reject"

run_case \
  "metrics-file-inventory-missing-key-unregistered-invalid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_file_inventory_missing_key_unregistered_invalid.json" \
  "snapshot: #MetricsFileInventorySnapshot" \
  "reject"

run_case \
  "metrics-file-inventory-read-failure-delta-valid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_file_inventory_read_failure_delta_valid.json" \
  $'delta: #MetricsStripeInventoryDelta\ncheck: delta.mutationID == "physical-file-read-failed" && delta.fileKey.objectID == "123e4567-e89b-42d3-a456-426614174000" && delta.fileKey.stripeVersion == 7 && delta.before.registeredPhysicalFileCount == delta.after.registeredPhysicalFileCount && delta.after.confirmedMissingFileCount == delta.before.confirmedMissingFileCount + 1 && len(delta.after.confirmedMissingFileKeys) == len(delta.before.confirmedMissingFileKeys) + 1 && delta.effectiveApplicationCount == 1' \
  "pass"

run_case \
  "metrics-lifecycle-architecture-valid" \
  "spec/metrics_lifecycle.cue" \
  "spec/testdata/metrics_lifecycle_architecture_valid.json" \
  "architecture: #MetricsLifecycleArchitecture" \
  "pass" \
  "spec/metrics.cue" \
  "spec/lifecycle.cue"

run_case \
  "metrics-lifecycle-control-blocked-invalid" \
  "spec/metrics_lifecycle.cue" \
  "spec/testdata/metrics_lifecycle_control_blocked_invalid.json" \
  "architecture: #MetricsLifecycleArchitecture" \
  "reject" \
  "spec/metrics.cue" \
  "spec/lifecycle.cue"

run_case \
  "metrics-lifecycle-management-mutable-invalid" \
  "spec/metrics_lifecycle.cue" \
  "spec/testdata/metrics_lifecycle_management_mutable_invalid.json" \
  "architecture: #MetricsLifecycleArchitecture" \
  "reject" \
  "spec/metrics.cue" \
  "spec/lifecycle.cue"

# Validate the exported API lock catalog against the public API inventory.
python3 - "$repo_root/spec/public_api_inventory.json" "$repo_root/spec/api_lock_contracts.json" "$tmp_dir/api_lock_catalog.json" <<'PY'
import json
import sys

inventory_path, contracts_path, output_path = sys.argv[1:]
inventory = json.load(open(inventory_path, encoding="utf-8"))["catalog"]["inventory"]
contracts = json.load(open(contracts_path, encoding="utf-8"))["lockCatalog"]["contracts"]
with open(output_path, "w", encoding="utf-8") as output:
    json.dump({"inventory": inventory, "contracts": contracts}, output)
PY

if "$cue_bin" vet \
  "$repo_root/spec/api_lock_contracts.cue" \
  "$repo_root/spec/public_api_inventory.cue" \
  "$tmp_dir/api_lock_catalog.json" \
  -d '#APILockCatalog'; then
  echo "PASS: api-lock-catalog"
  ((passed += 1))
else
  echo "FAIL: api-lock-catalog" >&2
  ((failed += 1))
fi


run_case \
  "metrics-all-layers-domains-valid" \
  "spec/metrics_domains.cue" \
  "spec/testdata/metrics_domains_valid.json" \
  $'contract: #MetricsAllLayersContract\nmanagement: #MetricsManagementContract\nevent: #MetricsDomainOperationEvent' \
  "pass" \
  "spec/metrics.cue"

run_case \
  "metrics-all-layers-control-state-invalid" \
  "spec/metrics_domains.cue" \
  "spec/testdata/metrics_domains_control_state_invalid.json" \
  "management: #MetricsManagementContract" \
  "reject" \
  "spec/metrics.cue"

run_case \
  "metrics-distribution-chunk-event-valid" \
  "spec/metrics_domains.cue" \
  "spec/testdata/metrics_domains_distribution_chunk_valid.json" \
  $'event: #MetricsDistributionChunkEvent' \
  "pass" \
  "spec/metrics.cue"

run_case \
  "metrics-io-read-error-file-event-valid" \
  "spec/metrics_domains.cue" \
  "spec/testdata/metrics_domains_io_read_error_valid.json" \
  $'event: #MetricsIOReadErrorFileEvent' \
  "pass" \
  "spec/metrics.cue"

run_case \
  "metrics-io-read-error-file-event-invalid" \
  "spec/metrics_domains.cue" \
  "spec/testdata/metrics_domains_io_read_error_invalid.json" \
  $'event: #MetricsIOReadErrorFileEvent' \
  "reject" \
  "spec/metrics.cue"

run_case \
  "metrics-management-domain-operation-valid" \
  "spec/metrics_domains.cue" \
  "spec/testdata/metrics_domains_management_operation_valid.json" \
  $'event: #MetricsDomainOperationEvent' \
  "pass" \
  "spec/metrics.cue"

run_case \
  "metrics-management-unknown-operation-invalid" \
  "spec/metrics_domains.cue" \
  "spec/testdata/metrics_domains_unknown_management_operation_invalid.json" \
  $'event: #MetricsDomainOperationEvent' \
  "reject" \
  "spec/metrics.cue"

run_case \
  "metrics-distribution-integrity-event-valid" \
  "spec/metrics_domains.cue" \
  "spec/testdata/metrics_domains_distribution_integrity_valid.json" \
  $'event: #MetricsDistributionIntegrityEvent' \
  "pass" \
  "spec/metrics.cue"

run_case \
  "metrics-distribution-recovery-event-valid" \
  "spec/metrics_domains.cue" \
  "spec/testdata/metrics_domains_distribution_recovery_valid.json" \
  $'event: #MetricsDistributionRecoveryEvent' \
  "pass" \
  "spec/metrics.cue"

run_case \
  "metrics-unified-queue-envelope-valid" \
  "spec/metrics_domains.cue" \
  "spec/testdata/metrics_domains_unified_envelope_valid.json" \
  $'envelope: #MetricsUnifiedQueuedEventEnvelope' \
  "pass" \
  "spec/metrics.cue"

run_case \
  "metrics-distribution-stripe-lock-count-event-valid" \
  "spec/metrics_domains.cue" \
  "spec/testdata/metrics_domains_distribution_stripe_lock_count_valid.json" \
  "event: #MetricsDistributionStripeLockCountEvent" \
  "pass" \
  "spec/metrics.cue"

run_case \
  "metrics-distribution-orphan-event-invalid-drive" \
  "spec/metrics_domains.cue" \
  "spec/testdata/metrics_domains_distribution_orphan_invalid.json" \
  $'event: #MetricsDistributionOrphanEvent' \
  "reject" \
  "spec/metrics.cue"

run_case \
  "metrics-distribution-reducer-state-union-valid" \
  "spec/metrics_domains.cue" \
  "spec/testdata/metrics_domains_reducer_state_valid.json" \
  $'state: #MetricsDomainReducerState' \
  "pass" \
  "spec/metrics.cue"

run_case \
  "metrics-distribution-current-stripe-event-valid" \
  "spec/metrics_domains.cue" \
  "spec/testdata/metrics_domains_distribution_current_stripe_valid.json" \
  $'event: #MetricsDistributionCurrentStripeEvent' \
  "pass" \
  "spec/metrics.cue"

run_case \
  "metrics-distribution-chunk-cache-residency-event-valid" \
  "spec/metrics_domains.cue" \
  "spec/testdata/metrics_domains_distribution_chunk_cache_residency_valid.json" \
  $'event: #MetricsDistributionChunkCacheResidencyEvent' \
  "pass" \
  "spec/metrics.cue"

run_case \
  "metrics-distribution-version-membership-event-valid" \
  "spec/metrics_domains.cue" \
  "spec/testdata/metrics_domains_distribution_version_membership_valid.json" \
  $'event: #MetricsDistributionVersionMembershipEvent' \
  "pass" \
  "spec/metrics.cue"

run_case \
  "metrics-distribution-object-index-event-valid" \
  "spec/metrics_domains.cue" \
  "spec/testdata/metrics_domains_distribution_object_index_valid.json" \
  $'event: #MetricsDistributionObjectIndexEvent' \
  "pass" \
  "spec/metrics.cue"

run_case \
  "metrics-distribution-orphan-event-valid" \
  "spec/metrics_domains.cue" \
  "spec/testdata/metrics_domains_distribution_orphan_valid.json" \
  $'event: #MetricsDistributionOrphanEvent' \
  "pass" \
  "spec/metrics.cue"

run_case \
  "metrics-distribution-version-state-event-valid" \
  "spec/metrics_domains.cue" \
  "spec/testdata/metrics_domains_distribution_version_state_valid.json" \
  $'event: #MetricsDistributionVersionStateEvent' \
  "pass" \
  "spec/metrics.cue"

run_case \
  "metrics-distribution-version-chunk-event-valid" \
  "spec/metrics_domains.cue" \
  "spec/testdata/metrics_domains_distribution_version_chunk_valid.json" \
  $'event: #MetricsDistributionVersionChunkEvent' \
  "pass" \
  "spec/metrics.cue"

run_case \
  "metrics-distribution-version-missing-event-valid" \
  "spec/metrics_domains.cue" \
  "spec/testdata/metrics_domains_distribution_version_missing_valid.json" \
  $'event: #MetricsDistributionVersionMissingEvent' \
  "pass" \
  "spec/metrics.cue"

run_case \
  "metrics-distribution-version-classification-event-valid" \
  "spec/metrics_domains.cue" \
  "spec/testdata/metrics_domains_distribution_version_classification_valid.json" \
  $'event: #MetricsDistributionVersionClassificationEvent' \
  "pass" \
  "spec/metrics.cue"

run_case \
  "metrics-distribution-stripe-state-event-valid" \
  "spec/metrics_domains.cue" \
  "spec/testdata/metrics_domains_distribution_stripe_state_valid.json" \
  $'event: #MetricsDistributionStripeStateEvent' \
  "pass" \
  "spec/metrics.cue"

run_case \
  "metrics-distribution-stripe-state-rejects-derived-classification" \
  "spec/metrics_domains.cue" \
  "spec/testdata/metrics_domains_distribution_stripe_state_derived_field_invalid.json" \
  $'event: #MetricsDistributionStripeStateEvent' \
  "reject" \
  "spec/metrics.cue"

run_case \
  "metrics-distribution-integrity-pending-fifo-valid" \
  "spec/metrics_domains.cue" \
  "spec/testdata/metrics_domains_distribution_integrity_pending_valid.json" \
  $'handoff: #MetricsDistributionIntegrityPublisherQueueContract' \
  "pass" \
  "spec/metrics.cue"

run_case \
  "metrics-distribution-integrity-pending-before-attach-valid" \
  "spec/metrics_domains.cue" \
  "spec/testdata/metrics_domains_distribution_integrity_pending_before_attach_valid.json" \
  $'handoff: #MetricsDistributionIntegrityPublisherQueueContract' \
  "pass" \
  "spec/metrics.cue"

run_case \
  "metrics-distribution-integrity-pending-counter-invalid" \
  "spec/metrics_domains.cue" \
  "spec/testdata/metrics_domains_distribution_integrity_pending_aggregated_invalid.json" \
  $'handoff: #MetricsDistributionIntegrityPublisherQueueContract' \
  "reject" \
  "spec/metrics.cue"

run_case \
  "metrics-io-cross-drive-aggregate-valid" \
  "spec/metrics_domains.cue" \
  "spec/testdata/metrics_domains_io_cross_drive_aggregate_valid.json" \
  $'contract: #MetricsIOCrossDriveAggregateContract' \
  "pass" \
  "spec/metrics.cue"

run_case \
  "metrics-io-cross-drive-aggregate-mismatch-invalid" \
  "spec/metrics_domains.cue" \
  "spec/testdata/metrics_domains_io_cross_drive_aggregate_mismatch_invalid.json" \
  $'contract: #MetricsIOCrossDriveAggregateContract' \
  "reject" \
  "spec/metrics.cue"

run_case \
  "metrics-management-orphan-projection-valid" \
  "spec/metrics_domains.cue" \
  "spec/testdata/metrics_management_orphan_projection_valid.json" \
  $'projection: #MetricsManagementOrphanProjection' \
  "pass" \
  "spec/metrics.cue"

run_case \
  "metrics-management-orphan-projection-double-count-invalid" \
  "spec/metrics_domains.cue" \
  "spec/testdata/metrics_management_orphan_projection_double_count_invalid.json" \
  $'projection: #MetricsManagementOrphanProjection' \
  "reject" \
  "spec/metrics.cue"

run_case \
  "metrics-distribution-stripe-aggregate-valid" \
  "spec/metrics_domains.cue" \
  "spec/testdata/metrics_domains_distribution_stripe_aggregate_valid.json" \
  $'aggregate: #MetricsDistributionStripeAggregate' \
  "pass" \
  "spec/metrics.cue"

run_case \
  "metrics-distribution-unknown-operation-invalid" \
  "spec/metrics_domains.cue" \
  "spec/testdata/metrics_domains_unknown_distribution_operation_invalid.json" \
  $'event: #MetricsDomainOperationEvent' \
  "reject" \
  "spec/metrics.cue"



run_case \
  "metrics-orchestration-object-membership-event-valid" \
  "spec/metrics_domains.cue" \
  "spec/testdata/metrics_domains_orchestration_object_membership_valid.json" \
  $'event: #MetricsOrchestrationObjectMembershipEvent' \
  "pass" \
  "spec/metrics.cue"

run_case \
  "metrics-orchestration-header-membership-event-valid" \
  "spec/metrics_domains.cue" \
  "spec/testdata/metrics_domains_orchestration_header_membership_valid.json" \
  $'event: #MetricsOrchestrationHeaderMembershipEvent' \
  "pass" \
  "spec/metrics.cue"

run_case \
  "metrics-orchestration-directory-entry-event-valid" \
  "spec/metrics_domains.cue" \
  "spec/testdata/metrics_domains_orchestration_directory_entry_valid.json" \
  $'event: #MetricsOrchestrationDirectoryEntryEvent' \
  "pass" \
  "spec/metrics.cue"


run_case \
  "metrics-runtime-zero-stripe-range-start-zero-invalid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_runtime_zero_stripe_range_start_zero_invalid.json" \
  "event: #MetricsRuntimeIdentityEvent" \
  "reject"

run_case \
  "metrics-runtime-zero-stripe-range-end-before-start-invalid" \
  "spec/metrics.cue" \
  "spec/testdata/metrics_runtime_zero_stripe_range_end_before_start_invalid.json" \
  "event: #MetricsRuntimeIdentityEvent" \
  "reject"


run_case \
  "cache-limit-flexraid-threshold-valid" \
  "spec/cache_lifecycle.cue" \
  "spec/testdata/cache_limit_observation_limited.json" \
  "observation: #CacheLimitObservation" \
  "pass" \
  "spec/lifecycle.cue"

run_case \
  "cache-limit-host-memory-threshold-valid" \
  "spec/cache_lifecycle.cue" \
  "spec/testdata/cache_limit_observation_host_limited.json" \
  "observation: #CacheLimitObservation" \
  "pass" \
  "spec/lifecycle.cue"

run_case \
  "cache-limit-both-thresholds-recovered-valid" \
  "spec/cache_lifecycle.cue" \
  "spec/testdata/cache_limit_observation_recovered.json" \
  "observation: #CacheLimitObservation" \
  "pass" \
  "spec/lifecycle.cue"

run_case \
  "cache-limit-zero-hysteresis-stop-priority-valid" \
  "spec/cache_lifecycle.cue" \
  "spec/testdata/cache_limit_observation_zero_hysteresis_stop_priority.json" \
  "observation: #CacheLimitObservation" \
  "pass" \
  "spec/lifecycle.cue"

run_case \
  "cache-limit-hysteresis-band-valid" \
  "spec/cache_lifecycle.cue" \
  "spec/testdata/cache_limit_observation_hysteresis_band.json" \
  "observation: #CacheLimitObservation" \
  "pass" \
  "spec/lifecycle.cue"

run_case \
  "cache-limit-cache-recovered-host-not-valid" \
  "spec/cache_lifecycle.cue" \
  "spec/testdata/cache_limit_observation_cache_recovered_host_not.json" \
  "observation: #CacheLimitObservation" \
  "pass" \
  "spec/lifecycle.cue"

run_case \
  "cache-limit-host-recovered-cache-not-valid" \
  "spec/cache_lifecycle.cue" \
  "spec/testdata/cache_limit_observation_host_recovered_cache_not.json" \
  "observation: #CacheLimitObservation" \
  "pass" \
  "spec/lifecycle.cue"

run_case \
  "cache-safety-policy-default-valid" \
  "spec/cache_lifecycle.cue" \
  "spec/testdata/cache_safety_policy_default_valid.json" \
  "policy: #CacheSafetyPolicy" \
  "pass" \
  "spec/lifecycle.cue"

run_case \
  "cache-safety-policy-default-values-valid" \
  "spec/cache_lifecycle.cue" \
  "spec/testdata/cache_safety_policy_defaults_valid.json" \
  "policy: #DefaultCacheSafetyPolicy" \
  "pass" \
  "spec/lifecycle.cue"

run_case \
  "cache-safety-policy-invalid-width" \
  "spec/cache_lifecycle.cue" \
  "spec/testdata/cache_safety_policy_invalid_width.json" \
  "policy: #CacheSafetyPolicy" \
  "reject" \
  "spec/lifecycle.cue"

run_case \
  "cache-growth-ready-allowed-valid" \
  "spec/cache_lifecycle.cue" \
  "spec/testdata/cache_growth_ready_allowed_valid.json" \
  "admission: #CacheGrowthAdmission" \
  "pass" \
  "spec/lifecycle.cue"

run_case \
  "cache-growth-cache-limited-denied-valid" \
  "spec/cache_lifecycle.cue" \
  "spec/testdata/cache_growth_cache_limited_denied_valid.json" \
  "admission: #CacheGrowthAdmission" \
  "pass" \
  "spec/lifecycle.cue"

run_case \
  "cache-limited-distribution-read-ready-valid" \
  "spec/cache_lifecycle.cue" \
  "spec/testdata/cache_limited_distribution_read_ready_valid.json" \
  "read: #CacheLimitedDistributionReadAdmission" \
  "pass" \
  "spec/lifecycle.cue"

run_case \
  "cache-limited-distribution-read-denied" \
  "spec/cache_lifecycle.cue" \
  "spec/testdata/cache_limited_distribution_read_denied.json" \
  "read: #CacheLimitedDistributionReadAdmission" \
  "pass" \
  "spec/lifecycle.cue"

run_case \
  "lifecycle-transition-ready-to-cache-limited-valid" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_transition_ready_to_cache_limited_valid.json" \
  "transition: #Transition" \
  "pass"

run_case \
  "lifecycle-transition-cache-limited-to-ready-valid" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_transition_cache_limited_to_ready_valid.json" \
  "transition: #Transition" \
  "pass"

run_case \
  "lifecycle-admission-cache-limited-cached-read-valid" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_admission_cache_limited_cached_read_valid.json" \
  "$admission_harness" \
  "pass"

run_case \
  "lifecycle-admission-cache-limited-posix-valid" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_admission_cache_limited_posix_valid.json" \
  "$admission_harness" \
  "pass"

run_case \
  "lifecycle-admission-cache-limited-writeback-valid" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_admission_cache_limited_writeback_valid.json" \
  "$admission_harness" \
  "pass"

run_case \
  "lifecycle-admission-cache-limited-cleanup-valid" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_admission_cache_limited_cleanup_valid.json" \
  "$admission_harness" \
  "pass"

run_case \
  "lifecycle-admission-cache-limited-management-background-rejected" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_admission_cache_limited_management_background_invalid.json" \
  "$admission_harness" \
  "pass"

echo "CUE validation: ${passed} passed, ${failed} failed"
if (( failed > 0 )); then
  exit 1
fi
