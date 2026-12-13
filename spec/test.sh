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
  "distribution-version-data-match-payload-mismatch-invalid" \
  "spec/distribution.cue" \
  "spec/testdata/distribution_version_data_match_payload_mismatch_invalid.json" \
  "match: #VersionDataMatch" \
  "reject" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue"

run_case \
  "distribution-stripe-recoverability-valid" \
  "spec/distribution.cue" \
  "spec/testdata/distribution_stripe_recoverability_valid.json" \
  "recoverability: #StripeRecoverability" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue"

run_case \
  "distribution-stripe-recoverability-mirror-valid" \
  "spec/distribution.cue" \
  "spec/testdata/distribution_stripe_recoverability_mirror_valid.json" \
  "recoverability: #StripeRecoverability" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue"

run_case \
  "distribution-stripe-recoverability-all-data-valid" \
  "spec/distribution.cue" \
  "spec/testdata/distribution_stripe_recoverability_all_data_valid.json" \
  "recoverability: #StripeRecoverability" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue"

run_case \
  "distribution-stripe-recoverability-invalid" \
  "spec/distribution.cue" \
  "spec/testdata/distribution_stripe_recoverability_invalid.json" \
  "recoverability: #StripeRecoverability" \
  "reject" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue"

run_case \
  "distribution-stripe-recoverability-three-drive-one-missing-valid" \
  "spec/distribution.cue" \
  "spec/testdata/distribution_stripe_recoverability_three_drive_one_missing_valid.json" \
  "recoverability: #StripeRecoverability" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue"

run_case \
  "distribution-stripe-recoverability-five-drive-all-data-valid" \
  "spec/distribution.cue" \
  "spec/testdata/distribution_stripe_recoverability_five_drive_all_data_valid.json" \
  "recoverability: #StripeRecoverability" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue"

run_case \
  "distribution-stripe-recoverability-five-drive-one-missing-valid" \
  "spec/distribution.cue" \
  "spec/testdata/distribution_stripe_recoverability_five_drive_one_missing_valid.json" \
  "recoverability: #StripeRecoverability" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue"

run_case \
  "distribution-stripe-recoverability-five-drive-two-missing-invalid" \
  "spec/distribution.cue" \
  "spec/testdata/distribution_stripe_recoverability_five_drive_two_missing_invalid.json" \
  "recoverability: #StripeRecoverability" \
  "reject" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue"

run_case \
  "distribution-latest-version-valid" \
  "spec/distribution.cue" \
  "spec/testdata/distribution_latest_version_valid.json" \
  "selection: #LatestVersionSelection" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue"

run_case \
  "distribution-latest-version-duplicate-stripe-id-invalid" \
  "spec/distribution.cue" \
  "spec/testdata/distribution_latest_version_duplicate_stripe_id_invalid.json" \
  "selection: #LatestVersionSelection" \
  "reject" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue"

run_case \
  "distribution-latest-version-stripe0-not-max-invalid" \
  "spec/distribution.cue" \
  "spec/testdata/distribution_latest_version_stripe0_not_max_invalid.json" \
  "selection: #LatestVersionSelection" \
  "reject" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue"

run_case \
  "distribution-latest-version-invalid" \
  "spec/distribution.cue" \
  "spec/testdata/distribution_latest_version_invalid.json" \
  "selection: #LatestVersionSelection" \
  "reject" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue"

run_case \
  "distribution-version-consistency-valid" \
  "spec/distribution.cue" \
  "spec/testdata/distribution_version_consistency_valid.json" \
  "consistency: #VersionConsistency" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue"

run_case \
  "distribution-version-consistency-invalid" \
  "spec/distribution.cue" \
  "spec/testdata/distribution_version_consistency_invalid.json" \
  "consistency: #VersionConsistency" \
  "reject" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue"

run_case \
  "distribution-object-integrity-valid" \
  "spec/distribution.cue" \
  "spec/testdata/distribution_object_integrity_valid.json" \
  "object: #DistributionObjectIntegrity" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue"

run_case \
  "distribution-object-integrity-unselected-physical-stripe-valid" \
  "spec/distribution.cue" \
  "spec/testdata/distribution_object_integrity_unselected_physical_stripe_valid.json" \
  "object: #DistributionObjectIntegrity" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue"

run_case \
  "distribution-object-integrity-data-stripe-candidate-mismatch-invalid" \
  "spec/distribution.cue" \
  "spec/testdata/distribution_object_integrity_data_stripe_candidate_mismatch_invalid.json" \
  "object: #DistributionObjectIntegrity" \
  "reject" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue"

run_case \
  "distribution-object-integrity-stripe0-candidate-mismatch-invalid" \
  "spec/distribution.cue" \
  "spec/testdata/distribution_object_integrity_stripe0_candidate_mismatch_invalid.json" \
  "object: #DistributionObjectIntegrity" \
  "reject" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue"

run_case \
  "distribution-object-integrity-missing-selected-version-invalid" \
  "spec/distribution.cue" \
  "spec/testdata/distribution_object_integrity_missing_selected_version_invalid.json" \
  "object: #DistributionObjectIntegrity" \
  "reject" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue"

run_case \
  "distribution-object-integrity-stripe-id-overflow-invalid" \
  "spec/distribution.cue" \
  "spec/testdata/distribution_object_integrity_stripe_id_overflow_invalid.json" \
  "object: #DistributionObjectIntegrity" \
  "reject" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue"

run_case \
  "distribution-state-valid" \
  "spec/distribution.cue" \
  "spec/testdata/distribution_state_valid.json" \
  "state: #DistributionState" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue"

run_case \
  "distribution-state-invalid-object-id" \
  "spec/distribution.cue" \
  "spec/testdata/distribution_state_invalid_object_id.json" \
  "state: #DistributionState" \
  "reject" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue"

run_case \
  "distribution-logical-object-integrity-valid" \
  "spec/logical_object.cue" \
  "spec/testdata/distribution_logical_object_integrity_valid.json" \
  "object: #LogicalObjectIntegrity" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/distribution.cue" \
  "spec/layout.cue"

run_case \
  "distribution-logical-object-integrity-retained-physical-stripe-valid" \
  "spec/logical_object.cue" \
  "spec/testdata/distribution_logical_object_integrity_retained_physical_stripe_valid.json" \
  "object: #LogicalObjectIntegrity" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/distribution.cue" \
  "spec/layout.cue"

run_case \
  "distribution-logical-object-integrity-chunk-size-mismatch-invalid" \
  "spec/logical_object.cue" \
  "spec/testdata/distribution_logical_object_integrity_chunk_size_mismatch_invalid.json" \
  "object: #LogicalObjectIntegrity" \
  "reject" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/distribution.cue" \
  "spec/layout.cue"

run_case \
  "distribution-logical-object-integrity-last-length-invalid" \
  "spec/logical_object.cue" \
  "spec/testdata/distribution_logical_object_integrity_last_length_invalid.json" \
  "object: #LogicalObjectIntegrity" \
  "reject" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/distribution.cue" \
  "spec/layout.cue"

run_case \
  "distribution-logical-object-integrity-noncontiguous-stripe-id-invalid" \
  "spec/logical_object.cue" \
  "spec/testdata/distribution_logical_object_integrity_noncontiguous_stripe_id_invalid.json" \
  "object: #LogicalObjectIntegrity" \
  "reject" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/distribution.cue" \
  "spec/layout.cue"

run_case \
  "write-start-higher-version-invalid-chunk-blocked" \
  "spec/write.cue" \
  "spec/testdata/write_start_higher_version_invalid_chunk_blocked.json" \
  "eligibility: #WriteStartEligibility" \
  "pass"

run_case \
  "write-start-higher-version-recoverable-blocked" \
  "spec/write.cue" \
  "spec/testdata/write_start_higher_version_recoverable_blocked.json" \
  "eligibility: #WriteStartEligibility" \
  "pass"

run_case \
  "write-start-no-higher-versions-valid" \
  "spec/write.cue" \
  "spec/testdata/write_start_no_higher_versions_valid.json" \
  "eligibility: #WriteStartEligibility" \
  "pass"

run_case \
  "write-start-without-object-lock-blocked" \
  "spec/write.cue" \
  "spec/testdata/write_start_without_object_lock_blocked.json" \
  "eligibility: #WriteStartEligibility" \
  "pass"

run_case \
  "write-commit-data-before-stripe0-valid" \
  "spec/write.cue" \
  "spec/testdata/write_commit_data_before_stripe0_valid.json" \
  "commit: #WriteCommitOrder" \
  "pass"

run_case \
  "write-commit-stripe0-before-data-invalid" \
  "spec/write.cue" \
  "spec/testdata/write_commit_stripe0_before_data_invalid.json" \
  "commit: #WriteCommitOrder" \
  "reject"

run_case \
  "write-commit-watermark-version-mismatch-invalid" \
  "spec/write.cue" \
  "spec/testdata/write_commit_watermark_version_mismatch_invalid.json" \
  "commit: #WriteCommitOrder" \
  "reject"

run_case \
  "write-commit-selection-incremental-valid" \
  "spec/write.cue" \
  "spec/testdata/write_commit_selection_incremental_valid.json" \
  "transition: #WriteCommitSelectionTransition" \
  "pass"

run_case \
  "write-commit-selection-unmodified-changed-invalid" \
  "spec/write.cue" \
  "spec/testdata/write_commit_selection_unmodified_changed_invalid.json" \
  "transition: #WriteCommitSelectionTransition" \
  "reject"

run_case \
  "write-commit-selection-new-stripe-unwritten-invalid" \
  "spec/write.cue" \
  "spec/testdata/write_commit_selection_new_stripe_unwritten_invalid.json" \
  "transition: #WriteCommitSelectionTransition" \
  "reject"

run_case \
  "fsync-durability-after-cache-loss-valid" \
  "spec/durability.cue" \
  "spec/testdata/fsync_durability_after_cache_loss_valid.json" \
  "durability: #FsyncDurability" \
  "pass"

run_case \
  "fsync-durability-missing-required-data-invalid" \
  "spec/durability.cue" \
  "spec/testdata/fsync_durability_missing_required_data_invalid.json" \
  "durability: #FsyncDurability" \
  "reject"

run_case \
  "fsync-durability-read-state-mismatch-invalid" \
  "spec/durability.cue" \
  "spec/testdata/fsync_durability_read_state_mismatch_invalid.json" \
  "durability: #FsyncDurability" \
  "reject"

run_case \
  "object-header-cache-valid" \
  "spec/object_cache_resolution.cue" \
  "spec/testdata/object_header_cache_valid.json" \
  "cache: #ObjectHeaderCacheSet" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/layout.cue" \
  "spec/distribution.cue" \
  "spec/logical_object.cue" \
  "spec/write.cue"

run_case \
  "object-cache-create-valid" \
  "spec/object_cache_resolution.cue" \
  "spec/testdata/object_cache_create_valid.json" \
  "creation: #ObjectCreateCache" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/layout.cue" \
  "spec/distribution.cue" \
  "spec/logical_object.cue" \
  "spec/write.cue"

run_case \
  "object-cache-initialize-valid" \
  "spec/object_cache_resolution.cue" \
  "spec/testdata/object_cache_initialize_valid.json" \
  "initialization: #ObjectInitializeCache" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/layout.cue" \
  "spec/distribution.cue" \
  "spec/logical_object.cue" \
  "spec/write.cue"

run_case \
  "object-cache-initialize-data-stripes-invalid" \
  "spec/object_cache_resolution.cue" \
  "spec/testdata/object_cache_initialize_data_stripes_invalid.json" \
  "initialization: #ObjectInitializeCache" \
  "reject" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/layout.cue" \
  "spec/distribution.cue" \
  "spec/logical_object.cue" \
  "spec/write.cue"

run_case \
  "object-cache-read-valid" \
  "spec/object_cache_resolution.cue" \
  "spec/testdata/object_cache_read_valid.json" \
  "read: #ObjectReadStripeCache" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/layout.cue" \
  "spec/distribution.cue" \
  "spec/logical_object.cue" \
  "spec/write.cue"

run_case \
  "object-cache-read-cache-hit-valid" \
  "spec/object_cache_resolution.cue" \
  "spec/testdata/object_cache_read_cache_hit_valid.json" \
  "read: #ObjectReadStripeCache" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/layout.cue" \
  "spec/distribution.cue" \
  "spec/logical_object.cue" \
  "spec/write.cue"

run_case \
  "object-cache-read-unrequested-invalid" \
  "spec/object_cache_resolution.cue" \
  "spec/testdata/object_cache_read_unrequested_invalid.json" \
  "read: #ObjectReadStripeCache" \
  "reject" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/layout.cue" \
  "spec/distribution.cue" \
  "spec/logical_object.cue" \
  "spec/write.cue"

run_case \
  "object-cache-read-wrong-version-invalid" \
  "spec/object_cache_resolution.cue" \
  "spec/testdata/object_cache_read_wrong_version_invalid.json" \
  "read: #ObjectReadStripeCache" \
  "reject" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/layout.cue" \
  "spec/distribution.cue" \
  "spec/logical_object.cue" \
  "spec/write.cue"

run_case \
  "object-cache-write-valid" \
  "spec/object_cache_resolution.cue" \
  "spec/testdata/object_cache_write_valid.json" \
  "write: #ObjectWriteStripeCache" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/layout.cue" \
  "spec/distribution.cue" \
  "spec/logical_object.cue" \
  "spec/write.cue"

run_case \
  "object-cache-write-unrequested-invalid" \
  "spec/object_cache_resolution.cue" \
  "spec/testdata/object_cache_write_unrequested_invalid.json" \
  "write: #ObjectWriteStripeCache" \
  "reject" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/layout.cue" \
  "spec/distribution.cue" \
  "spec/logical_object.cue" \
  "spec/write.cue"

run_case \
  "object-cache-watermark-write-valid" \
  "spec/object_cache_resolution.cue" \
  "spec/testdata/object_cache_watermark_write_valid.json" \
  "state: #ObjectCacheWatermarkDirtyState" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/layout.cue" \
  "spec/distribution.cue" \
  "spec/logical_object.cue" \
  "spec/write.cue"

run_case \
  "object-cache-watermark-write-while-dirty-valid" \
  "spec/object_cache_resolution.cue" \
  "spec/testdata/object_cache_watermark_write_while_dirty_valid.json" \
  "state: #ObjectCacheWatermarkDirtyState" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/layout.cue" \
  "spec/distribution.cue" \
  "spec/logical_object.cue" \
  "spec/write.cue"

run_case \
  "object-cache-watermark-sync-success-valid" \
  "spec/object_cache_resolution.cue" \
  "spec/testdata/object_cache_watermark_sync_success_valid.json" \
  "state: #ObjectCacheWatermarkDirtyState" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/layout.cue" \
  "spec/distribution.cue" \
  "spec/logical_object.cue" \
  "spec/write.cue"

run_case \
  "object-cache-watermark-sync-failure-valid" \
  "spec/object_cache_resolution.cue" \
  "spec/testdata/object_cache_watermark_sync_failure_valid.json" \
  "state: #ObjectCacheWatermarkDirtyState" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/layout.cue" \
  "spec/distribution.cue" \
  "spec/logical_object.cue" \
  "spec/write.cue"

run_case \
  "object-cache-watermark-next-write-valid" \
  "spec/object_cache_resolution.cue" \
  "spec/testdata/object_cache_watermark_next_write_valid.json" \
  "state: #ObjectCacheWatermarkDirtyState" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/layout.cue" \
  "spec/distribution.cue" \
  "spec/logical_object.cue" \
  "spec/write.cue"

run_case \
  "object-cache-watermark-sync-double-increment-invalid" \
  "spec/object_cache_resolution.cue" \
  "spec/testdata/object_cache_watermark_sync_double_increment_invalid.json" \
  "state: #ObjectCacheWatermarkDirtyState" \
  "reject" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/layout.cue" \
  "spec/distribution.cue" \
  "spec/logical_object.cue" \
  "spec/write.cue"

run_case \
  "object-cache-sync-valid" \
  "spec/object_cache_resolution.cue" \
  "spec/testdata/object_cache_sync_valid.json" \
  "sync: #ObjectCacheSync" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/layout.cue" \
  "spec/distribution.cue" \
  "spec/logical_object.cue" \
  "spec/write.cue"

run_case \
  "object-cache-sync-missing-dirty-stripe-invalid" \
  "spec/object_cache_resolution.cue" \
  "spec/testdata/object_cache_sync_missing_dirty_stripe_invalid.json" \
  "sync: #ObjectCacheSync" \
  "reject" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/layout.cue" \
  "spec/distribution.cue" \
  "spec/logical_object.cue" \
  "spec/write.cue"

run_case \
  "object-cache-sync-before-data-ready-invalid" \
  "spec/object_cache_resolution.cue" \
  "spec/testdata/object_cache_sync_before_data_ready_invalid.json" \
  "sync: #ObjectCacheSync" \
  "reject" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/layout.cue" \
  "spec/distribution.cue" \
  "spec/logical_object.cue" \
  "spec/write.cue"

run_case \
  "object-cache-initialize-wrong-watermark-invalid" \
  "spec/object_cache_resolution.cue" \
  "spec/testdata/object_cache_initialize_wrong_watermark_invalid.json" \
  "initialization: #ObjectInitializeCache" \
  "reject" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/layout.cue" \
  "spec/distribution.cue" \
  "spec/logical_object.cue" \
  "spec/write.cue"

run_case \
  "object-cache-read-multiple-stripes-valid" \
  "spec/object_cache_resolution.cue" \
  "spec/testdata/object_cache_read_multiple_stripes_valid.json" \
  "read: #ObjectReadStripeCache" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/layout.cue" \
  "spec/distribution.cue" \
  "spec/logical_object.cue" \
  "spec/write.cue"

run_case \
  "object-cache-read-missing-requested-stripe-invalid" \
  "spec/object_cache_resolution.cue" \
  "spec/testdata/object_cache_read_missing_requested_stripe_invalid.json" \
  "read: #ObjectReadStripeCache" \
  "reject" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/layout.cue" \
  "spec/distribution.cue" \
  "spec/logical_object.cue" \
  "spec/write.cue"

run_case \
  "object-cache-read-duplicate-request-invalid" \
  "spec/object_cache_resolution.cue" \
  "spec/testdata/object_cache_read_duplicate_request_invalid.json" \
  "read: #ObjectReadStripeCache" \
  "reject" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/layout.cue" \
  "spec/distribution.cue" \
  "spec/logical_object.cue" \
  "spec/write.cue"

run_case \
  "object-cache-read-duplicate-resolution-invalid" \
  "spec/object_cache_resolution.cue" \
  "spec/testdata/object_cache_read_duplicate_resolution_invalid.json" \
  "read: #ObjectReadStripeCache" \
  "reject" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/layout.cue" \
  "spec/distribution.cue" \
  "spec/logical_object.cue" \
  "spec/write.cue"

run_case \
  "object-cache-read-out-of-layout-invalid" \
  "spec/object_cache_resolution.cue" \
  "spec/testdata/object_cache_read_out_of_layout_invalid.json" \
  "read: #ObjectReadStripeCache" \
  "reject" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/layout.cue" \
  "spec/distribution.cue" \
  "spec/logical_object.cue" \
  "spec/write.cue"

run_case \
  "object-cache-write-cache-miss-valid" \
  "spec/object_cache_resolution.cue" \
  "spec/testdata/object_cache_write_cache_miss_valid.json" \
  "write: #ObjectWriteStripeCache" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/layout.cue" \
  "spec/distribution.cue" \
  "spec/logical_object.cue" \
  "spec/write.cue"

run_case \
  "object-cache-write-missing-target-invalid" \
  "spec/object_cache_resolution.cue" \
  "spec/testdata/object_cache_write_missing_target_invalid.json" \
  "write: #ObjectWriteStripeCache" \
  "reject" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/layout.cue" \
  "spec/distribution.cue" \
  "spec/logical_object.cue" \
  "spec/write.cue"

run_case \
  "object-cache-write-duplicate-target-invalid" \
  "spec/object_cache_resolution.cue" \
  "spec/testdata/object_cache_write_duplicate_target_invalid.json" \
  "write: #ObjectWriteStripeCache" \
  "reject" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/layout.cue" \
  "spec/distribution.cue" \
  "spec/logical_object.cue" \
  "spec/write.cue"

run_case \
  "object-cache-write-duplicate-cache-invalid" \
  "spec/object_cache_resolution.cue" \
  "spec/testdata/object_cache_write_duplicate_cache_invalid.json" \
  "write: #ObjectWriteStripeCache" \
  "reject" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/layout.cue" \
  "spec/distribution.cue" \
  "spec/logical_object.cue" \
  "spec/write.cue"

run_case \
  "object-cache-write-out-of-layout-invalid" \
  "spec/object_cache_resolution.cue" \
  "spec/testdata/object_cache_write_out_of_layout_invalid.json" \
  "write: #ObjectWriteStripeCache" \
  "reject" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/layout.cue" \
  "spec/distribution.cue" \
  "spec/logical_object.cue" \
  "spec/write.cue"

run_case \
  "object-cache-sync-data-write-failed-invalid" \
  "spec/object_cache_resolution.cue" \
  "spec/testdata/object_cache_sync_data_write_failed_invalid.json" \
  "sync: #ObjectCacheSync" \
  "reject" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/layout.cue" \
  "spec/distribution.cue" \
  "spec/logical_object.cue" \
  "spec/write.cue"

run_case \
  "object-cache-sync-data-unrecoverable-invalid" \
  "spec/object_cache_resolution.cue" \
  "spec/testdata/object_cache_sync_data_unrecoverable_invalid.json" \
  "sync: #ObjectCacheSync" \
  "reject" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/layout.cue" \
  "spec/distribution.cue" \
  "spec/logical_object.cue" \
  "spec/write.cue"

run_case \
  "object-cache-sync-wrong-stripe0-version-invalid" \
  "spec/object_cache_resolution.cue" \
  "spec/testdata/object_cache_sync_wrong_stripe0_version_invalid.json" \
  "sync: #ObjectCacheSync" \
  "reject" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/layout.cue" \
  "spec/distribution.cue" \
  "spec/logical_object.cue" \
  "spec/write.cue"

run_case \
  "object-cache-sync-duplicate-data-stripe-invalid" \
  "spec/object_cache_resolution.cue" \
  "spec/testdata/object_cache_sync_duplicate_data_stripe_invalid.json" \
  "sync: #ObjectCacheSync" \
  "reject" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/layout.cue" \
  "spec/distribution.cue" \
  "spec/logical_object.cue" \
  "spec/write.cue"
run_case \
  "object-cache-initialize-cache-hit-valid" \
  "spec/object_cache_resolution.cue" \
  "spec/testdata/object_cache_initialize_cache_hit_valid.json" \
  "initialization: #ObjectInitializeCache" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/layout.cue" \
  "spec/distribution.cue" \
  "spec/logical_object.cue" \
  "spec/write.cue"

run_case \
  "object-cache-read-source-mismatch-invalid" \
  "spec/object_cache_resolution.cue" \
  "spec/testdata/object_cache_read_source_mismatch_invalid.json" \
  "read: #ObjectReadStripeCache" \
  "reject" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/layout.cue" \
  "spec/distribution.cue" \
  "spec/logical_object.cue" \
  "spec/write.cue"

run_case \
  "object-cache-read-not-retained-invalid" \
  "spec/object_cache_resolution.cue" \
  "spec/testdata/object_cache_read_not_retained_invalid.json" \
  "read: #ObjectReadStripeCache" \
  "reject" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/layout.cue" \
  "spec/distribution.cue" \
  "spec/logical_object.cue" \
  "spec/write.cue"

run_case \
  "object-cache-write-wrong-version-invalid" \
  "spec/object_cache_resolution.cue" \
  "spec/testdata/object_cache_write_wrong_version_invalid.json" \
  "write: #ObjectWriteStripeCache" \
  "reject" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/layout.cue" \
  "spec/distribution.cue" \
  "spec/logical_object.cue" \
  "spec/write.cue"

run_case \
  "object-cache-sync-uncached-data-invalid" \
  "spec/object_cache_resolution.cue" \
  "spec/testdata/object_cache_sync_uncached_data_invalid.json" \
  "sync: #ObjectCacheSync" \
  "reject" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/layout.cue" \
  "spec/distribution.cue" \
  "spec/logical_object.cue" \
  "spec/write.cue"

run_case \
  "object-cache-sync-wrong-data-version-invalid" \
  "spec/object_cache_resolution.cue" \
  "spec/testdata/object_cache_sync_wrong_data_version_invalid.json" \
  "sync: #ObjectCacheSync" \
  "reject" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/layout.cue" \
  "spec/distribution.cue" \
  "spec/logical_object.cue" \
  "spec/write.cue"
run_case \
  "object-cache-write-persisted-before-sync-invalid" \
  "spec/object_cache_resolution.cue" \
  "spec/testdata/object_cache_write_persisted_before_sync_invalid.json" \
  "write: #ObjectWriteStripeCache" \
  "reject" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/layout.cue" \
  "spec/distribution.cue" \
  "spec/logical_object.cue" \
  "spec/write.cue"
run_case \
  "cache-eviction-clean-unlocked-valid" \
  "spec/cache_lifecycle.cue" \
  "spec/testdata/cache_eviction_clean_unlocked_valid.json" \
  "eligibility: #CacheEvictionEligibility" \
  "pass"

run_case \
  "cache-eviction-dirty-invalid" \
  "spec/cache_lifecycle.cue" \
  "spec/testdata/cache_eviction_dirty_invalid.json" \
  "eligibility: #CacheEvictionEligibility" \
  "reject"

run_case \
  "cache-eviction-locked-invalid" \
  "spec/cache_lifecycle.cue" \
  "spec/testdata/cache_eviction_locked_invalid.json" \
  "eligibility: #CacheEvictionEligibility" \
  "reject"

run_case \
  "cache-memory-within-bound-valid" \
  "spec/cache_lifecycle.cue" \
  "spec/testdata/cache_memory_within_bound_valid.json" \
  "memory: #CacheMemoryBound" \
  "pass"

run_case \
  "cache-memory-over-bound-invalid" \
  "spec/cache_lifecycle.cue" \
  "spec/testdata/cache_memory_over_bound_invalid.json" \
  "memory: #CacheMemoryBound" \
  "reject"

run_case \
  "drive-control-state-valid" \
  "spec/drive_state.cue" \
  "spec/testdata/drive_control_state_valid.json" \
  "control: #DriveControlState" \
  "pass"

run_case \
  "drive-control-state-device-unavailable-valid" \
  "spec/drive_state.cue" \
  "spec/testdata/drive_control_state_device_unavailable_valid.json" \
  "control: #DriveControlState" \
  "pass"

run_case \
  "drive-control-state-filesystem-unavailable-valid" \
  "spec/drive_state.cue" \
  "spec/testdata/drive_control_state_filesystem_unavailable_valid.json" \
  "control: #DriveControlState" \
  "pass"

run_case \
  "drive-control-state-advisory-valid" \
  "spec/drive_state.cue" \
  "spec/testdata/drive_control_state_advisory_valid.json" \
  "control: #DriveControlState" \
  "pass"

run_case \
  "drive-control-state-smart-failed-valid" \
  "spec/drive_state.cue" \
  "spec/testdata/drive_control_state_smart_failed_valid.json" \
  "control: #DriveControlState" \
  "pass"

run_case \
  "drive-control-state-unavailable-invalid" \
  "spec/drive_state.cue" \
  "spec/testdata/drive_control_state_unavailable_invalid.json" \
  "control: #DriveControlState" \
  "reject"

run_case \
  "drive-control-state-cleanup-integration-valid" \
  "spec/cleanup_recovery.cue" \
  "spec/testdata/drive_control_state_cleanup_integration_valid.json" \
  $'control: #DriveControlState\nversion: #VersionCleanupEligibility & {permission: control.cleanupPermission}\nobjectCleanup: #DeletedObjectCleanupEligibility & {drivePermissions: [control.cleanupPermission]}' \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/distribution.cue" \
  "spec/drive_state.cue"

run_case \
  "cleanup-stripe-classification-valid" \
  "spec/cleanup_recovery.cue" \
  "spec/testdata/cleanup_stripe_classification_valid.json" \
  "classification: #StripeCleanupClassification" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/distribution.cue" \
  "spec/drive_state.cue"

run_case \
  "cleanup-out-of-range-stripe-old-version-valid" \
  "spec/cleanup_recovery.cue" \
  "spec/testdata/cleanup_out_of_range_stripe_old_version_valid.json" \
  "classification: #StripeCleanupClassification" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/distribution.cue" \
  "spec/drive_state.cue"

run_case \
  "cleanup-stripe0-classification-valid" \
  "spec/cleanup_recovery.cue" \
  "spec/testdata/cleanup_stripe0_classification_valid.json" \
  "classification: #StripeCleanupClassification" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/distribution.cue" \
  "spec/drive_state.cue"

run_case \
  "cleanup-stripe-classification-wrong-selected-invalid" \
  "spec/cleanup_recovery.cue" \
  "spec/testdata/cleanup_stripe_classification_wrong_selected_invalid.json" \
  "classification: #StripeCleanupClassification" \
  "reject" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/distribution.cue" \
  "spec/drive_state.cue"

run_case \
  "cleanup-active-version-not-candidate-invalid" \
  "spec/cleanup_recovery.cue" \
  "spec/testdata/cleanup_active_version_not_cleanup_candidate_invalid.json" \
  "decision: #VersionCleanupEligibility" \
  "reject" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/distribution.cue" \
  "spec/drive_state.cue"

run_case \
  "cleanup-version-old-eligible" \
  "spec/cleanup_recovery.cue" \
  "spec/testdata/cleanup_version_old_eligible_valid.json" \
  "decision: #VersionCleanupEligibility" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/distribution.cue" \
  "spec/drive_state.cue"

run_case \
  "cleanup-version-abnormal-recoverable-blocked" \
  "spec/cleanup_recovery.cue" \
  "spec/testdata/cleanup_version_abnormal_recoverable_blocked_valid.json" \
  "decision: #VersionCleanupEligibility" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/distribution.cue" \
  "spec/drive_state.cue"

run_case \
  "cleanup-version-abnormal-with-newer-recoverable-eligible" \
  "spec/cleanup_recovery.cue" \
  "spec/testdata/cleanup_version_abnormal_with_newer_recoverable_eligible_valid.json" \
  "decision: #VersionCleanupEligibility" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/distribution.cue" \
  "spec/drive_state.cue"

run_case \
  "cleanup-version-preserve-permission-denied-blocked" \
  "spec/cleanup_recovery.cue" \
  "spec/testdata/cleanup_version_preserve_permission_denied_blocked_valid.json" \
  "decision: #VersionCleanupEligibility" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/distribution.cue" \
  "spec/drive_state.cue"

run_case \
  "cleanup-out-of-range-stripe-old-cleanup-eligible" \
  "spec/cleanup_recovery.cue" \
  "spec/testdata/cleanup_out_of_range_stripe_old_cleanup_eligible_valid.json" \
  "decision: #VersionCleanupEligibility" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/distribution.cue" \
  "spec/drive_state.cue"

run_case \
  "cleanup-version-abnormal-unrecoverable-eligible" \
  "spec/cleanup_recovery.cue" \
  "spec/testdata/cleanup_version_abnormal_unrecoverable_eligible_valid.json" \
  "decision: #VersionCleanupEligibility" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/distribution.cue" \
  "spec/drive_state.cue"

run_case \
  "cleanup-version-without-lock-blocked" \
  "spec/cleanup_recovery.cue" \
  "spec/testdata/cleanup_version_without_lock_blocked_valid.json" \
  "decision: #VersionCleanupEligibility" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/distribution.cue" \
  "spec/drive_state.cue"

run_case \
  "cleanup-version-without-object-lock-blocked" \
  "spec/cleanup_recovery.cue" \
  "spec/testdata/cleanup_version_without_object_lock_blocked_valid.json" \
  "decision: #VersionCleanupEligibility" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/distribution.cue" \
  "spec/drive_state.cue"

run_case \
  "cleanup-version-unstable-watermark-blocked" \
  "spec/cleanup_recovery.cue" \
  "spec/testdata/cleanup_version_unstable_watermark_blocked_valid.json" \
  "decision: #VersionCleanupEligibility" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/distribution.cue" \
  "spec/drive_state.cue"

run_case \
  "cleanup-version-permission-denied-blocked" \
  "spec/cleanup_recovery.cue" \
  "spec/testdata/cleanup_version_permission_denied_blocked_valid.json" \
  "decision: #VersionCleanupEligibility" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/distribution.cue" \
  "spec/drive_state.cue"

run_case \
  "cleanup-deleted-object-eligible" \
  "spec/cleanup_recovery.cue" \
  "spec/testdata/cleanup_deleted_object_eligible_valid.json" \
  "objectCleanup: #DeletedObjectCleanupEligibility" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/distribution.cue" \
  "spec/drive_state.cue"

run_case \
  "cleanup-deleted-object-without-object-lock-blocked" \
  "spec/cleanup_recovery.cue" \
  "spec/testdata/cleanup_deleted_object_without_object_lock_blocked_valid.json" \
  "objectCleanup: #DeletedObjectCleanupEligibility" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/distribution.cue" \
  "spec/drive_state.cue"

run_case \
  "cleanup-deleted-object-open-handle-blocked" \
  "spec/cleanup_recovery.cue" \
  "spec/testdata/cleanup_deleted_object_open_handle_blocked_valid.json" \
  "objectCleanup: #DeletedObjectCleanupEligibility" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/distribution.cue" \
  "spec/drive_state.cue"

run_case \
  "cleanup-deleted-object-drive-denied-blocked" \
  "spec/cleanup_recovery.cue" \
  "spec/testdata/cleanup_deleted_object_drive_denied_blocked_valid.json" \
  "objectCleanup: #DeletedObjectCleanupEligibility" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/distribution.cue" \
  "spec/drive_state.cue"

run_case \
  "cleanup-deleted-object-header-unreadable-blocked" \
  "spec/cleanup_recovery.cue" \
  "spec/testdata/cleanup_deleted_object_header_unreadable_blocked_valid.json" \
  "objectCleanup: #DeletedObjectCleanupEligibility" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/distribution.cue" \
  "spec/drive_state.cue"

run_case \
  "cleanup-undeleted-object-protected" \
  "spec/cleanup_recovery.cue" \
  "spec/testdata/cleanup_undeleted_object_blocked_valid.json" \
  "objectCleanup: #DeletedObjectCleanupEligibility" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/distribution.cue" \
  "spec/drive_state.cue"

run_case \
  "cleanup-recovery-mirror-degraded" \
  "spec/cleanup_recovery.cue" \
  "spec/testdata/cleanup_recovery_mirror_degraded_valid.json" \
  "recovery: #StripeRecoveryState" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/distribution.cue" \
  "spec/drive_state.cue"

run_case \
  "cleanup-recovery-parity-data-only" \
  "spec/cleanup_recovery.cue" \
  "spec/testdata/cleanup_recovery_parity_data_only_valid.json" \
  "recovery: #StripeRecoveryState" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/distribution.cue" \
  "spec/drive_state.cue"

run_case \
  "cleanup-recovery-parity-reconstruct" \
  "spec/cleanup_recovery.cue" \
  "spec/testdata/cleanup_recovery_parity_reconstruct_valid.json" \
  "recovery: #StripeRecoveryState" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/distribution.cue" \
  "spec/drive_state.cue"

run_case \
  "cleanup-recovery-parity-unrecoverable" \
  "spec/cleanup_recovery.cue" \
  "spec/testdata/cleanup_recovery_parity_unrecoverable_valid.json" \
  "recovery: #StripeRecoveryState" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/distribution.cue" \
  "spec/drive_state.cue"

run_case \
  "cleanup-recovery-healthy" \
  "spec/cleanup_recovery.cue" \
  "spec/testdata/cleanup_recovery_healthy_valid.json" \
  "recovery: #StripeRecoveryState" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/distribution.cue" \
  "spec/drive_state.cue"

run_case \
  "cleanup-candidate-identity-valid" \
  "spec/cleanup_recovery.cue" \
  "spec/testdata/cleanup_candidate_identity_valid.json" \
  "candidate: #CleanupCandidateIdentity" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/distribution.cue" \
  "spec/drive_state.cue"

run_case \
  "cleanup-candidate-identity-invalid-method" \
  "spec/cleanup_recovery.cue" \
  "spec/testdata/cleanup_candidate_identity_invalid_method.json" \
  "candidate: #CleanupCandidateIdentity" \
  "reject" \
  "spec/object_namespace.cue" \
  "spec/physical_layout.cue" \
  "spec/distribution.cue" \
  "spec/drive_state.cue"

run_case \
  "concurrency-lock-path-valid" \
  "spec/concurrency.cue" \
  "spec/testdata/concurrency_lock_path_valid.json" \
  "analysis: #LockPathIntegrity" \
  "pass" \
  "spec/object_namespace.cue"

run_case \
  "concurrency-lock-dependency-cycle" \
  "spec/concurrency.cue" \
  "spec/testdata/concurrency_lock_dependency_cycle_invalid.json" \
  "analysis: #LockPathIntegrity" \
  "reject" \
  "spec/object_namespace.cue"

run_case \
  "concurrency-lock-acquisition-partial-reacquire" \
  "spec/concurrency.cue" \
  "spec/testdata/concurrency_lock_acquisition_partial_reacquire_valid.json" \
  "analysis: #LockAcquisitionOrder" \
  "pass" \
  "spec/object_namespace.cue"

run_case \
  "concurrency-lock-version-only-acquisition" \
  "spec/concurrency.cue" \
  "spec/testdata/concurrency_lock_version_only_acquisition_valid.json" \
  "analysis: #LockAcquisitionOrder" \
  "pass" \
  "spec/object_namespace.cue"

run_case \
  "concurrency-lock-acquisition-parent-after-child" \
  "spec/concurrency.cue" \
  "spec/testdata/concurrency_lock_acquisition_parent_after_child_invalid.json" \
  "analysis: #LockAcquisitionOrder" \
  "reject" \
  "spec/object_namespace.cue"

run_case \
  "concurrency-lock-acquisition-inversion" \
  "spec/concurrency.cue" \
  "spec/testdata/concurrency_lock_acquisition_inversion_invalid.json" \
  "analysis: #LockAcquisitionOrder" \
  "reject" \
  "spec/object_namespace.cue"

run_case \
  "concurrency-version-lock-order-valid" \
  "spec/concurrency.cue" \
  "spec/testdata/concurrency_version_lock_order_valid.json" \
  "analysis: #LockAcquisitionOrder" \
  "pass" \
  "spec/object_namespace.cue"

run_case \
  "concurrency-version-lock-order-invalid" \
  "spec/concurrency.cue" \
  "spec/testdata/concurrency_version_lock_order_invalid.json" \
  "analysis: #LockAcquisitionOrder" \
  "reject" \
  "spec/object_namespace.cue"

run_case \
  "concurrency-lock-release-partial" \
  "spec/concurrency.cue" \
  "spec/testdata/concurrency_lock_release_partial_valid.json" \
  "analysis: #LockReleaseOrder" \
  "pass" \
  "spec/object_namespace.cue"

run_case \
  "concurrency-lock-release-grandchild-early" \
  "spec/concurrency.cue" \
  "spec/testdata/concurrency_lock_release_grandchild_early_invalid.json" \
  "analysis: #LockReleaseOrder" \
  "reject" \
  "spec/object_namespace.cue"

run_case \
  "concurrency-lock-release-not-held" \
  "spec/concurrency.cue" \
  "spec/testdata/concurrency_lock_release_not_held_invalid.json" \
  "analysis: #LockReleaseOrder" \
  "reject" \
  "spec/object_namespace.cue"

run_case \
  "concurrency-lock-release-order-inversion" \
  "spec/concurrency.cue" \
  "spec/testdata/concurrency_lock_release_order_inversion_invalid.json" \
  "analysis: #LockReleaseOrder" \
  "reject" \
  "spec/object_namespace.cue"

run_case \
  "concurrency-lock-release-parent-early" \
  "spec/concurrency.cue" \
  "spec/testdata/concurrency_lock_release_parent_early_invalid.json" \
  "analysis: #LockReleaseOrder" \
  "reject" \
  "spec/object_namespace.cue"

run_case \
  "concurrency-multiple-version-locks" \
  "spec/concurrency.cue" \
  "spec/testdata/concurrency_multiple_version_locks_valid.json" \
  "analysis: #DataConsistencyConcurrency" \
  "pass" \
  "spec/object_namespace.cue"

run_case \
  "concurrency-write-commit-lock-scope-valid" \
  "spec/concurrency.cue" \
  "spec/testdata/concurrency_write_commit_lock_scope_valid.json" \
  "analysis: #WriteCommitLockScope" \
  "pass" \
  "spec/object_namespace.cue"

run_case \
  "concurrency-write-commit-lock-scope-missing-version-invalid" \
  "spec/concurrency.cue" \
  "spec/testdata/concurrency_write_commit_lock_scope_missing_version_invalid.json" \
  "analysis: #WriteCommitLockScope" \
  "reject" \
  "spec/object_namespace.cue"

run_case \
  "concurrency-write-commit-lock-scope-released-early-invalid" \
  "spec/concurrency.cue" \
  "spec/testdata/concurrency_write_commit_lock_scope_released_early_invalid.json" \
  "analysis: #WriteCommitLockScope" \
  "reject" \
  "spec/object_namespace.cue"

run_case \
  "concurrency-write-commit-lock-scope-empty-invalid" \
  "spec/concurrency.cue" \
  "spec/testdata/concurrency_write_commit_lock_scope_empty_invalid.json" \
  "analysis: #WriteCommitLockScope" \
  "reject" \
  "spec/object_namespace.cue"

run_case \
  "concurrency-mutation-without-lock-invalid" \
  "spec/concurrency.cue" \
  "spec/testdata/concurrency_mutation_without_lock_invalid.json" \
  "analysis: #DataConsistencyConcurrency" \
  "reject" \
  "spec/object_namespace.cue"

run_case \
  "concurrency-write-cleanup-same-version-shared-lock" \
  "spec/concurrency.cue" \
  "spec/testdata/concurrency_write_cleanup_same_version_shared_lock_valid.json" \
  "analysis: #ConcurrentMutationSafety" \
  "pass" \
  "spec/object_namespace.cue"

run_case \
  "concurrency-write-cleanup-object-lock-only" \
  "spec/concurrency.cue" \
  "spec/testdata/concurrency_write_cleanup_object_lock_only_invalid.json" \
  "analysis: #ConcurrentMutationSafety" \
  "reject" \
  "spec/object_namespace.cue"

run_case \
  "concurrency-stripe-scope-contains-version" \
  "spec/concurrency.cue" \
  "spec/testdata/concurrency_stripe_scope_contains_version_invalid.json" \
  "analysis: #ConcurrentMutationSafety" \
  "reject" \
  "spec/object_namespace.cue"

run_case \
  "concurrency-object-scope-contains-version" \
  "spec/concurrency.cue" \
  "spec/testdata/concurrency_object_scope_contains_version_invalid.json" \
  "analysis: #ConcurrentMutationSafety" \
  "reject" \
  "spec/object_namespace.cue"

run_case \
  "concurrency-distinct-versions" \
  "spec/concurrency.cue" \
  "spec/testdata/concurrency_distinct_versions_valid.json" \
  "analysis: #ConcurrentMutationSafety" \
  "pass" \
  "spec/object_namespace.cue"

run_case \
  "placement-drive-unavailable-invalid" \
  "spec/placement.cue" \
  "spec/testdata/placement_drive_unavailable_invalid.json" \
  "placement: #StripePlacementCapacity" \
  "reject" \
  "spec/layout.cue" \
  "spec/physical_layout.cue" \
  "spec/drive_state.cue"

run_case \
  "placement-zero-capacity-invalid" \
  "spec/placement.cue" \
  "spec/testdata/placement_zero_capacity_invalid.json" \
  "placement: #StripePlacementCapacity" \
  "reject" \
  "spec/layout.cue" \
  "spec/physical_layout.cue" \
  "spec/drive_state.cue"

run_case \
  "placement-insufficient-capacity-invalid" \
  "spec/placement.cue" \
  "spec/testdata/placement_insufficient_capacity_invalid.json" \
  "placement: #StripePlacementCapacity" \
  "reject" \
  "spec/layout.cue" \
  "spec/physical_layout.cue" \
  "spec/drive_state.cue"

run_case \
  "placement-capacity-with-reservation-valid" \
  "spec/placement.cue" \
  "spec/testdata/placement_capacity_with_reservation_valid.json" \
  "placement: #StripePlacementCapacity" \
  "pass" \
  "spec/layout.cue" \
  "spec/physical_layout.cue" \
  "spec/drive_state.cue"

run_case \
  "placement-old-version-retained-valid" \
  "spec/placement.cue" \
  "spec/testdata/placement_old_version_retained_valid.json" \
  "plan: #VersionPlacementPlan" \
  "pass" \
  "spec/layout.cue" \
  "spec/physical_layout.cue" \
  "spec/drive_state.cue"

run_case \
  "placement-aggregate-capacity-understated-invalid" \
  "spec/placement.cue" \
  "spec/testdata/placement_aggregate_capacity_understated_invalid.json" \
  "plan: #VersionPlacementPlan" \
  "reject" \
  "spec/layout.cue" \
  "spec/physical_layout.cue" \
  "spec/drive_state.cue"

run_case \
  "placement-old-version-released-before-commit-invalid" \
  "spec/placement.cue" \
  "spec/testdata/placement_old_version_released_before_commit_invalid.json" \
  "plan: #VersionPlacementPlan" \
  "reject" \
  "spec/layout.cue" \
  "spec/physical_layout.cue" \
  "spec/drive_state.cue"

run_case \
  "placement-write-failure-distinct-valid" \
  "spec/placement.cue" \
  "spec/testdata/placement_write_failure_distinct_valid.json" \
  "outcome: #PlacementWriteOutcome" \
  "pass" \
  "spec/layout.cue" \
  "spec/physical_layout.cue" \
  "spec/drive_state.cue"


run_case \
  "placement-aborted-partial-write-reservation-valid" \
  "spec/placement.cue" \
  "spec/testdata/placement_aborted_partial_write_reservation_valid.json" \
  "plan: #VersionPlacementPlan" \
  "pass" \
  "spec/layout.cue" \
  "spec/physical_layout.cue" \
  "spec/drive_state.cue"

run_case \
  "placement-aborted-old-version-released-invalid" \
  "spec/placement.cue" \
  "spec/testdata/placement_aborted_old_version_released_invalid.json" \
  "plan: #VersionPlacementPlan" \
  "reject" \
  "spec/layout.cue" \
  "spec/physical_layout.cue" \
  "spec/drive_state.cue"

run_case \
  "placement-capacity-rejected-before-write-valid" \
  "spec/placement.cue" \
  "spec/testdata/placement_capacity_rejected_before_write_valid.json" \
  "outcome: #PlacementWriteOutcome" \
  "pass" \
  "spec/layout.cue" \
  "spec/physical_layout.cue" \
  "spec/drive_state.cue"

run_case \
  "placement-committed-version-unchanged-valid" \
  "spec/placement.cue" \
  "spec/testdata/placement_committed_version_unchanged_valid.json" \
  "comparison: #CommittedVersionPlacementImmutable" \
  "pass" \
  "spec/layout.cue" \
  "spec/physical_layout.cue" \
  "spec/drive_state.cue"

run_case \
  "placement-committed-write-capacity-unaccounted-reservation-valid" \
  "spec/placement.cue" \
  "spec/testdata/placement_committed_write_capacity_unaccounted_reservation_valid.json" \
  "comparison: #CommittedVersionPlacementImmutable" \
  "pass" \
  "spec/layout.cue" \
  "spec/physical_layout.cue" \
  "spec/drive_state.cue"

run_case \
  "placement-committed-write-capacity-unaccounted-reservation-invalid" \
  "spec/placement.cue" \
  "spec/testdata/placement_committed_write_capacity_unaccounted_reservation_invalid.json" \
  "comparison: #CommittedVersionPlacementImmutable" \
  "reject" \
  "spec/layout.cue" \
  "spec/physical_layout.cue" \
  "spec/drive_state.cue"

run_case \
  "placement-committed-version-changed-invalid" \
  "spec/placement.cue" \
  "spec/testdata/placement_committed_version_changed_invalid.json" \
  "comparison: #CommittedVersionPlacementImmutable" \
  "reject" \
  "spec/layout.cue" \
  "spec/physical_layout.cue" \
  "spec/drive_state.cue"

run_case \
  "placement-new-version-new-drive-set-valid" \
  "spec/placement.cue" \
  "spec/testdata/placement_new_version_new_drive_set_valid.json" \
  "comparison: #CommittedVersionPlacementImmutable" \
  "pass" \
  "spec/layout.cue" \
  "spec/physical_layout.cue" \
  "spec/drive_state.cue"

run_case \
  "placement-reservation-admission-valid" \
  "spec/placement.cue" \
  "spec/testdata/placement_reservation_admission_valid.json" \
  "reservation: #PlacementReservationAdmission" \
  "pass" \
  "spec/layout.cue" \
  "spec/physical_layout.cue" \
  "spec/drive_state.cue"

run_case \
  "placement-reservation-rejection-atomic-valid" \
  "spec/placement.cue" \
  "spec/testdata/placement_reservation_rejection_atomic_valid.json" \
  "reservation: #PlacementReservationAdmission" \
  "pass" \
  "spec/layout.cue" \
  "spec/physical_layout.cue" \
  "spec/drive_state.cue"

run_case \
  "placement-reservation-partial-admission-invalid" \
  "spec/placement.cue" \
  "spec/testdata/placement_reservation_partial_admission_invalid.json" \
  "reservation: #PlacementReservationAdmission" \
  "reject" \
  "spec/layout.cue" \
  "spec/physical_layout.cue" \
  "spec/drive_state.cue"

run_case \
  "placement-reservation-duplicate-id-invalid" \
  "spec/placement.cue" \
  "spec/testdata/placement_reservation_duplicate_id_invalid.json" \
  "reservation: #PlacementReservationAdmission" \
  "reject" \
  "spec/layout.cue" \
  "spec/physical_layout.cue" \
  "spec/drive_state.cue"

run_case \
  "placement-reservation-unavailable-drive-invalid" \
  "spec/placement.cue" \
  "spec/testdata/placement_reservation_unavailable_drive_invalid.json" \
  "reservation: #PlacementReservationAdmission" \
  "reject" \
  "spec/layout.cue" \
  "spec/physical_layout.cue" \
  "spec/drive_state.cue"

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
  "lifecycle-scheduler-background-unit-blocks-foreground" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_scheduler_background_unit_blocks_foreground_valid.json" \
  "admission: #ExecutionAdmission" \
  "pass"

run_case \
  "lifecycle-scheduler-background-foreground-overlap-invalid" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_scheduler_background_mutual_exclusion_invalid.json" \
  "admission: #ExecutionAdmission" \
  "reject"

run_case \
  "lifecycle-failure-drive-zero-valid" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_failure_drive_zero_valid.json" \
  "condition: #SystemFailureCondition" \
  "pass"

run_case \
  "lifecycle-failure-single-drive-valid" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_failure_single_drive_valid.json" \
  "condition: #SystemFailureCondition" \
  "pass"

run_case \
  "lifecycle-failure-map-threshold-valid" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_failure_map_threshold_valid.json" \
  "condition: #SystemFailureCondition" \
  "pass"

run_case \
  "lifecycle-failure-map-below-threshold-valid" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_failure_map_below_threshold_valid.json" \
  "condition: #SystemFailureCondition" \
  "pass"

run_case \
  "lifecycle-failure-map-normal-nonzero-invalid" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_failure_map_normal_nonzero_invalid.json" \
  "condition: #SystemFailureCondition" \
  "reject"

run_case \
  "lifecycle-failure-map-entry-isolation-valid" \
  "spec/lifecycle.cue" \
  "spec/testdata/lifecycle_failure_map_entry_isolation_valid.json" \
  "condition: #SystemFailureCondition" \
  "pass"

run_case \
  "concurrency-public-api-valid" \
  "spec/concurrency.cue" \
  "spec/testdata/concurrency_public_api_valid.json" \
  "operation: #PublicAPIOperation" \
  "pass" \
  "spec/object_namespace.cue"

run_case \
  "concurrency-public-api-missing-contract-invalid" \
  "spec/concurrency.cue" \
  "spec/testdata/concurrency_public_api_missing_contract_invalid.json" \
  "operation: #PublicAPIOperation" \
  "reject" \
  "spec/object_namespace.cue"

run_case \
  "concurrency-public-api-missing-mock-invalid" \
  "spec/concurrency.cue" \
  "spec/testdata/concurrency_public_api_missing_mock_invalid.json" \
  "operation: #PublicAPIOperation" \
  "reject" \
  "spec/object_namespace.cue"

run_case \
  "concurrency-public-api-missing-lock-protocol-invalid" \
  "spec/concurrency.cue" \
  "spec/testdata/concurrency_public_api_missing_lock_protocol_invalid.json" \
  "operation: #PublicAPIOperation" \
  "reject" \
  "spec/object_namespace.cue"

run_case \
  "concurrency-public-api-missing-caller-precondition-invalid" \
  "spec/concurrency.cue" \
  "spec/testdata/concurrency_public_api_missing_caller_precondition_invalid.json" \
  "operation: #PublicAPIOperation" \
  "reject" \
  "spec/object_namespace.cue"

run_case \
  "concurrency-public-api-missing-concurrency-invalid" \
  "spec/concurrency.cue" \
  "spec/testdata/concurrency_public_api_missing_concurrency_invalid.json" \
  "operation: #PublicAPIOperation" \
  "reject" \
  "spec/object_namespace.cue"

run_case \
  "concurrency-public-api-missing-failure-injection-invalid" \
  "spec/concurrency.cue" \
  "spec/testdata/concurrency_public_api_missing_failure_injection_invalid.json" \
  "operation: #PublicAPIOperation" \
  "reject" \
  "spec/object_namespace.cue"

run_case \
  "concurrency-public-api-catalog-valid" \
  "spec/concurrency.cue" \
  "spec/testdata/concurrency_public_api_catalog_valid.json" \
  "catalog: #PublicAPICatalog" \
  "pass" \
  "spec/object_namespace.cue"

run_case \
  "concurrency-public-api-catalog-duplicate-id-invalid" \
  "spec/concurrency.cue" \
  "spec/testdata/concurrency_public_api_catalog_duplicate_id_invalid.json" \
  "catalog: #PublicAPICatalog" \
  "reject" \
  "spec/object_namespace.cue"

run_case \
  "concurrency-public-api-catalog-duplicate-name-invalid" \
  "spec/concurrency.cue" \
  "spec/testdata/concurrency_public_api_catalog_duplicate_name_invalid.json" \
  "catalog: #PublicAPICatalog" \
  "reject" \
  "spec/object_namespace.cue"

run_case \
  "concurrency-public-api-operation-caller-scope-invalid" \
  "spec/concurrency.cue" \
  "spec/testdata/concurrency_public_api_operation_caller_scope_invalid.json" \
  "requirement: #PublicAPILockRequirement" \
  "reject" \
  "spec/object_namespace.cue"

run_case \
  "concurrency-public-api-caller-physical-lifetime-invalid" \
  "spec/concurrency.cue" \
  "spec/testdata/concurrency_public_api_caller_physical_lifetime_invalid.json" \
  "requirement: #PublicAPILockRequirement" \
  "reject" \
  "spec/object_namespace.cue"

run_case \
  "public-api-contracts-valid" \
  "spec/concurrency.cue" \
  "spec/public_api_contracts.json" \
  "catalog: #PublicAPICatalog" \
  "pass" \
  "spec/object_namespace.cue" \
  "spec/public_api_contracts.cue"

run_case \
  "api-lock-contract-invalid-stripe-scope" \
  "spec/api_lock_contracts.cue" \
  "spec/testdata/api_lock_contract_invalid_stripe_scope.json" \
  "contract: #APILockContract" \
  "reject"

run_case \
  "api-lock-contract-protected-data-mismatch" \
  "spec/api_lock_contracts.cue" \
  "spec/testdata/api_lock_contract_protected_data_mismatch_invalid.json" \
  "requirement: #APILockRequirement" \
  "reject"

run_case \
  "api-lock-contract-shared-or-exclusive-without-condition" \
  "spec/api_lock_contracts.cue" \
  "spec/testdata/api_lock_contract_shared_or_exclusive_without_condition_invalid.json" \
  "requirement: #APILockRequirement" \
  "reject"

run_case \
  "api-lock-contract-duplicate-target" \
  "spec/api_lock_contracts.cue" \
  "spec/testdata/api_lock_contract_duplicate_target_invalid.json" \
  "contract: #APILockContract" \
  "reject"

run_case \
  "api-lock-contract-delegate-with-own-lock" \
  "spec/api_lock_contracts.cue" \
  "spec/testdata/api_lock_contract_delegate_with_own_lock_invalid.json" \
  "contract: #APILockContract" \
  "reject"

run_case \
  "api-lock-catalog-incomplete" \
  "spec/api_lock_contracts.cue" \
  "spec/testdata/api_lock_catalog_incomplete_invalid.json" \
  "lockCatalog: #APILockCatalog & {inventory: catalog.inventory}" \
  "reject" \
  "spec/public_api_inventory.cue" \
  "spec/public_api_inventory.json"

run_case \
  "public-api-test-coverage-catalog" \
  "spec/public_api_contracts.cue" \
  "spec/public_api_contracts.json" \
  "catalog: #PublicAPICatalog" \
  "pass" \
  "spec/concurrency.cue" \
  "spec/object_namespace.cue"

run_case \
  "distribution-read-only-map-snapshot" \
  "spec/api_lock_contracts.cue" \
  "spec/testdata/distribution_read_only_map_snapshot_valid.json" \
  "requirement: #DistributionReadOnlyMapSnapshot" \
  "pass" \
  "spec/public_api_inventory.cue"

run_case \
  "public-api-lock-contracts-complete" \
  "spec/api_lock_contracts.cue" \
  "spec/api_lock_contracts.json" \
  "lockCatalog: #APILockCatalog & {inventory: catalog.inventory}" \
  "pass" \
  "spec/public_api_inventory.cue" \
  "spec/public_api_inventory.json"

run_case \
  "public-api-symbol-inventory-duplicate-invalid" \
  "spec/public_api_inventory.cue" \
  "spec/testdata/public_api_inventory_duplicate_invalid.json" \
  "catalog: #PublicAPISymbolInventory" \
  "reject"

run_case \
  "public-api-symbol-inventory-valid" \
  "spec/public_api_inventory.cue" \
  "spec/public_api_inventory.json" \
  "catalog: #PublicAPISymbolInventory" \
  "pass"

# Keep the checked-in CUE inventory synchronized with exported Go operations.
(cd "$repo_root" && go run ./spec/cmd/public-api-inventory) > "$tmp_dir/public_api_inventory.json"
if cmp -s "$repo_root/spec/public_api_inventory.json" "$tmp_dir/public_api_inventory.json"; then
  echo "PASS: public-api-symbol-inventory-matches-go"
  ((passed += 1))
else
  echo "FAIL: public-api-symbol-inventory-matches-go" >&2
  diff -u "$repo_root/spec/public_api_inventory.json" "$tmp_dir/public_api_inventory.json" || true
  ((failed += 1))
fi

run_case \
  "concurrency-object-lock-group-valid" \
  "spec/concurrency.cue" \
  "spec/testdata/concurrency_object_lock_group_valid.json" \
  "group: #ObjectLockGroup" \
  "pass" \
  "spec/object_namespace.cue"

run_case \
  "concurrency-object-lock-group-invalid-order" \
  "spec/concurrency.cue" \
  "spec/testdata/concurrency_object_lock_group_invalid_order.json" \
  "group: #ObjectLockGroup" \
  "reject" \
  "spec/object_namespace.cue"

run_case \
  "concurrency-object-lock-group-invalid-merge" \
  "spec/concurrency.cue" \
  "spec/testdata/concurrency_object_lock_group_invalid_merge.json" \
  "group: #ObjectLockGroup" \
  "reject" \
  "spec/object_namespace.cue"

run_case \
  "orchestration-map-lock-catalog" \
  "spec/concurrency.cue" \
  "spec/testdata/orchestration_map_lock_catalog_valid.json" \
  "catalog: #OrchestrationMapLockCatalog" \
  "pass" \
  "spec/object_namespace.cue"

run_case \
  "cleanup-candidate-snapshot-lock-scope" \
  "spec/concurrency.cue" \
  "spec/testdata/cleanup_candidate_snapshot_lock_scope_valid.json" \
  "scope: #CleanupCandidateSnapshotLockScope" \
  "pass" \
  "spec/object_namespace.cue"

run_case \
  "orchestration-auxiliary-state-lock-catalog" \
  "spec/concurrency.cue" \
  "spec/testdata/orchestration_auxiliary_state_lock_catalog_valid.json" \
  "catalog: #OrchestrationAuxiliaryStateLockCatalog" \
  "pass" \
  "spec/object_namespace.cue"

run_case \
  "hard-link-count-snapshot-valid" \
  "spec/concurrency.cue" \
  "spec/testdata/hard_link_count_snapshot_valid.json" \
  "snapshot: #HardLinkCountSnapshot" \
  "pass" \
  "spec/object_namespace.cue"

run_case \
  "hard-link-count-link-transition-valid" \
  "spec/concurrency.cue" \
  "spec/testdata/hard_link_count_link_transition_valid.json" \
  "transition: #HardLinkCountTransition" \
  "pass" \
  "spec/object_namespace.cue"

run_case \
  "hard-link-count-unlink-transition-valid" \
  "spec/concurrency.cue" \
  "spec/testdata/hard_link_count_unlink_transition_valid.json" \
  "transition: #HardLinkCountTransition" \
  "pass" \
  "spec/object_namespace.cue"

run_case \
  "placement-geometry-backed-plan-valid" \
  "spec/placement.cue" \
  "spec/testdata/placement_geometry_backed_plan_valid.json" \
  "plan: #GeometryBackedObjectPlacementPlan" \
  "pass" \
  "spec/layout.cue" \
  "spec/physical_layout.cue" \
  "spec/drive_state.cue"

run_case \
  "placement-resize-transition-valid" \
  "spec/placement.cue" \
  "spec/testdata/placement_resize_transition_valid.json" \
  "transition: #PlacementResizeTransition" \
  "pass" \
  "spec/layout.cue" \
  "spec/physical_layout.cue" \
  "spec/drive_state.cue"


run_case \
  "placement-resize-retain-changed-invalid" \
  "spec/placement.cue" \
  "spec/testdata/placement_resize_retain_changed_invalid.json" \
  "transition: #PlacementResizeTransition" \
  "reject" \
  "spec/layout.cue" \
  "spec/physical_layout.cue" \
  "spec/drive_state.cue"

run_case \
  "placement-geometry-backed-version-plan-valid" \
  "spec/placement.cue" \
  "spec/testdata/placement_geometry_backed_version_plan_valid.json" \
  "plan: #GeometryBackedVersionPlacementPlan" \
  "pass" \
  "spec/layout.cue" \
  "spec/physical_layout.cue" \
  "spec/drive_state.cue"


run_case \
  "placement-geometry-backed-version-plan-wrong-chunk-invalid" \
  "spec/placement.cue" \
  "spec/testdata/placement_geometry_backed_version_plan_wrong_chunk_invalid.json" \
  "plan: #GeometryBackedVersionPlacementPlan" \
  "reject" \
  "spec/layout.cue" \
  "spec/physical_layout.cue" \
  "spec/drive_state.cue"

run_case \
  "placement-geometry-backed-mirror-plan-valid" \
  "spec/placement.cue" \
  "spec/testdata/placement_geometry_backed_mirror_plan_valid.json" \
  "plan: #GeometryBackedObjectPlacementPlan" \
  "pass" \
  "spec/layout.cue" \
  "spec/physical_layout.cue" \
  "spec/drive_state.cue"

run_case \
  "placement-resize-release-before-commit-invalid" \
  "spec/placement.cue" \
  "spec/testdata/placement_resize_release_before_commit_invalid.json" \
  "transition: #PlacementResizeTransition" \
  "reject" \
  "spec/layout.cue" \
  "spec/physical_layout.cue" \
  "spec/drive_state.cue"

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
