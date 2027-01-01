package management

import (
	"context"
	"errors"
	"syscall"
	"testing"

	"github.com/tetsup/flexraid/pkg/orchestration"
)

func TestLifecycleAdmissionMatchesCUEOperationProfiles(t *testing.T) {
	phases := []LifecyclePhase{
		LifecycleInitializing,
		LifecycleReady,
		LifecycleCacheLimited,
		LifecycleDraining,
		LifecycleMaintenance,
		LifecycleFailed,
	}
	profiles := map[operationNature][]LifecyclePhase{
		operationNaturePOSIX:                 {LifecycleReady, LifecycleCacheLimited},
		operationNatureCacheRead:             {LifecycleReady, LifecycleCacheLimited},
		operationNatureBookkeeping:           {LifecycleReady, LifecycleCacheLimited, LifecycleDraining, LifecycleMaintenance, LifecycleFailed},
		operationNatureStatus:                phases,
		operationNatureObservation:           {LifecycleReady, LifecycleCacheLimited, LifecycleDraining, LifecycleMaintenance, LifecycleFailed},
		operationNatureAudit:                 {LifecycleReady, LifecycleMaintenance, LifecycleFailed},
		operationNatureMaintenanceRequest:    {LifecycleReady, LifecycleCacheLimited, LifecycleDraining, LifecycleMaintenance, LifecycleFailed},
		operationNatureReinitialize:          {LifecycleMaintenance},
		operationNatureStop:                  phases,
		operationNatureCleanupExecution:      {LifecycleReady},
		operationNatureCleanupPolicyMutation: {LifecycleReady, LifecycleCacheLimited, LifecycleDraining, LifecycleMaintenance, LifecycleFailed},
		operationNatureTaskControl:           {LifecycleReady, LifecycleCacheLimited, LifecycleDraining, LifecycleMaintenance, LifecycleFailed},
		operationNatureOrchestrationCleanup:  {LifecycleReady, LifecycleCacheLimited},
		operationNatureManagementBackground:  {LifecycleReady},
		operationNatureRecovery:              {LifecycleMaintenance},
		operationNatureScrub:                 {LifecycleMaintenance},
	}
	for nature, allowedPhases := range profiles {
		allowed := make(map[LifecyclePhase]bool, len(allowedPhases))
		for _, phase := range allowedPhases {
			allowed[phase] = true
		}
		for _, phase := range phases {
			want := allowed[phase]
			got := admissionErrno(phase, nature)
			if want && got != 0 {
				t.Errorf("%s in phase %d rejected with %v", nature, phase, got)
			}
			if !want {
				wantErrno := syscall.EBUSY
				if phase == LifecycleFailed && (nature == operationNaturePOSIX || nature == operationNatureCleanupExecution) {
					wantErrno = syscall.EIO
				}
				if got != wantErrno {
					t.Errorf("%s in phase %d errno = %v, want %v", nature, phase, got, wantErrno)
				}
			}
		}
	}
}

func TestInitializingStatusIsLifecycleOnlyAndOtherOperationsAreRejected(t *testing.T) {
	layer, err := New(NewRequest{
		Config:         Config{Disks: []DriveConfig{{Root: t.TempDir(), Mountpoint: t.TempDir(), WWN: "wwn-admission"}}},
		Initialization: InitializationTaskFunc(func(context.Context) (bool, error) { return true, nil }),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	status, err := layer.GetStatus(GetStatusRequest{Context: ctx})
	if err != nil {
		t.Fatal(err)
	}
	if status.Lifecycle != LifecycleInitializing || status.Level != "" || status.Operations != nil || status.DistributionAvailable || status.DistributionError != "" {
		t.Fatalf("Initializing Status leaked non-lifecycle information: %+v", status)
	}

	checks := []struct {
		name string
		err  error
	}{
		{"POSIX", func() error { _, err := layer.Create(orchestration.CreateRequest{Context: ctx}); return err }()},
		{"DetailedStatus", func() error { _, err := layer.GetDetailedStatus(GetDetailedStatusRequest{Context: ctx}); return err }()},
		{"Inspect", func() error { _, err := layer.Inspect(InspectRequest{Context: ctx}); return err }()},
		{"Metrics", func() error { _, err := layer.GetMetrics(GetMetricsRequest{Context: ctx}); return err }()},
		{"StartTrace", func() error { _, err := layer.StartTrace(StartTraceRequest{Context: ctx}); return err }()},
		{"GetTrace", func() error { _, err := layer.GetTrace(GetTraceRequest{Context: ctx}); return err }()},
		{"CleanupPolicyMutation", func() error {
			_, err := layer.SetDriveDeprecatedVersionDeletionPermission(SetDriveDeprecatedVersionDeletionPermissionRequest{Context: ctx})
			return err
		}()},
	}
	for _, check := range checks {
		if !errors.Is(check.err, syscall.EBUSY) {
			t.Errorf("%s during initialization error = %v, want EBUSY", check.name, check.err)
		}
	}
}
