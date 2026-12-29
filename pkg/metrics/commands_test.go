package metrics

import (
	"context"
	"errors"
	"testing"

	"github.com/tetsup/flexraid/pkg/shared"
)

func TestGetMetricsSelectsOnlyManagementCommandScope(t *testing.T) {
	inventory := NewInventory()
	if err := inventory.Initialize(nil); err != nil {
		t.Fatal(err)
	}
	queue, err := NewEventQueue(inventory, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	cases := []struct {
		command          MetricsCommand
		wantHealth       bool
		wantDistribution bool
		wantRuntime      bool
		wantIO           bool
		wantCleanup      bool
		wantDetails      bool
		wantWorkers      bool
		wantDriveRefs    bool
		wantNamespace    bool
	}{
		{command: MetricsCommandManagement, wantWorkers: true},
		{command: MetricsCommandStatus, wantHealth: true},
		{command: MetricsCommandDetailedStatus, wantDistribution: true, wantRuntime: true, wantIO: true, wantDriveRefs: true},
		{command: MetricsCommandInspect, wantDistribution: true, wantRuntime: true, wantIO: true, wantCleanup: true, wantDetails: true, wantDriveRefs: true, wantNamespace: true},
		{command: MetricsCommandRuntime, wantDistribution: true, wantRuntime: true},
	}
	for _, tc := range cases {
		t.Run(string(tc.command), func(t *testing.T) {
			got, queryErr := queue.GetMetrics(MetricsQuery{Context: ctx, Command: tc.command, DriveIDs: []string{"drive-a"}})
			if queryErr != nil {
				t.Fatal(queryErr)
			}
			if got.HealthIncluded != tc.wantHealth {
				t.Fatalf("health counters selected = %t, want %t", got.HealthIncluded, tc.wantHealth)
			}
			if got.DistributionIncluded != tc.wantDistribution {
				t.Fatalf("Distribution selected = %t, want %t", got.DistributionIncluded, tc.wantDistribution)
			}
			if got.RuntimeIncluded != tc.wantRuntime {
				t.Fatalf("Runtime selected = %t, want %t", got.RuntimeIncluded, tc.wantRuntime)
			}
			if got.IOIncluded != tc.wantIO {
				t.Fatalf("IO selected = (%v, %v), want %t", got.IOByDrive != nil, got.IOAggregate != nil, tc.wantIO)
			}
			if (got.CleanupCandidates != nil) != tc.wantCleanup {
				t.Fatalf("Cleanup candidates selected = %t, want %t", got.CleanupCandidates != nil, tc.wantCleanup)
			}
			if (got.DistributionDetails.Objects != nil || got.DistributionDetails.Orphans != nil) != tc.wantDetails {
				t.Fatalf("Distribution details selected = %+v, want %t", got.DistributionDetails, tc.wantDetails)
			}
			if (got.BackgroundWorkers != nil) != tc.wantWorkers {
				t.Fatalf("BackgroundWorker references selected = %t, want %t", got.BackgroundWorkers != nil, tc.wantWorkers)
			}
			if (got.DriveObservations != nil || got.DriveControlReferences != nil || got.CapacityDriveCount != 0 || got.CapacityAggregate != (shared.Capacity{})) != tc.wantDriveRefs {
				t.Fatalf("Drive references selected = (%t, %t, %d, %+v), want %t", got.DriveObservations != nil, got.DriveControlReferences != nil, got.CapacityDriveCount, got.CapacityAggregate, tc.wantDriveRefs)
			}
			if (got.Namespace.Objects != nil || got.Namespace.Warnings != nil) != tc.wantNamespace {
				t.Fatalf("Namespace references selected = %t, want %t", got.Namespace.Objects != nil || got.Namespace.Warnings != nil, tc.wantNamespace)
			}
		})
	}
}

func TestGetMetricsRejectsCanceledContext(t *testing.T) {
	inventory := NewInventory()
	if err := inventory.Initialize(nil); err != nil {
		t.Fatal(err)
	}
	queue, err := NewEventQueue(inventory, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := queue.GetMetrics(MetricsQuery{Context: ctx, Command: MetricsCommandManagement}); !errors.Is(err, context.Canceled) {
		t.Fatalf("GetMetrics error = %v, want context.Canceled", err)
	}
}

// MetricsContractTest: background-worker-state-changed
// MetricsEventContractTest: background-worker-state-changed
// MetricsContractTest: drive-observation-changed
// MetricsEventContractTest: drive-observation-changed
// MetricsContractTest: drive-control-reference-changed
// MetricsEventContractTest: drive-control-reference-changed
// MetricsContractTest: namespace-object-state-changed
// MetricsEventContractTest: orchestration-namespace-object-changed
func TestReferenceStateEventsFeedCommandSnapshots(t *testing.T) {
	inventory := NewInventory()
	if err := inventory.Initialize(nil); err != nil {
		t.Fatal(err)
	}
	queue, err := NewEventQueue(inventory, nil)
	if err != nil {
		t.Fatal(err)
	}
	go queue.Run(context.Background())
	t.Cleanup(func() {
		queue.Close()
		if err := queue.Wait(context.Background()); err != nil {
			t.Error(err)
		}
	})
	rootID, err := shared.NewObjectID()
	if err != nil {
		t.Fatal(err)
	}
	fileID, err := shared.NewObjectID()
	if err != nil {
		t.Fatal(err)
	}
	events := []Event{
		BackgroundWorkerStateChanged{ID: "cleanup", BasePriority: 200, EffectivePriority: 200, RunCount: 3, CompletedUnits: 2, Present: true},
		BackgroundWorkerStateChanged{ID: "cleanup", BasePriority: 200, EffectivePriority: 150, RunCount: 4, CompletedUnits: 3, Present: true},
		DriveObservationChanged{Observation: testDriveObservation("drive-a", "wwn-a", shared.Capacity{TotalBytes: 2000, FreeBytes: 1700, AvailableBytes: 1600}, true)},
		DriveObservationChanged{Observation: testDriveObservation("drive-a", "wwn-a", shared.Capacity{}, false)},
		DriveObservationChanged{Observation: testDriveObservation("drive-a", "wwn-a", shared.Capacity{TotalBytes: 2000, FreeBytes: 1700, AvailableBytes: 1600}, true)},
		DriveObservationChanged{Observation: testDriveObservation("drive-a", "wwn-a", shared.Capacity{TotalBytes: 2000, FreeBytes: 1700, AvailableBytes: 1600}, true)},
		DriveControlReferenceChanged{WWN: "drive-a", OperationalState: "Available", PlacementAvailableBytes: 600, SMARTHealthAssessment: "Healthy"},
		DriveControlReferenceChanged{WWN: "drive-a", OperationalState: "Available", PlacementAvailableBytes: 500, SMARTHealthAssessment: "Healthy"},
		OrchestrationNamespaceObjectChanged{Object: NamespaceObjectState{ObjectID: rootID, Kind: 2, Name: "", Present: true}},
		OrchestrationNamespaceObjectChanged{Object: NamespaceObjectState{ObjectID: fileID, ParentID: rootID, HasParent: true, Kind: 1, Name: "data", Size: 123, OpenCount: 1, OpenCountKnown: true, Present: true}},
		OrchestrationDirectoryEntryChanged{DirectoryEntryIdentity: DirectoryEntryIdentity{ParentID: rootID, Name: "data", ObjectID: fileID, ObjectKind: 1}, Present: true},
		OrchestrationNamespaceObjectChanged{Object: NamespaceObjectState{ObjectID: fileID, ParentID: rootID, HasParent: true, Kind: 1, Name: "renamed", Size: 124, Present: true}},
	}
	for _, event := range events {
		if err := queue.Publish(context.Background(), event); err != nil {
			t.Fatal(err)
		}
	}
	if err := queue.WaitIdle(context.Background()); err != nil {
		t.Fatal(err)
	}
	detailed, err := queue.GetMetrics(MetricsQuery{Context: context.Background(), Command: MetricsCommandDetailedStatus, DriveIDs: []string{"drive-a"}})
	if err != nil {
		t.Fatal(err)
	}
	if detailed.CapacityAggregate != (shared.Capacity{TotalBytes: 2000, FreeBytes: 1700, AvailableBytes: 1600}) || detailed.CapacityDriveCount != 1 {
		t.Fatalf("capacity aggregate = %+v / %d", detailed.CapacityAggregate, detailed.CapacityDriveCount)
	}
	if detailed.DriveObservations["drive-a"].Capacity.TotalBytes != 2000 || detailed.DriveControlReferences["drive-a"].PlacementAvailableBytes != 500 {
		t.Fatalf("drive reference snapshots = %+v / %+v", detailed.DriveObservations, detailed.DriveControlReferences)
	}
	management, err := queue.GetMetrics(MetricsQuery{Context: context.Background(), Command: MetricsCommandManagement})
	if err != nil {
		t.Fatal(err)
	}
	if len(management.BackgroundWorkers) != 1 || management.BackgroundWorkers[0].CompletedUnits != 3 || management.BackgroundWorkers[0].EffectivePriority != 150 {
		t.Fatalf("worker references = %+v", management.BackgroundWorkers)
	}
	inspection, err := queue.GetMetrics(MetricsQuery{Context: context.Background(), Command: MetricsCommandInspect})
	if err != nil {
		t.Fatal(err)
	}
	if inspection.Namespace.RootID != rootID || len(inspection.Namespace.Objects) != 2 {
		t.Fatalf("namespace snapshot = %+v", inspection.Namespace)
	}
	var inspectedFile *NamespaceObjectState
	for index := range inspection.Namespace.Objects {
		if inspection.Namespace.Objects[index].ObjectID == fileID {
			inspectedFile = &inspection.Namespace.Objects[index]
			break
		}
	}
	if inspectedFile == nil || !inspectedFile.Reachable || inspectedFile.OpenCount != 1 || inspectedFile.Name != "renamed" {
		t.Fatalf("updated Namespace file fact = %+v", inspectedFile)
	}
}

func TestLogicalCapacityProjectionUsesReducerDriveObservations(t *testing.T) {
	inventory := NewInventory()
	if err := inventory.Initialize(nil); err != nil {
		t.Fatal(err)
	}
	queue, err := NewEventQueue(inventory, nil)
	if err != nil {
		t.Fatal(err)
	}
	go queue.Run(context.Background())
	t.Cleanup(func() {
		queue.Close()
		if err := queue.Wait(context.Background()); err != nil {
			t.Error(err)
		}
	})
	driveIDs := []string{"drive-a", "drive-b", "drive-c", "drive-d"}
	for _, driveID := range driveIDs {
		event := DriveObservationChanged{Observation: testDriveObservation(driveID, driveID, shared.Capacity{TotalBytes: 4096 * 20, FreeBytes: 4096 * 15, AvailableBytes: 4096 * 10}, true)}
		if err := queue.Publish(context.Background(), event); err != nil {
			t.Fatal(err)
		}
	}
	if err := queue.WaitIdle(context.Background()); err != nil {
		t.Fatal(err)
	}
	snapshot, err := queue.GetMetrics(MetricsQuery{Context: context.Background(), Command: MetricsCommandDetailedStatus, DriveIDs: driveIDs})
	if err != nil {
		t.Fatal(err)
	}
	if !snapshot.LogicalCapacityAvailable || snapshot.LogicalFreeBytes != 15*4096 {
		t.Fatalf("logical capacity = %d available=%t error=%q", snapshot.LogicalFreeBytes, snapshot.LogicalCapacityAvailable, snapshot.LogicalCapacityError)
	}
	if snapshot.CapacityAggregate.TotalBytes != 4*4096*20 || snapshot.CapacityDriveCount != 4 {
		t.Fatalf("physical capacity aggregate = %+v count=%d", snapshot.CapacityAggregate, snapshot.CapacityDriveCount)
	}
}

func TestDriveObservationRemovalReversesCapacityAggregate(t *testing.T) {
	inventory := NewInventory()
	if err := inventory.Initialize(nil); err != nil {
		t.Fatal(err)
	}
	queue, err := NewEventQueue(inventory, nil)
	if err != nil {
		t.Fatal(err)
	}
	go queue.Run(context.Background())
	t.Cleanup(func() {
		queue.Close()
		if err := queue.Wait(context.Background()); err != nil {
			t.Error(err)
		}
	})
	observation := testDriveObservation("drive-a", "wwn-a", shared.Capacity{TotalBytes: 1000, FreeBytes: 700, AvailableBytes: 600}, true)
	if err := queue.Publish(context.Background(), DriveObservationChanged{Observation: observation}); err != nil {
		t.Fatal(err)
	}
	if err := queue.WaitIdle(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := queue.Publish(context.Background(), DriveObservationChanged{Observation: DriveObservation{DriveID: "drive-a", WWN: "wwn-a", Present: false}}); err != nil {
		t.Fatal(err)
	}
	if err := queue.WaitIdle(context.Background()); err != nil {
		t.Fatal(err)
	}
	snapshot, err := queue.GetMetrics(MetricsQuery{Context: context.Background(), Command: MetricsCommandDetailedStatus, DriveIDs: []string{"drive-a"}})
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.CapacityAggregate != (shared.Capacity{}) || snapshot.CapacityDriveCount != 0 || len(snapshot.DriveObservations) != 0 {
		t.Fatalf("removed drive left capacity state: %+v / %d / %+v", snapshot.CapacityAggregate, snapshot.CapacityDriveCount, snapshot.DriveObservations)
	}
}

func testDriveObservation(driveID, wwn string, capacity shared.Capacity, capacityAvailable bool) DriveObservation {
	unknownString := DeviceObservationValue[string]{State: DeviceObservationUnknown}
	unknownBool := DeviceObservationValue[bool]{State: DeviceObservationUnknown}
	unknownFloat := DeviceObservationValue[float64]{State: DeviceObservationUnknown}
	return DriveObservation{DriveID: driveID, WWN: wwn, Capacity: capacity, CapacityAvailable: capacityAvailable, Model: unknownString, MediaType: unknownString, HasSpindle: unknownBool, SMARTHealth: unknownString, TemperatureC: unknownFloat, SpinState: unknownString, PowerState: unknownString, Present: true}
}
