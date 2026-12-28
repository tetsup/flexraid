package metrics

import (
	"context"
	"errors"
	"testing"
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
	}{
		{command: MetricsCommandManagement},
		{command: MetricsCommandStatus, wantHealth: true},
		{command: MetricsCommandDetailedStatus, wantDistribution: true, wantRuntime: true, wantIO: true},
		{command: MetricsCommandInspect, wantDistribution: true, wantRuntime: true, wantIO: true, wantCleanup: true, wantDetails: true},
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
