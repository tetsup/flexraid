package management

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/tetsup/flexraid/pkg/metrics"
)

type OperationMetrics struct {
	SuccessCount  uint64
	FailureCount  uint64
	TotalDuration time.Duration
	Recent        RecentOperationMetrics
}
type RecentOperationMetrics struct {
	ProcessedCount uint64
	SuccessCount   uint64
	FailureCount   uint64
	TotalDuration  time.Duration
	MaxDuration    time.Duration
}
type GetMetricsRequest struct{ Context context.Context }
type GetMetricsResponse struct {
	Operations        map[string]OperationMetrics
	BackgroundWorkers []BackgroundWorkerMetrics
}

func (layer *Management) recordOperation(name string, started time.Time, err error) {
	if layer.metricsQueue != nil {
		event := metrics.DomainOperationCompleted{Domain: metrics.DomainManagement, Name: name, Duration: time.Since(started), Success: err == nil}
		if err != nil {
			event.ErrorType = fmt.Sprintf("%T", err)
		}
		if publishErr := layer.metricsQueue.Publish(context.Background(), event); publishErr != nil && !errors.Is(publishErr, metrics.ErrEventQueueClosed) {
			slog.Error("publish Management metrics event failed", "operation", name, "error", publishErr)
		}
	}
	if layer.trace != nil {
		layer.trace.Record(name, started, err)
	}
}

// GetMetrics reads Management diagnostics from the shared Metrics reducer.
func (layer *Management) GetMetrics(request GetMetricsRequest) (GetMetricsResponse, error) {
	if err := layer.admit(operationNatureObservation); err != nil {
		return GetMetricsResponse{}, err
	}
	if request.Context == nil {
		return GetMetricsResponse{}, errors.New("metrics context is required")
	}
	if layer.metricsQueue == nil {
		return GetMetricsResponse{}, errors.New("Management Metrics reducer is not initialized")
	}
	if err := request.Context.Err(); err != nil {
		return GetMetricsResponse{}, err
	}
	snapshot, err := layer.metricsQueue.GetMetrics(metrics.MetricsQuery{Context: request.Context, Command: metrics.MetricsCommandManagement})
	if err != nil {
		return GetMetricsResponse{}, err
	}
	operations := managementOperationsFromMetrics(snapshot.ManagementOperations)
	workers := make([]BackgroundWorkerMetrics, 0, len(snapshot.BackgroundWorkers))
	for _, state := range snapshot.BackgroundWorkers {
		workers = append(workers, BackgroundWorkerMetrics{
			ID: BackgroundWorkerID(state.ID), BasePriority: state.BasePriority, EffectivePriority: state.EffectivePriority,
			DeferredToTail: state.DeferredToTail, RunCount: state.RunCount, CompletedUnits: state.CompletedUnits,
			NoWorkCount: state.NoWorkCount, FailureCount: state.FailureCount, ConsecutiveFailures: state.ConsecutiveFailures,
			TotalDuration: state.TotalDuration, LastDuration: state.LastDuration, LastRunAt: state.LastRunAt, LastError: state.LastError,
		})
	}
	return GetMetricsResponse{Operations: operations, BackgroundWorkers: workers}, nil
}
