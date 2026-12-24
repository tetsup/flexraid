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

func (layer *Management) snapshotOperationMetrics() (map[string]OperationMetrics, error) {
	if layer.metricsQueue == nil {
		return nil, errors.New("Management Metrics reducer is not initialized")
	}
	values, err := layer.metricsQueue.GetDomainOperations(metrics.DomainManagement, "")
	if err != nil {
		return nil, err
	}
	result := make(map[string]OperationMetrics, len(values))
	for name, value := range values {
		result[name] = OperationMetrics{SuccessCount: value.SuccessCount, FailureCount: value.FailureCount, TotalDuration: value.TotalDuration, Recent: RecentOperationMetrics{ProcessedCount: value.Recent.ProcessedCount, SuccessCount: value.Recent.SuccessCount, FailureCount: value.Recent.FailureCount, TotalDuration: value.Recent.TotalDuration, MaxDuration: value.Recent.MaxDuration}}
	}
	return result, nil
}

// GetMetrics reads Management diagnostics from the shared Metrics reducer.
func (layer *Management) GetMetrics(request GetMetricsRequest) (GetMetricsResponse, error) {
	if err := layer.admit(operationNatureObservation); err != nil {
		return GetMetricsResponse{}, err
	}
	if request.Context == nil {
		return GetMetricsResponse{}, errors.New("metrics context is required")
	}
	if err := request.Context.Err(); err != nil {
		return GetMetricsResponse{}, err
	}
	operations, err := layer.snapshotOperationMetrics()
	if err != nil {
		return GetMetricsResponse{}, err
	}
	return GetMetricsResponse{Operations: operations, BackgroundWorkers: layer.backgroundDispatcher.Metrics()}, nil
}
