package io

import (
	"errors"
	"github.com/tetsup/flexraid/pkg/metrics"
	"time"
)

func (layer *IO) GetMetrics(request GetMetricsRequest) (response GetMetricsResponse, err error) {
	started := operationStarted()
	defer func() {
		logResult(layer.logger, "GetMetrics", err, "duration", time.Since(started))
	}()

	if request.Context == nil {
		return response, errors.New("metrics context is required")
	}
	if err = request.Context.Err(); err != nil {
		return response, err
	}
	layer.metricsMu.RLock()
	publisher, driveID := layer.metricsPublisher, layer.metricsDriveID
	layer.metricsMu.RUnlock()
	provider, ok := publisher.(metrics.DomainMetricsProvider)
	if !ok {
		return response, errors.New("IO Metrics reducer is not connected")
	}
	operations, snapshotErr := provider.GetDomainOperations(metrics.DomainIO, driveID)
	if snapshotErr != nil {
		return response, snapshotErr
	}
	response.Operations = make(map[Operation]OperationMetrics, len(metricOperations))
	for _, operation := range metricOperations {
		response.Operations[operation] = OperationMetrics{}
	}
	for name, value := range operations {
		response.Operations[Operation(name)] = OperationMetrics{SuccessCount: value.SuccessCount, FailureCount: value.FailureCount, ReadErrorCount: value.ReadErrorCount, UniqueReadErrorFileCount: value.UniqueReadErrorFileCount, TotalDuration: value.TotalDuration, Recent: RecentOperationMetrics{ProcessedCount: value.Recent.ProcessedCount, SuccessCount: value.Recent.SuccessCount, FailureCount: value.Recent.FailureCount, ReadErrorCount: value.Recent.ReadErrorCount, TotalDuration: value.Recent.TotalDuration, MaxDuration: value.Recent.MaxDuration}}
	}
	return response, nil
}
