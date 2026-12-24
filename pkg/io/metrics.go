package io

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/tetsup/flexraid/pkg/metrics"
	"github.com/tetsup/flexraid/pkg/storage"
)

// Operation identifies one public physical I/O operation.
type Operation string

const (
	OperationRead        Operation = "Read"
	OperationWrite       Operation = "Write"
	OperationDelete      Operation = "Delete"
	OperationListChunks  Operation = "ListChunks"
	OperationScanHeaders Operation = "ScanHeaders"
	OperationPreserve    Operation = "Preserve"
	OperationSync        Operation = "Sync"
)

var metricOperations = [...]Operation{OperationRead, OperationWrite, OperationDelete, OperationListChunks, OperationScanHeaders, OperationPreserve, OperationSync}

// RecentOperationMetrics summarizes the most recent operations for one command.
type RecentOperationMetrics struct {
	ProcessedCount uint64
	SuccessCount   uint64
	FailureCount   uint64
	ReadErrorCount uint64
	TotalDuration  time.Duration
	MaxDuration    time.Duration
}

// OperationMetrics contains cumulative and recent counters for one operation.
type OperationMetrics struct {
	SuccessCount             uint64
	FailureCount             uint64
	ReadErrorCount           uint64
	UniqueReadErrorFileCount uint64
	TotalDuration            time.Duration
	Recent                   RecentOperationMetrics
}

// GetMetricsRequest requests a consistent in-memory metrics snapshot.
type GetMetricsRequest struct {
	Context context.Context
}

// GetMetricsResponse contains an independent snapshot for each I/O operation.
type GetMetricsResponse struct {
	Operations map[Operation]OperationMetrics
}

func (layer *IO) recordOperation(operation Operation, started time.Time, err error, readErrors uint64) {
	if layer.trace != nil {
		layer.trace.Record("IO."+string(operation), started, err)
	}
	layer.metricsMu.RLock()
	publisher, driveID := layer.metricsPublisher, layer.metricsDriveID
	layer.metricsMu.RUnlock()
	if publisher == nil {
		return
	}
	event := metrics.DomainOperationCompleted{Domain: metrics.DomainIO, Name: string(operation), DriveID: driveID, Duration: time.Since(started), Success: err == nil, ReadErrorCount: readErrors}
	if err != nil {
		event.ErrorType = fmt.Sprintf("%T", err)
	}
	if publishErr := publisher.Publish(context.Background(), event); publishErr != nil && !errors.Is(publishErr, metrics.ErrEventQueueClosed) {
		layer.logger.Error("publish IO metrics event failed", "operation", operation, "error", publishErr)
	}
}

func (layer *IO) recordReadErrorFile(operation Operation, key storage.FileKey) {
	layer.metricsMu.RLock()
	publisher, driveID := layer.metricsPublisher, layer.metricsDriveID
	layer.metricsMu.RUnlock()
	if publisher == nil {
		return
	}
	if err := publisher.Publish(context.Background(), metrics.IOReadErrorFileObserved{Operation: string(operation), DriveID: driveID, FileKey: key, OccurrenceCount: 1}); err != nil && !errors.Is(err, metrics.ErrEventQueueClosed) {
		layer.logger.Error("publish IO read-error event failed", "operation", operation, "error", err)
	}
}

// GetMetrics returns a consistent copy of the reducer-owned counters. The metrics
// query itself is excluded so that observing counters does not change them.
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
