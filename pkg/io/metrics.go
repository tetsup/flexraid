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
