package io

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/tetsup/flexraid/pkg/metrics"
	"github.com/tetsup/flexraid/pkg/storage"
)

const recentOperationLimit = 1000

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

var metricOperations = [...]Operation{
	OperationRead,
	OperationWrite,
	OperationDelete,
	OperationListChunks,
	OperationScanHeaders,
	OperationPreserve,
	OperationSync,
}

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

type operationSample struct {
	success        bool
	readErrorCount uint64
	duration       time.Duration
}

type operationMetricState struct {
	successCount   uint64
	failureCount   uint64
	readErrorCount uint64
	totalDuration  time.Duration
	readErrorFiles map[storage.FileKey]struct{}
	samples        [recentOperationLimit]operationSample
	nextSample     int
	sampleCount    int
}

type metricsCollector struct {
	mu         sync.RWMutex
	operations map[Operation]*operationMetricState
}

func newMetricsCollector() *metricsCollector {
	collector := &metricsCollector{operations: make(map[Operation]*operationMetricState, len(metricOperations))}
	for _, operation := range metricOperations {
		collector.operations[operation] = &operationMetricState{
			readErrorFiles: make(map[storage.FileKey]struct{}),
		}
	}
	return collector
}

func (layer *IO) publishMetricsBaseline(publisher metrics.Publisher, driveID string) {
	layer.metrics.mu.RLock()
	defer layer.metrics.mu.RUnlock()
	for operation, state := range layer.metrics.operations {
		event := metrics.DomainOperationBaseline{Domain: metrics.DomainIO, Name: string(operation), DriveID: driveID, SuccessCount: state.successCount, FailureCount: state.failureCount, ReadErrorCount: state.readErrorCount, TotalDuration: state.totalDuration}
		for i := 0; i < state.sampleCount; i++ {
			index := (state.nextSample - state.sampleCount + i + recentOperationLimit) % recentOperationLimit
			sample := state.samples[index]
			event.Recent = append(event.Recent, metrics.DomainOperationSample{Success: sample.success, Duration: sample.duration, ReadErrorCount: sample.readErrorCount})
			if len(event.Recent) == 1 || sample.duration < event.MinDuration {
				event.MinDuration = sample.duration
			}
			if sample.duration > event.MaxDuration {
				event.MaxDuration = sample.duration
			}
		}
		if err := publisher.Publish(context.Background(), event); err != nil {
			layer.logger.Error("publish IO metrics baseline failed", "operation", operation, "error", err)
			return
		}
		for key := range state.readErrorFiles {
			if err := publisher.Publish(context.Background(), metrics.IOReadErrorFileObserved{Operation: string(operation), DriveID: driveID, FileKey: key, OccurrenceCount: 0}); err != nil {
				layer.logger.Error("publish IO read-error baseline failed", "operation", operation, "error", err)
				return
			}
		}
	}
}

func (layer *IO) recordOperation(operation Operation, started time.Time, err error, readErrors uint64) {
	if layer.trace != nil {
		layer.trace.Record("IO."+string(operation), started, err)
	}
	duration := time.Since(started)
	layer.metricsMu.RLock()
	publisher, driveID := layer.metricsPublisher, layer.metricsDriveID
	layer.metricsMu.RUnlock()
	if publisher != nil {
		event := metrics.DomainOperationCompleted{Domain: metrics.DomainIO, Name: string(operation), DriveID: driveID, Duration: duration, Success: err == nil, ReadErrorCount: readErrors}
		if err != nil {
			event.ErrorType = fmt.Sprintf("%T", err)
		}
		if publishErr := publisher.Publish(context.Background(), event); publishErr != nil && !errors.Is(publishErr, metrics.ErrEventQueueClosed) {
			layer.logger.Error("publish IO metrics event failed", "operation", operation, "error", publishErr)
		}
		return
	}
	if layer.metrics != nil {
		layer.metrics.record(operation, duration, err, readErrors)
	}
}

func (layer *IO) recordReadErrorFile(operation Operation, key storage.FileKey) {
	layer.metricsMu.RLock()
	publisher, driveID := layer.metricsPublisher, layer.metricsDriveID
	layer.metricsMu.RUnlock()
	if publisher != nil {
		if err := publisher.Publish(context.Background(), metrics.IOReadErrorFileObserved{Operation: string(operation), DriveID: driveID, FileKey: key, OccurrenceCount: 1}); err != nil && !errors.Is(err, metrics.ErrEventQueueClosed) {
			layer.logger.Error("publish IO read-error event failed", "operation", operation, "error", err)
		}
		return
	}
	if layer.metrics != nil {
		layer.metrics.recordReadErrorFile(operation, key)
	}
}

func (collector *metricsCollector) recordReadErrorFile(operation Operation, key storage.FileKey) {
	collector.mu.Lock()
	defer collector.mu.Unlock()

	state := collector.operations[operation]
	if state == nil {
		state = &operationMetricState{readErrorFiles: make(map[storage.FileKey]struct{})}
		collector.operations[operation] = state
	}
	state.readErrorFiles[key] = struct{}{}
}

func (collector *metricsCollector) record(operation Operation, duration time.Duration, err error, readErrors uint64) {
	collector.mu.Lock()
	defer collector.mu.Unlock()

	state := collector.operations[operation]
	if state == nil {
		state = &operationMetricState{readErrorFiles: make(map[storage.FileKey]struct{})}
		collector.operations[operation] = state
	}
	if err != nil {
		state.failureCount++
	} else {
		state.successCount++
	}
	state.readErrorCount += readErrors
	state.totalDuration += duration

	state.samples[state.nextSample] = operationSample{
		success:        err == nil,
		readErrorCount: readErrors,
		duration:       duration,
	}
	state.nextSample = (state.nextSample + 1) % recentOperationLimit
	if state.sampleCount < recentOperationLimit {
		state.sampleCount++
	}
}

func (collector *metricsCollector) snapshot() map[Operation]OperationMetrics {
	collector.mu.RLock()
	defer collector.mu.RUnlock()

	result := make(map[Operation]OperationMetrics, len(collector.operations))
	for operation, state := range collector.operations {
		metrics := OperationMetrics{
			SuccessCount:             state.successCount,
			FailureCount:             state.failureCount,
			ReadErrorCount:           state.readErrorCount,
			UniqueReadErrorFileCount: uint64(len(state.readErrorFiles)),
			TotalDuration:            state.totalDuration,
		}
		for i := 0; i < state.sampleCount; i++ {
			index := (state.nextSample - state.sampleCount + i + recentOperationLimit) % recentOperationLimit
			sample := state.samples[index]
			metrics.Recent.ProcessedCount++
			if sample.success {
				metrics.Recent.SuccessCount++
			} else {
				metrics.Recent.FailureCount++
			}
			metrics.Recent.ReadErrorCount += sample.readErrorCount
			metrics.Recent.TotalDuration += sample.duration
			if sample.duration > metrics.Recent.MaxDuration {
				metrics.Recent.MaxDuration = sample.duration
			}
		}
		result[operation] = metrics
	}
	return result
}

// GetMetrics returns a consistent copy of the in-memory counters. The metrics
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
	if provider, ok := publisher.(metrics.DomainMetricsProvider); ok {
		operations, snapshotErr := provider.GetDomainOperations(metrics.DomainIO, driveID)
		if snapshotErr != nil {
			return response, snapshotErr
		}
		response.Operations = make(map[Operation]OperationMetrics, len(operations))
		for name, value := range operations {
			response.Operations[Operation(name)] = OperationMetrics{SuccessCount: value.SuccessCount, FailureCount: value.FailureCount, ReadErrorCount: value.ReadErrorCount, UniqueReadErrorFileCount: value.UniqueReadErrorFileCount, TotalDuration: value.TotalDuration, Recent: RecentOperationMetrics{ProcessedCount: value.Recent.ProcessedCount, SuccessCount: value.Recent.SuccessCount, FailureCount: value.Recent.FailureCount, ReadErrorCount: value.Recent.ReadErrorCount, TotalDuration: value.Recent.TotalDuration, MaxDuration: value.Recent.MaxDuration}}
		}
		return response, nil
	}
	response.Operations = layer.metrics.snapshot()
	return response, nil
}
