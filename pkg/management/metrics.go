package management

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/tetsup/flexraid/pkg/metrics"
)

const recentOperationLimit = 1000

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

type GetMetricsRequest struct {
	Context context.Context
}

type GetMetricsResponse struct {
	Operations        map[string]OperationMetrics
	BackgroundWorkers []BackgroundWorkerMetrics
}

type operationSample struct {
	success  bool
	duration time.Duration
}

type operationMetricState struct {
	successCount  uint64
	failureCount  uint64
	totalDuration time.Duration
	samples       [recentOperationLimit]operationSample
	next          int
	count         int
}

type metricsCollector struct {
	mu         sync.RWMutex
	operations map[string]*operationMetricState
}

func newMetricsCollector() *metricsCollector {
	return &metricsCollector{operations: make(map[string]*operationMetricState)}
}

func (layer *Management) publishMetricsBaseline(publisher metrics.Publisher) {
	layer.metrics.mu.RLock()
	defer layer.metrics.mu.RUnlock()
	for name, state := range layer.metrics.operations {
		event := metrics.DomainOperationBaseline{Domain: metrics.DomainManagement, Name: name, SuccessCount: state.successCount, FailureCount: state.failureCount, TotalDuration: state.totalDuration}
		for i := 0; i < state.count; i++ {
			index := (state.next - state.count + i + recentOperationLimit) % recentOperationLimit
			sample := state.samples[index]
			event.Recent = append(event.Recent, metrics.DomainOperationSample{Success: sample.success, Duration: sample.duration})
		}
		for _, sample := range event.Recent {
			if event.MinDuration == 0 || sample.Duration < event.MinDuration {
				event.MinDuration = sample.Duration
			}
			if sample.Duration > event.MaxDuration {
				event.MaxDuration = sample.Duration
			}
		}
		if err := publisher.Publish(context.Background(), event); err != nil {
			slog.Error("publish Management metrics baseline failed", "operation", name, "error", err)
			return
		}
	}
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
	} else if layer.metrics != nil {
		layer.metrics.record(name, time.Since(started), err)
	}
	if layer.trace != nil {
		layer.trace.Record(name, started, err)
	}
}

func (collector *metricsCollector) record(name string, duration time.Duration, err error) {
	collector.mu.Lock()
	defer collector.mu.Unlock()

	state := collector.operations[name]
	if state == nil {
		state = &operationMetricState{}
		collector.operations[name] = state
	}
	if err == nil {
		state.successCount++
	} else {
		state.failureCount++
	}
	state.totalDuration += duration
	state.samples[state.next] = operationSample{success: err == nil, duration: duration}
	state.next = (state.next + 1) % recentOperationLimit
	if state.count < recentOperationLimit {
		state.count++
	}
}

func (collector *metricsCollector) snapshot() map[string]OperationMetrics {
	collector.mu.RLock()
	defer collector.mu.RUnlock()

	result := make(map[string]OperationMetrics, len(collector.operations))
	for name, state := range collector.operations {
		value := OperationMetrics{
			SuccessCount:  state.successCount,
			FailureCount:  state.failureCount,
			TotalDuration: state.totalDuration,
		}
		for i := 0; i < state.count; i++ {
			index := (state.next - state.count + i + recentOperationLimit) % recentOperationLimit
			sample := state.samples[index]
			value.Recent.ProcessedCount++
			if sample.success {
				value.Recent.SuccessCount++
			} else {
				value.Recent.FailureCount++
			}
			value.Recent.TotalDuration += sample.duration
			if sample.duration > value.Recent.MaxDuration {
				value.Recent.MaxDuration = sample.duration
			}
		}
		result[name] = value
	}
	return result
}

// GetMetrics returns an independent snapshot of Management-owned operations.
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
	var operations map[string]OperationMetrics
	if layer.metricsQueue != nil {
		domainOperations, snapshotErr := layer.metricsQueue.GetDomainOperations(metrics.DomainManagement, "")
		if snapshotErr != nil {
			return GetMetricsResponse{}, snapshotErr
		}
		converted := make(map[string]OperationMetrics, len(domainOperations))
		for name, value := range domainOperations {
			converted[name] = OperationMetrics{SuccessCount: value.SuccessCount, FailureCount: value.FailureCount, TotalDuration: value.TotalDuration, Recent: RecentOperationMetrics{ProcessedCount: value.Recent.ProcessedCount, SuccessCount: value.Recent.SuccessCount, FailureCount: value.Recent.FailureCount, TotalDuration: value.Recent.TotalDuration, MaxDuration: value.Recent.MaxDuration}}
		}
		operations = converted
	} else {
		operations = layer.metrics.snapshot()
	}
	return GetMetricsResponse{Operations: operations, BackgroundWorkers: layer.backgroundDispatcher.Metrics()}, nil
}
