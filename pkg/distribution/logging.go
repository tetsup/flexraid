package distribution

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/tetsup/flexraid/pkg/metrics"
)

func logOperation(layer *Distribution, name string, started time.Time, err error, attributes ...any) {
	duration := time.Since(started)
	if layer.trace != nil {
		layer.trace.Record("Distribution."+name, started, err)
	}
	if publisher := layer.getMetricsPublisher(); publisher != nil {
		event := metrics.DomainOperationCompleted{Domain: metrics.DomainDistribution, Name: name, Duration: duration, Success: err == nil}
		if err != nil {
			event.ErrorType = fmt.Sprintf("%T", err)
		}
		if publishErr := publisher.Publish(context.Background(), event); publishErr != nil && !errors.Is(publishErr, metrics.ErrEventQueueClosed) {
			layer.logger.Error("publish Distribution metrics event failed", "operation", name, "error", publishErr)
		}
	} else {
		layer.metricsCollector().recordOperation(name, duration, err)
	}
	attributes = append(attributes, "duration", duration)
	if err != nil {
		attributes = append(attributes, "error", err)
	}
	layer.logger.Debug("Distribution operation completed", append(attributes, "operation", name)...)
}
