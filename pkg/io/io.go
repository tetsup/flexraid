package io

import (
	"context"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tetsup/flexraid/pkg/metrics"
	"github.com/tetsup/flexraid/pkg/shared"
	"github.com/tetsup/flexraid/pkg/storage"
)

// [IOPhysicalFileReservationLedger]
// IO owns the physical capacity observation and its per-file reservation ledger.
type IO struct {
	capacityMu           sync.Mutex
	capacityRefreshMu    sync.Mutex
	capacityReservations map[string]capacityReservationEntry
	reservedBytes        uint64
	physicalCapacity     shared.Capacity
	capacityAvailable    bool
	capacityRetrievedAt  time.Time
	allocatableBytes     uint64
	root                 string
	preservationRoot     string
	logger               *slog.Logger
	metricsPublisher     metrics.Publisher
	metricsDriveID       string
	metricsMu            sync.RWMutex
	trace                shared.TraceRecorder
	lastAccess           atomic.Int64
	device               *deviceState
	deviceProbe          func(context.Context, DeviceConfig) (DeviceStatus, error)
	monitorMu            sync.Mutex
	monitorWake          chan struct{}
	monitorDone          chan struct{}
	monitorCancel        context.CancelCauseFunc
}

type ScanEntry struct {
	Key       storage.FileKey
	Data      []byte
	SizeBytes uint64
	Error     error
}

func newLogger(level slog.Level) *slog.Logger {
	return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))
}

func (layer *IO) SetTraceRecorder(recorder shared.TraceRecorder) { layer.trace = recorder }

// SetMetricsPublisher connects this physical drive's diagnostics to the shared reducer.
func (layer *IO) SetMetricsPublisher(publisher metrics.Publisher, driveID string) {
	layer.metricsMu.Lock()
	if layer.metricsPublisher == publisher && layer.metricsDriveID == driveID {
		layer.metricsMu.Unlock()
		return
	}
	layer.metricsPublisher, layer.metricsDriveID = publisher, driveID
	layer.metricsMu.Unlock()
	if publisher != nil && layer.device != nil {
		layer.device.mu.RLock()
		status := cloneDeviceStatus(layer.device.status)
		layer.device.mu.RUnlock()
		layer.publishDeviceObservation(status)
	}
}
