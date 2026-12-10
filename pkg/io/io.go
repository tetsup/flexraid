package io

import (
	"context"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"

	"github.com/tetsup/flexraid/pkg/shared"
	"github.com/tetsup/flexraid/pkg/storage"
)

type IO struct {
	root             string
	preservationRoot string
	logger           *slog.Logger
	metrics          *metricsCollector
	trace            shared.TraceRecorder
	lastAccess       atomic.Int64
	device           *deviceState
	deviceProbe      func(context.Context, DeviceConfig) (DeviceStatus, error)
	monitorMu        sync.Mutex
	monitorWake      chan struct{}
	monitorDone      chan struct{}
	monitorCancel    context.CancelCauseFunc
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

func (layer *IO) SetTraceRecorder(recorder shared.TraceRecorder) {
	layer.trace = recorder
}
