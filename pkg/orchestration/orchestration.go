package orchestration

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"time"

	"github.com/tetsup/flexraid/pkg/distribution"
	"github.com/tetsup/flexraid/pkg/shared"
)

type NewRequest struct {
	Context                      context.Context
	Distribution                 *distribution.Distribution
	LogLevel                     slog.Level
	Logger                       *slog.Logger
	CleanupPermissions           *shared.CleanupPermissionStore
	ObjectLockDiagnosticsEnabled bool
}
type NewResponse struct {
	Layer  *Orchestration
	RootID shared.ObjectID
}

// SetCleanupPermissionStore attaches the Management-owned shared permission state.
func (layer *Orchestration) SetCleanupPermissionStore(store *shared.CleanupPermissionStore) (err error) {
	started := time.Now()
	defer func() { layer.recordOperation("SetCleanupPermissionStore", started, err) }()
	if store == nil {
		return fmt.Errorf("cleanup permission store is required")
	}
	layer.cleanupPermissionStore = store
	return nil
}

type Orchestration struct {
	objectMapMu                 sync.RWMutex
	warningsMu                  sync.RWMutex
	headerMapMu                 sync.RWMutex
	deletionQueueMu             sync.RWMutex
	protectedObjectsMu          sync.RWMutex
	distribution                *distribution.Distribution
	cleanupPhysicalVersion      func(distribution.CleanupPhysicalVersionRequest) (distribution.CleanupPhysicalVersionResponse, error)
	cleanupPermissionStore      *shared.CleanupPermissionStore
	placementReservations       shared.PlacementReservationCoordinator
	logger                      *slog.Logger
	headers                     map[shared.ObjectID]header
	objects                     map[shared.ObjectID]*runtimeObject
	root                        *runtimeObject
	deletionQueue               map[shared.ObjectID]struct{}
	protectedObjects            map[shared.ObjectID]struct{}
	cleanupCandidateMu          sync.Mutex
	cleanupCandidates           map[cleanupCandidateKey]struct{}
	cleanupWorkerMu             sync.Mutex
	writebackQueueMu            sync.Mutex
	writebackQueue              []shared.ObjectID
	cleanupSkipCandidateRebuild bool
	cleanupSkipProbeOnce        bool
	warnings                    []initializationWarning
	metrics                     *metricsCollector
	trace                       shared.TraceRecorder
	objectLockDiagnostics       objectLockDiagnostics
}

func New(request NewRequest) (NewResponse, error) {
	logger := request.Logger
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: request.LogLevel}))
	}
	if request.Distribution == nil {
		return NewResponse{}, fmt.Errorf("distribution is nil")
	}
	ctx := request.Context
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return NewResponse{}, err
	}

	initialObjects, err := readInitialObjects(ctx, request.Distribution)
	if err != nil {
		return NewResponse{}, err
	}

	layer := &Orchestration{
		distribution:           request.Distribution,
		cleanupPhysicalVersion: request.Distribution.CleanupPhysicalVersion,
		metrics:                newMetricsCollector(),
		cleanupPermissionStore: request.CleanupPermissions,
		cleanupCandidates:      make(map[cleanupCandidateKey]struct{}),
		logger:                 logger,
		objectLockDiagnostics:  objectLockDiagnostics{enabled: request.ObjectLockDiagnosticsEnabled},
	}
	if request.CleanupPermissions != nil {
		if err := layer.SetCleanupPermissionStore(request.CleanupPermissions); err != nil {
			return NewResponse{}, err
		}
	}
	if err := layer.initialize(initialObjects); err != nil {
		return NewResponse{}, err
	}
	if err := layer.refreshMissingFileStates(ctx); err != nil {
		return NewResponse{}, fmt.Errorf("rebuild logical missing-file state: %w", err)
	}
	logger.Debug("Orchestration initialized", "root_id", layer.rootObject().header.ObjectID.String(), "objects", layer.headerCount(), "deletion_queue", layer.deletionCount(), "protected_objects", layer.protectedCount(), "warnings", layer.initializationWarningCount())
	return NewResponse{Layer: layer, RootID: layer.rootObject().header.ObjectID}, nil
}

func (layer *Orchestration) SetTraceRecorder(recorder shared.TraceRecorder) {
	layer.trace = recorder
	if layer.distribution != nil {
		layer.distribution.SetTraceRecorder(recorder)
	}
}
