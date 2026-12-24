package orchestration

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/tetsup/flexraid/pkg/distribution"
	"github.com/tetsup/flexraid/pkg/metrics"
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
	metrics                     *runtimeMetricsSources
	trace                       shared.TraceRecorder
	metricsPublisher            metrics.Publisher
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
		metrics:                newRuntimeMetricsSources(),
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
	if err := layer.initializeRuntimeMetricSources(ctx); err != nil {
		return NewResponse{}, fmt.Errorf("capture initial Runtime Metrics sources: %w", err)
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

func runtimeValuesFromMemory(value RuntimeMemoryMetrics) metrics.RuntimeValues {
	return metrics.RuntimeValues{
		NamespaceObjectCount:             value.NamespaceObjectCount,
		HeaderIndexEntries:               value.HeaderIndexEntries,
		DirectoryEntryCount:              value.DirectoryEntryCount,
		SymlinkTargetBytes:               value.SymlinkTargetBytes,
		StripeCacheEntries:               value.StripeCacheEntries,
		StripeCacheDataBytes:             value.StripeCacheDataBytes,
		ZeroStripeRangeCount:             value.ZeroStripeRangeCount,
		StripeCacheLockEntries:           value.StripeCacheLockEntries,
		DeletionQueueEntries:             value.DeletionQueueEntries,
		CleanupCandidateCount:            value.CleanupCandidateCount,
		CleanupCandidateFileCount:        value.CleanupCandidateFileCount,
		CleanupCandidateFileBytes:        value.CleanupCandidateFileBytes,
		CleanupCandidateReclaimableBytes: value.CleanupCandidateReclaimableBytes,
		WritebackQueueEntries:            value.WritebackQueueEntries,
		ProtectedObjectEntries:           value.ProtectedObjectEntries,
		InitializationWarnings:           value.InitializationWarnings,
	}
}

// SetMetricsPublisher connects Orchestration runtime facts to the Metrics queue and bootstraps the unified initial state.
func (layer *Orchestration) SetMetricsPublisher(publisher metrics.Publisher) error {
	if layer.metrics != nil {
		layer.metrics.publishMu.Lock()
		defer layer.metrics.publishMu.Unlock()
	}
	if publisher == nil {
		layer.metricsPublisher = nil
		return nil
	}
	if layer.metrics == nil {
		layer.metricsPublisher = publisher
		return nil
	}
	_, hasInitializer := publisher.(interface {
		InitializeRuntimeState([]metrics.RuntimeContribution) error
	})
	layer.metrics.mu.RLock()
	if hasInitializer && !layer.metrics.initialSnapshotComplete {
		layer.metrics.mu.RUnlock()
		return fmt.Errorf("Orchestration runtime Metrics source snapshot is incomplete")
	}
	contributions := make(map[string]RuntimeMemoryMetrics, len(layer.metrics.contributions))
	cleanupCandidateSnapshot := append([]CleanupCandidateMetrics(nil), layer.metrics.cleanupCandidateSnapshot...)
	for sourceID, contribution := range layer.metrics.contributions {
		contributions[sourceID] = contribution
	}
	layer.metrics.mu.RUnlock()
	if initializer, ok := publisher.(interface {
		InitializeRuntimeState([]metrics.RuntimeContribution) error
	}); ok {
		sourceIDs := make([]string, 0, len(contributions))
		for sourceID := range contributions {
			sourceIDs = append(sourceIDs, sourceID)
		}
		sort.Strings(sourceIDs)
		initial := make([]metrics.RuntimeContribution, 0, len(sourceIDs))
		for _, sourceID := range sourceIDs {
			contribution := metrics.RuntimeContribution{SourceID: sourceID, Values: runtimeValuesFromMemory(contributions[sourceID])}
			if sourceID == "cleanup-candidates" {
				contribution.CleanupCandidates = make([]metrics.CleanupCandidate, 0, len(cleanupCandidateSnapshot))
				for _, candidate := range cleanupCandidateSnapshot {
					method, err := metricsCleanupMethod(candidate.Method)
					if err != nil {
						return fmt.Errorf("initialize cleanup candidate Metrics details: %w", err)
					}
					contribution.CleanupCandidates = append(contribution.CleanupCandidates, metrics.CleanupCandidate{Method: method, DriveIndex: candidate.DriveIndex, FileCount: candidate.FileCount, FileBytes: candidate.FileBytes, ReclaimableBytes: candidate.ReclaimableBytes})
				}
			}
			initial = append(initial, contribution)
		}
		if err := initializer.InitializeRuntimeState(initial); err != nil {
			return fmt.Errorf("initialize Orchestration runtime Metrics state: %w", err)
		}
		if waiter, ok := publisher.(interface{ WaitIdle(context.Context) error }); ok {
			if err := waiter.WaitIdle(context.Background()); err != nil {
				return fmt.Errorf("drain initial Metrics events: %w", err)
			}
		}
		layer.metricsPublisher = publisher
		return nil
	}
	layer.metricsPublisher = publisher
	for sourceID, contribution := range contributions {
		values := contribution
		switch {
		case sourceID == "namespace":
			layer.publishRuntimeContribution(sourceID, metrics.MutationNamespaceObjectCreatedRemoved, values)
			layer.publishRuntimeContribution(sourceID, metrics.MutationDirectoryEntryAddedRemoved, values)
			layer.publishRuntimeContribution(sourceID, metrics.MutationSymlinkTargetChanged, values)
		case sourceID == "deletion-queue":
			layer.publishRuntimeContribution(sourceID, metrics.MutationDeletionQueueChanged, values)
		case sourceID == "cleanup-candidates":
			layer.publishRuntimeContribution(sourceID, metrics.MutationCleanupCandidateChanged, values)
		case sourceID == "writeback-queue":
			layer.publishRuntimeContribution(sourceID, metrics.MutationWritebackQueueChanged, values)
		case sourceID == "protected-objects":
			layer.publishRuntimeContribution(sourceID, metrics.MutationProtectedObjectChanged, values)
		case sourceID == "initialization-warnings":
			layer.publishRuntimeContribution(sourceID, metrics.MutationInitializationWarningChanged, values)
		case strings.HasPrefix(sourceID, "file-cache:"):
			layer.publishRuntimeContribution(sourceID, metrics.MutationStripeCacheEntryChanged, values)
		case strings.HasPrefix(sourceID, "file-zero-ranges:"):
			layer.publishRuntimeContribution(sourceID, metrics.MutationZeroRangeChanged, values)
		case strings.HasPrefix(sourceID, "file-cache-locks:"):
			layer.publishRuntimeContribution(sourceID, metrics.MutationCacheLockChanged, values)
		}
	}
	if waiter, ok := publisher.(interface{ WaitIdle(context.Context) error }); ok {
		if err := waiter.WaitIdle(context.Background()); err != nil {
			return fmt.Errorf("apply initial Orchestration Metrics events: %w", err)
		}
	}
	return nil
}

func (layer *Orchestration) publishMetricsEvent(ctx context.Context, event metrics.Event) {
	if layer.metricsPublisher == nil {
		return
	}
	if err := layer.metricsPublisher.Publish(ctx, event); err != nil && !errors.Is(err, metrics.ErrEventQueueClosed) && layer.logger != nil {
		layer.logger.Error("publish Metrics event failed", "event", event.Kind(), "error", err)
	}
}
