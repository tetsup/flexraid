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
	if err := layer.refreshAllCleanupCandidates(context.Background()); err != nil {
		return fmt.Errorf("refresh Cleanup candidate FileKeys after permission attachment: %w", err)
	}
	layer.cleanupCandidateMu.Lock()
	layer.cleanupPermissionGeneration = store.Snapshot().Generation
	layer.cleanupCandidateMu.Unlock()
	return nil
}

type Orchestration struct {
	objectMapMu                  sync.RWMutex
	warningsMu                   sync.RWMutex
	headerMapMu                  sync.RWMutex
	deletionQueueMu              sync.RWMutex
	protectedObjectsMu           sync.RWMutex
	distribution                 *distribution.Distribution
	cleanupPhysicalVersion       func(distribution.CleanupPhysicalVersionRequest) (distribution.CleanupPhysicalVersionResponse, error)
	cleanupPermissionStore       *shared.CleanupPermissionStore
	placementReservations        shared.PlacementReservationCoordinator
	logger                       *slog.Logger
	headers                      map[shared.ObjectID]header
	objects                      map[shared.ObjectID]*runtimeObject
	root                         *runtimeObject
	deletionQueue                map[shared.ObjectID]struct{}
	protectedObjects             map[shared.ObjectID]struct{}
	cleanupCandidateMu           sync.Mutex
	cleanupPermissionGeneration  uint64
	cleanupCandidates            map[cleanupCandidateKey]uint64
	cleanupCandidateKeysByObject map[shared.ObjectID]map[cleanupCandidateKey]struct{}
	cleanupCandidateRevisions    map[cleanupCandidateKey]uint64
	cleanupWorkerMu              sync.Mutex
	writebackQueueMu             sync.Mutex
	writebackQueue               []writebackQueueEntry
	nextWritebackQueueEntryID    uint64
	cleanupSkipProbeOnce         bool
	warnings                     []initializationWarning
	metrics                      *runtimeMetricsSources
	trace                        shared.TraceRecorder
	metricsPublisher             metrics.Publisher
	objectLockDiagnostics        objectLockDiagnostics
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
		distribution:                 request.Distribution,
		cleanupPhysicalVersion:       request.Distribution.CleanupPhysicalVersion,
		metrics:                      newRuntimeMetricsSources(),
		cleanupPermissionStore:       request.CleanupPermissions,
		cleanupCandidates:            make(map[cleanupCandidateKey]uint64),
		cleanupCandidateKeysByObject: make(map[shared.ObjectID]map[cleanupCandidateKey]struct{}),
		cleanupCandidateRevisions:    make(map[cleanupCandidateKey]uint64),
		logger:                       logger,
		objectLockDiagnostics:        objectLockDiagnostics{enabled: request.ObjectLockDiagnosticsEnabled},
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
	if layer.metrics == nil {
		layer.metricsPublisher = publisher
		return nil
	}
	if publisher == nil {
		layer.metrics.mu.Lock()
		layer.metricsPublisher = nil
		layer.metrics.mu.Unlock()
		return nil
	}
	// Freeze every Namespace owner before establishing the bootstrap cut. A
	// mutation either completes before this lock set and appears in the seed,
	// or waits and publishes its fact after bootstrapping has begun.
	group, lockErr := layer.lockAllObjects(objectLockShared)
	if lockErr != nil {
		return fmt.Errorf("lock Namespace for Metrics bootstrap: %w", lockErr)
	}
	groupLocked := true
	defer func() {
		if groupLocked {
			group.Unlock()
		}
	}()
	layer.metrics.mu.Lock()
	_, hasInitializer := publisher.(interface {
		InitializeRuntimeState([]metrics.RuntimeContribution) error
	})
	if hasInitializer && !layer.metrics.initialSnapshotComplete {
		layer.metrics.mu.Unlock()
		return fmt.Errorf("Orchestration runtime Metrics source snapshot is incomplete")
	}
	layer.metrics.bootstrapping = true
	contributions := make(map[string]RuntimeMemoryMetrics, len(layer.metrics.contributions))
	var zeroStripeRanges map[string][]metrics.ZeroStripeRangeIdentity
	cleanupCandidateFiles := append([]metrics.CleanupCandidateFileIdentity(nil), layer.metrics.cleanupCandidateFiles...)
	for sourceID, contribution := range layer.metrics.contributions {
		contributions[sourceID] = contribution
	}
	layer.metrics.mu.Unlock()

	objects := layer.snapshotObjects()
	// Zero Stripe ranges are a per-File identity snapshot, not a numeric source
	// contribution. Refresh it on every publisher attachment so reconnecting
	// after offline mutations cannot seed stale range membership.
	zeroStripeRanges = make(map[string][]metrics.ZeroStripeRangeIdentity)
	for _, object := range objects {
		if object == nil || object.file == nil {
			continue
		}
		file := object.file
		file.mu.RLock()
		identities := make([]metrics.ZeroStripeRangeIdentity, len(file.zeroStripeRanges))
		for index, item := range file.zeroStripeRanges {
			identities[index] = metrics.ZeroStripeRangeIdentity{Start: item.start, End: item.end}
		}
		file.mu.RUnlock()
		sourceID := "file-zero-ranges:" + file.objectID.String()
		zeroStripeRanges[sourceID] = identities
		if _, exists := contributions[sourceID]; !exists {
			contributions[sourceID] = RuntimeMemoryMetrics{}
		}
	}
	protectedSnapshot := layer.snapshotProtected()
	protectedObjectIDs := make([]shared.ObjectID, 0, len(protectedSnapshot))
	for objectID := range protectedSnapshot {
		protectedObjectIDs = append(protectedObjectIDs, objectID)
	}
	sort.Slice(protectedObjectIDs, func(i, j int) bool { return protectedObjectIDs[i].String() < protectedObjectIDs[j].String() })
	deletionQueueObjectIDs := layer.snapshotDeletionQueue()
	sort.Slice(deletionQueueObjectIDs, func(i, j int) bool { return deletionQueueObjectIDs[i].String() < deletionQueueObjectIDs[j].String() })
	writebackQueueEntries := layer.snapshotWritebackQueue()
	warningSnapshot := layer.snapshotInitializationWarnings()
	initializationWarnings := make([]metrics.InitializationWarningIdentity, 0, len(warningSnapshot))
	for _, warning := range warningSnapshot {
		initializationWarnings = append(initializationWarnings, metrics.InitializationWarningIdentity{ObjectID: warning.objectID, Reason: warning.reason})
	}
	sort.Slice(initializationWarnings, func(i, j int) bool {
		if initializationWarnings[i].ObjectID != initializationWarnings[j].ObjectID {
			return initializationWarnings[i].ObjectID.String() < initializationWarnings[j].ObjectID.String()
		}
		return initializationWarnings[i].Reason < initializationWarnings[j].Reason
	})
	namespaceObjectIDs := make([]shared.ObjectID, 0, len(objects))
	for objectID := range objects {
		namespaceObjectIDs = append(namespaceObjectIDs, objectID)
	}
	sort.Slice(namespaceObjectIDs, func(i, j int) bool { return namespaceObjectIDs[i].String() < namespaceObjectIDs[j].String() })
	directoryEntries, snapshotErr := snapshotDirectoryEntries(objects)
	if snapshotErr != nil {
		layer.metrics.mu.Lock()
		layer.metrics.bootstrapping = false
		layer.metrics.mu.Unlock()
		return fmt.Errorf("snapshot Orchestration Directory entries: %w", snapshotErr)
	}
	symlinkTargets := make([]metrics.SymlinkTargetIdentity, 0)
	for objectID, object := range objects {
		if object != nil && object.header.Kind == objectKindSymlink && object.linkTargetLoaded {
			symlinkTargets = append(symlinkTargets, metrics.SymlinkTargetIdentity{ObjectID: objectID, TargetBytes: uint64(len(object.linkTarget))})
		}
	}
	sort.Slice(symlinkTargets, func(i, j int) bool { return symlinkTargets[i].ObjectID.String() < symlinkTargets[j].ObjectID.String() })
	layer.headerMapMu.RLock()
	headerIndexObjectIDs := make([]shared.ObjectID, 0, len(layer.headers))
	for objectID := range layer.headers {
		headerIndexObjectIDs = append(headerIndexObjectIDs, objectID)
	}
	layer.headerMapMu.RUnlock()
	sort.Slice(headerIndexObjectIDs, func(i, j int) bool { return headerIndexObjectIDs[i].String() < headerIndexObjectIDs[j].String() })
	group.Unlock()
	groupLocked = false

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
			values := runtimeValuesFromMemory(contributions[sourceID])
			if sourceID == "namespace" {
				values.NamespaceObjectCount = 0
				values.HeaderIndexEntries = 0
				values.DirectoryEntryCount = 0
				values.SymlinkTargetBytes = 0
			}
			contribution := metrics.RuntimeContribution{SourceID: sourceID, Values: values}
			if strings.HasPrefix(sourceID, "file-zero-ranges:") {
				contribution.Values.ZeroStripeRangeCount = 0
				contribution.ZeroStripeRanges = append([]metrics.ZeroStripeRangeIdentity(nil), zeroStripeRanges[sourceID]...)
			}
			if sourceID == "namespace" {
				contribution.NamespaceIdentitySnapshotComplete = true
				contribution.NamespaceObjectIDs = append([]shared.ObjectID(nil), namespaceObjectIDs...)
				contribution.HeaderIndexObjectIDs = append([]shared.ObjectID(nil), headerIndexObjectIDs...)
				contribution.DirectoryEntries = append([]metrics.DirectoryEntryIdentity(nil), directoryEntries...)
				contribution.SymlinkTargets = append([]metrics.SymlinkTargetIdentity(nil), symlinkTargets...)
				contribution.ProtectedObjectIDs = append([]shared.ObjectID(nil), protectedObjectIDs...)
				contribution.InitializationWarnings = append([]metrics.InitializationWarningIdentity(nil), initializationWarnings...)
			}
			if sourceID == "deletion-queue" {
				contribution.Values.DeletionQueueEntries = 0
				contribution.DeletionQueueObjectIDs = append([]shared.ObjectID(nil), deletionQueueObjectIDs...)
			}
			if sourceID == "writeback-queue" {
				contribution.Values.WritebackQueueEntries = 0
				contribution.WritebackQueueEntries = make([]metrics.WritebackQueueEntryIdentity, 0, len(writebackQueueEntries))
				for _, entry := range writebackQueueEntries {
					contribution.WritebackQueueEntries = append(contribution.WritebackQueueEntries, metrics.WritebackQueueEntryIdentity{QueueEntryID: entry.id, ObjectID: entry.objectID})
				}
			}
			if sourceID == "cleanup-candidates" {
				contribution.CleanupCandidateFiles = append([]metrics.CleanupCandidateFileIdentity(nil), cleanupCandidateFiles...)
			}
			initial = append(initial, contribution)
		}
		if err := initializer.InitializeRuntimeState(initial); err != nil {
			layer.metrics.mu.Lock()
			layer.metrics.bootstrapping = false
			layer.metrics.pendingEvents = nil
			layer.metrics.mu.Unlock()
			return fmt.Errorf("initialize Orchestration runtime Metrics state: %w", err)
		}
	} else {
		initialEvents := make([]metrics.Event, 0, len(contributions)+len(namespaceObjectIDs)+len(headerIndexObjectIDs)+len(directoryEntries)+len(symlinkTargets)+len(protectedObjectIDs)+len(initializationWarnings))
		for _, objectID := range namespaceObjectIDs {
			initialEvents = append(initialEvents, metrics.OrchestrationObjectMembershipChanged{ObjectID: objectID, Present: true})
		}
		for _, objectID := range headerIndexObjectIDs {
			initialEvents = append(initialEvents, metrics.OrchestrationHeaderMembershipChanged{ObjectID: objectID, Present: true})
		}
		for _, target := range symlinkTargets {
			initialEvents = append(initialEvents, metrics.OrchestrationSymlinkTargetChanged{ObjectID: target.ObjectID, TargetBytes: target.TargetBytes, Present: true})
		}
		for _, entry := range directoryEntries {
			initialEvents = append(initialEvents, metrics.OrchestrationDirectoryEntryChanged{DirectoryEntryIdentity: entry, Present: true})
		}
		for _, objectID := range deletionQueueObjectIDs {
			initialEvents = append(initialEvents, metrics.OrchestrationDeletionQueueEntryChanged{ObjectID: objectID, Present: true})
		}
		for _, entry := range writebackQueueEntries {
			initialEvents = append(initialEvents, metrics.OrchestrationWritebackQueueEntryChanged{QueueEntryID: entry.id, ObjectID: entry.objectID, Present: true})
		}
		for _, objectID := range protectedObjectIDs {
			initialEvents = append(initialEvents, metrics.OrchestrationProtectedObjectChanged{ObjectID: objectID, Present: true})
		}
		for _, warning := range initializationWarnings {
			initialEvents = append(initialEvents, metrics.OrchestrationInitializationWarningChanged{ObjectID: warning.ObjectID, Reason: warning.Reason, Present: true})
		}
		for sourceID, value := range contributions {
			mutations := []metrics.MutationID{}
			switch {
			case sourceID == "namespace":
				// Namespace identity facts are emitted from the frozen bootstrap snapshot above.
			case sourceID == "cleanup-candidates":
				layer.cleanupCandidateMu.Lock()
				for _, candidate := range cleanupCandidateFiles {
					key := cleanupCandidateKey{fileKey: candidate.FileKey, ioIndex: candidate.DriveIndex, method: distribution.CleanupMethod(candidate.Method)}
					layer.cleanupCandidateRevisions[key] = 1
					initialEvents = append(initialEvents, metrics.OrchestrationCleanupCandidateFileChanged{FileKey: candidate.FileKey, DriveIndex: candidate.DriveIndex, Method: candidate.Method, SizeBytes: candidate.SizeBytes, Present: true, Revision: 1})
				}
				layer.cleanupCandidateMu.Unlock()
			case strings.HasPrefix(sourceID, "file-cache:"):
				mutations = []metrics.MutationID{metrics.MutationStripeCacheEntryChanged}
			case strings.HasPrefix(sourceID, "file-zero-ranges:"):
				objectID, parseErr := shared.ParseObjectID(strings.TrimPrefix(sourceID, "file-zero-ranges:"))
				if parseErr != nil {
					return fmt.Errorf("parse zero Stripe range bootstrap source: %w", parseErr)
				}
				for _, identity := range zeroStripeRanges[sourceID] {
					initialEvents = append(initialEvents, metrics.OrchestrationZeroStripeRangeChanged{ObjectID: objectID, Range: identity, Present: true})
				}
			case strings.HasPrefix(sourceID, "file-cache-locks:"):
				mutations = []metrics.MutationID{metrics.MutationCacheLockChanged}
			}
			for _, mutation := range mutations {
				event, err := runtimeContributionEvent(sourceID, mutation, value)
				if err != nil {
					layer.metrics.mu.Lock()
					layer.metrics.bootstrapping = false
					layer.metrics.pendingEvents = nil
					layer.metrics.mu.Unlock()
					return fmt.Errorf("build initial Orchestration Metrics event: %w", err)
				}
				if event != nil {
					initialEvents = append(initialEvents, event)
				}
			}
		}
		layer.metrics.mu.Lock()
		layer.metrics.pendingEvents = append(initialEvents, layer.metrics.pendingEvents...)
		layer.metrics.mu.Unlock()
	}

	layer.metrics.mu.Lock()
	layer.metricsPublisher = publisher
	layer.metrics.bootstrapping = false
	startDispatch := len(layer.metrics.pendingEvents) > 0 && !layer.metrics.dispatching
	if startDispatch {
		layer.metrics.dispatching = true
	}
	layer.metrics.mu.Unlock()
	if startDispatch {
		layer.drainRuntimeMetricsEvents()
	}
	if waiter, ok := publisher.(interface{ WaitIdle(context.Context) error }); ok {
		if err := waiter.WaitIdle(context.Background()); err != nil {
			return fmt.Errorf("drain initial Orchestration Metrics events: %w", err)
		}
	}
	return nil
}

func (layer *Orchestration) publishMetricsEvent(ctx context.Context, event metrics.Event) {
	var publisher metrics.Publisher
	if layer.metrics != nil {
		layer.metrics.mu.RLock()
		publisher = layer.metricsPublisher
		layer.metrics.mu.RUnlock()
	} else {
		publisher = layer.metricsPublisher
	}
	if publisher == nil {
		return
	}
	if err := publisher.Publish(ctx, event); err != nil && !errors.Is(err, metrics.ErrEventQueueClosed) && layer.logger != nil {
		layer.logger.Error("publish Metrics event failed", "event", event.Kind(), "error", err)
	}
}
