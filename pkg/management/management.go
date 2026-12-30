// Package management provides lifecycle admission and public entry points for Orchestration operations.
package management

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tetsup/flexraid/pkg/distribution"
	physicalio "github.com/tetsup/flexraid/pkg/io"
	metrics "github.com/tetsup/flexraid/pkg/metrics"
	"github.com/tetsup/flexraid/pkg/orchestration"
	"github.com/tetsup/flexraid/pkg/shared"
)

type foregroundContextKey struct{}

type Management struct {
	stateMu                        sync.RWMutex
	workerLifecycleMu              sync.Mutex
	placementReservationMu         sync.Mutex
	driveControlStateMu            sync.RWMutex
	cleanupPermissionUpdateMu      sync.Mutex
	orchestration                  *orchestration.Orchestration
	distribution                   *distribution.Distribution
	ios                            []*physicalio.IO
	driveOrder                     []string
	drives                         map[string]DriveConfig
	driveControlStates             map[string]DriveControlState
	driveReservations              map[string]map[string]uint64
	driveReservationBaseline       map[string]map[string]uint64
	placementReservationCompleted  map[string]time.Time
	cleanupPermissionStore         *shared.CleanupPermissionStore
	backgroundProcessesStarted     bool
	scheduler                      *Scheduler
	foregroundSequence             atomic.Uint64
	metricsQueue                   *metrics.EventQueue
	metricsDistributionInitialized bool
	trace                          *traceRecorder
	grpcMu                         sync.Mutex
	grpcServer                     grpcServer
	grpcSocketPath                 string
	disableCleanupWorker           bool
	backgroundDispatcher           *BackgroundDispatcher
	cacheSafetyPolicy              CacheSafetyPolicy
	backgroundRunCancel            context.CancelFunc
	backgroundRunDone              chan struct{}
}

func New(request NewRequest) (*Management, error) {
	if request.Orchestration == nil && request.Initialization == nil && request.Config.GRPCSocketPath == "" {
		return nil, fmt.Errorf("Orchestration layer or initialization task is required")
	}
	policy := DefaultCacheSafetyPolicy()
	if request.Config.CacheSafetyPolicy != nil {
		policy = *request.Config.CacheSafetyPolicy
	}
	if err := policy.validate(); err != nil {
		return nil, fmt.Errorf("invalid cache safety policy: %w", err)
	}
	drives, err := validateDriveConfig(request.Config.Disks)
	if err != nil {
		return nil, err
	}
	driveOrder := configuredDriveOrder(request.Config.Disks)
	if request.Distribution != nil && len(request.IOs) != len(driveOrder) {
		return nil, fmt.Errorf("I/O metrics source count %d does not match configured drive count %d", len(request.IOs), len(driveOrder))
	}
	sharedPermissions := make([]shared.DriveCleanupPermission, len(driveOrder))
	for index, drive := range request.Config.Disks {
		sharedPermissions[index] = shared.DriveCleanupPermission{DeleteDeprecatedVersionsAllowed: drive.CleanupDeleteDeprecatedVersionsAllowed, PreserveAbnormalDataAllowed: drive.CleanupPreserveAbnormalDataAllowed, DeleteLogicalObjectsAllowed: drive.CleanupDeleteLogicalObjectsAllowed}
	}
	permissionStore := request.CleanupPermissions
	if permissionStore == nil {
		permissionStore = shared.NewCleanupPermissionStore(sharedPermissions)
	} else if len(permissionStore.Snapshot().Drives) != len(driveOrder) {
		return nil, fmt.Errorf("cleanup permission store drive count does not match Management configuration")
	}
	dispatcher := NewBackgroundDispatcher()
	layer := &Management{
		orchestration:                 request.Orchestration,
		distribution:                  request.Distribution,
		ios:                           append([]*physicalio.IO(nil), request.IOs...),
		driveOrder:                    driveOrder,
		drives:                        drives,
		driveControlStates:            make(map[string]DriveControlState, len(driveOrder)),
		driveReservations:             make(map[string]map[string]uint64, len(driveOrder)),
		driveReservationBaseline:      make(map[string]map[string]uint64, len(driveOrder)),
		placementReservationCompleted: make(map[string]time.Time),
		cleanupPermissionStore:        permissionStore,
		trace:                         newTraceRecorder(),
		grpcSocketPath:                request.Config.GRPCSocketPath,
		disableCleanupWorker:          request.Config.DisableCleanupWorker,
		backgroundDispatcher:          dispatcher,
		cacheSafetyPolicy:             policy,
	}
	if request.Distribution != nil {
		request.Distribution.SetTraceRecorder(layer.trace)
	}
	if request.Orchestration != nil {
		request.Orchestration.SetTraceRecorder(layer.trace)
	}
	if receiver, ok := request.Initialization.(cleanupPermissionStoreReceiver); ok {
		receiver.SetCleanupPermissionStore(permissionStore)
	}
	if request.Orchestration != nil {
		if err := request.Orchestration.SetCleanupPermissionStore(permissionStore); err != nil {
			return nil, err
		}
	}
	initialization := request.Initialization
	if initialization == nil && request.Config.GRPCSocketPath != "" {
		initialization = InitializationTaskFunc(func(context.Context) (bool, error) { return true, nil })
	}
	if request.Orchestration != nil {
		if err := layer.registerOrchestrationWritebackWorker(); err != nil {
			return nil, err
		}
		if !layer.disableCleanupWorker {
			if err := layer.registerOrchestrationCleanupWorker(); err != nil {
				return nil, err
			}
		}
	}
	if initialization != nil {
		layer.scheduler = NewSchedulerWithLifecycleHooks(
			initialization,
			BackgroundTaskFunc(layer.nextBackgroundUnit),
			layer.lifecycleHooks(),
		)
		layer.scheduler.SetCacheSafetyCheck(layer.observeCacheSafety)
	}

	if err := layer.initializeMetricsQueue(request.Distribution); err != nil {
		if layer.metricsQueue != nil {
			layer.metricsQueue.Close()
			_ = layer.metricsQueue.Wait(context.Background())
		}
		return nil, err
	}
	if request.Orchestration != nil {
		if err := request.Orchestration.SetMetricsPublisher(layer.metricsQueue); err != nil {
			layer.metricsQueue.Close()
			_ = layer.metricsQueue.Wait(context.Background())
			return nil, err
		}
	}
	layer.backgroundDispatcher.SetMetricsPublisher(layer.metricsQueue)
	for _, wwn := range layer.driveOrder {
		config := layer.drives[wwn]
		policy := shared.DriveCleanupPermission{DeleteDeprecatedVersionsAllowed: config.CleanupDeleteDeprecatedVersionsAllowed, PreserveAbnormalDataAllowed: config.CleanupPreserveAbnormalDataAllowed, DeleteLogicalObjectsAllowed: config.CleanupDeleteLogicalObjectsAllowed}
		state := DriveControlState{Observation: DriveRuntimeObservation{WWN: wwn}, OperationalState: DriveOperationalUnavailable, SMARTHealthAssessment: "Unknown"}
		applyDriveCleanupPolicy(&state, policy)
		layer.storeDriveControlState(wwn, state)
	}
	if err := layer.metricsQueue.WaitIdle(context.Background()); err != nil {
		return nil, fmt.Errorf("apply initial Management reference events: %w", err)
	}
	return layer, nil
}

// [ExecutionSchedulerContract]
// RunForeground admits one complete Foreground callback. Nested Management APIs
// reuse the derived context and do not register another request.
func (layer *Management) RunForeground(ctx context.Context, run ForegroundOperation) error {
	if layer == nil {
		return fmt.Errorf("Management layer is required")
	}
	if ctx == nil {
		if layer.scheduler != nil {
			return fmt.Errorf("foreground operation context is required")
		}
		ctx = context.Background()
	}
	if run == nil {
		return fmt.Errorf("foreground operation is required")
	}
	if ctx.Value(foregroundContextKey{}) == layer {
		return run(ctx)
	}
	return layer.runForeground(ctx, func(operationContext context.Context) error {
		return run(context.WithValue(operationContext, foregroundContextKey{}, layer))
	})
}

func (layer *Management) runForeground(ctx context.Context, run ForegroundOperation) error {
	return layer.runForegroundMode(ctx, run, false)
}

func (layer *Management) runForegroundMode(ctx context.Context, run ForegroundOperation, bookkeeping bool, cacheRead ...bool) error {
	if run == nil {
		return fmt.Errorf("foreground operation is required")
	}
	// Handle release is bookkeeping: once requested, it must finish even if
	// the FUSE request context is cancelled while the Scheduler is admitting it.
	if bookkeeping && ctx != nil {
		ctx = context.WithoutCancel(ctx)
	}
	if ctx != nil && ctx.Value(foregroundContextKey{}) == layer {
		return run(ctx)
	}
	if layer.scheduler == nil {
		if ctx != nil {
			return run(ctx)
		}
		return run(context.Background())
	}
	if ctx == nil {
		return fmt.Errorf("foreground operation context is required")
	}
	id := fmt.Sprintf("management-foreground-%d", layer.foregroundSequence.Add(1))
	isCacheRead := len(cacheRead) > 0 && cacheRead[0]
	handle, err := layer.scheduler.submitForeground(ctx, id, run, bookkeeping, isCacheRead)
	if err != nil {
		return err
	}
	return handle.Wait(ctx)
}

func (layer *Management) Cleanup(request orchestration.CleanupRequest) (response orchestration.CleanupResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("Cleanup", started, err) }()
	orchestrationLayer, admissionErr := layer.orchestrationFor(operationNatureCleanupExecution)
	if admissionErr != nil {
		return orchestration.CleanupResponse{}, admissionErr
	}
	err = layer.runForeground(request.Context, func(operationContext context.Context) error {
		request.Context = operationContext
		response, err = orchestrationLayer.Cleanup(request)
		return err
	})
	return response, err
}

func (layer *Management) Create(request orchestration.CreateRequest) (response orchestration.CreateResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("Create", started, err) }()
	if layer.Phase() == LifecycleCacheLimited {
		return orchestration.CreateResponse{}, distribution.ErrCacheLimited
	}
	orchestrationLayer, admissionErr := layer.orchestrationFor(operationNaturePOSIX)
	if admissionErr != nil {
		return orchestration.CreateResponse{}, admissionErr
	}
	err = layer.runForeground(request.Context, func(operationContext context.Context) error {
		if layer.Phase() == LifecycleCacheLimited {
			return distribution.ErrCacheLimited
		}
		request.Context = operationContext
		response, err = orchestrationLayer.Create(request)
		return err
	})
	return response, err
}

func (layer *Management) Flush(request orchestration.FlushRequest) (response orchestration.FlushResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("Flush", started, err) }()
	orchestrationLayer, admissionErr := layer.orchestrationFor(operationNaturePOSIX)
	if admissionErr != nil {
		return orchestration.FlushResponse{}, admissionErr
	}
	err = layer.runForeground(request.Context, func(operationContext context.Context) error {
		request.Context = operationContext
		response, err = orchestrationLayer.Flush(request)
		return err
	})
	return response, err
}

func (layer *Management) Fsync(request orchestration.FsyncRequest) (response orchestration.FsyncResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("Fsync", started, err) }()
	orchestrationLayer, admissionErr := layer.orchestrationFor(operationNaturePOSIX)
	if admissionErr != nil {
		return orchestration.FsyncResponse{}, admissionErr
	}
	err = layer.runForeground(request.Context, func(operationContext context.Context) error {
		request.Context = operationContext
		response, err = orchestrationLayer.Fsync(request)
		return err
	})
	return response, err
}

func (layer *Management) GetAttr(request orchestration.GetAttrRequest) (response orchestration.GetAttrResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("GetAttr", started, err) }()
	orchestrationLayer, admissionErr := layer.orchestrationFor(operationNaturePOSIX)
	if admissionErr != nil {
		return orchestration.GetAttrResponse{}, admissionErr
	}
	err = layer.runForeground(request.Context, func(operationContext context.Context) error {
		request.Context = operationContext
		response, err = orchestrationLayer.GetAttr(request)
		return err
	})
	return response, err
}

func (layer *Management) Link(request orchestration.LinkRequest) (response orchestration.LinkResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("Link", started, err) }()
	if layer.Phase() == LifecycleCacheLimited {
		return orchestration.LinkResponse{}, distribution.ErrCacheLimited
	}
	orchestrationLayer, admissionErr := layer.orchestrationFor(operationNaturePOSIX)
	if admissionErr != nil {
		return orchestration.LinkResponse{}, admissionErr
	}
	err = layer.runForeground(request.Context, func(operationContext context.Context) error {
		if layer.Phase() == LifecycleCacheLimited {
			return distribution.ErrCacheLimited
		}
		request.Context = operationContext
		response, err = orchestrationLayer.Link(request)
		return err
	})
	return response, err
}

func (layer *Management) Lookup(request orchestration.LookupRequest) (response orchestration.LookupResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("Lookup", started, err) }()
	orchestrationLayer, admissionErr := layer.orchestrationFor(operationNaturePOSIX)
	if admissionErr != nil {
		return orchestration.LookupResponse{}, admissionErr
	}
	err = layer.runForeground(request.Context, func(operationContext context.Context) error {
		request.Context = operationContext
		response, err = orchestrationLayer.Lookup(request)
		return err
	})
	return response, err
}

func (layer *Management) Mkdir(request orchestration.MkdirRequest) (response orchestration.MkdirResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("Mkdir", started, err) }()
	if layer.Phase() == LifecycleCacheLimited {
		return orchestration.MkdirResponse{}, distribution.ErrCacheLimited
	}
	orchestrationLayer, admissionErr := layer.orchestrationFor(operationNaturePOSIX)
	if admissionErr != nil {
		return orchestration.MkdirResponse{}, admissionErr
	}
	err = layer.runForeground(request.Context, func(operationContext context.Context) error {
		if layer.Phase() == LifecycleCacheLimited {
			return distribution.ErrCacheLimited
		}
		request.Context = operationContext
		response, err = orchestrationLayer.Mkdir(request)
		return err
	})
	return response, err
}

func (layer *Management) Open(request orchestration.OpenRequest) (response orchestration.OpenResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("Open", started, err) }()
	orchestrationLayer, admissionErr := layer.orchestrationFor(operationNaturePOSIX)
	if admissionErr != nil {
		return orchestration.OpenResponse{}, admissionErr
	}
	err = layer.runForeground(request.Context, func(operationContext context.Context) error {
		request.Context = operationContext
		response, err = orchestrationLayer.Open(request)
		return err
	})
	return response, err
}

func (layer *Management) Release(request orchestration.ReleaseRequest) (response orchestration.ReleaseResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("Release", started, err) }()
	orchestrationLayer, admissionErr := layer.orchestrationFor(operationNatureBookkeeping)
	if admissionErr != nil {
		return orchestration.ReleaseResponse{}, admissionErr
	}
	err = layer.runForegroundMode(request.Context, func(operationContext context.Context) error {
		request.Context = operationContext
		response, err = orchestrationLayer.Release(request)
		return err
	}, true)
	return response, err
}

func (layer *Management) Read(request orchestration.ReadRequest) (response orchestration.ReadResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("Read", started, err) }()
	orchestrationLayer, admissionErr := layer.orchestrationFor(operationNatureCacheRead)
	if admissionErr != nil {
		return orchestration.ReadResponse{}, admissionErr
	}
	err = layer.runForegroundMode(request.Context, func(operationContext context.Context) error {
		request.Context = operationContext
		request.DenyDistributionRead = func() bool { return layer.Phase() == LifecycleCacheLimited }
		response, err = orchestrationLayer.Read(request)
		return err
	}, false, true)
	return response, err
}

func (layer *Management) ReadDir(request orchestration.ReadDirRequest) (response orchestration.ReadDirResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("ReadDir", started, err) }()
	orchestrationLayer, admissionErr := layer.orchestrationFor(operationNaturePOSIX)
	if admissionErr != nil {
		return orchestration.ReadDirResponse{}, admissionErr
	}
	err = layer.runForeground(request.Context, func(operationContext context.Context) error {
		request.Context = operationContext
		response, err = orchestrationLayer.ReadDir(request)
		return err
	})
	return response, err
}

func (layer *Management) ReadLink(request orchestration.ReadLinkRequest) (response orchestration.ReadLinkResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("ReadLink", started, err) }()
	orchestrationLayer, admissionErr := layer.orchestrationFor(operationNaturePOSIX)
	if admissionErr != nil {
		return orchestration.ReadLinkResponse{}, admissionErr
	}
	err = layer.runForeground(request.Context, func(operationContext context.Context) error {
		request.Context = operationContext
		response, err = orchestrationLayer.ReadLink(request)
		return err
	})
	return response, err
}

func (layer *Management) Rename(request orchestration.RenameRequest) (response orchestration.RenameResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("Rename", started, err) }()
	orchestrationLayer, admissionErr := layer.orchestrationFor(operationNaturePOSIX)
	if admissionErr != nil {
		return orchestration.RenameResponse{}, admissionErr
	}
	err = layer.runForeground(request.Context, func(operationContext context.Context) error {
		request.Context = operationContext
		response, err = orchestrationLayer.Rename(request)
		return err
	})
	return response, err
}

func (layer *Management) Rmdir(request orchestration.RmdirRequest) (response orchestration.RmdirResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("Rmdir", started, err) }()
	orchestrationLayer, admissionErr := layer.orchestrationFor(operationNaturePOSIX)
	if admissionErr != nil {
		return orchestration.RmdirResponse{}, admissionErr
	}
	err = layer.runForeground(request.Context, func(operationContext context.Context) error {
		request.Context = operationContext
		response, err = orchestrationLayer.Rmdir(request)
		return err
	})
	return response, err
}

func (layer *Management) SetAttr(request orchestration.SetAttrRequest) (response orchestration.SetAttrResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("SetAttr", started, err) }()
	orchestrationLayer, admissionErr := layer.orchestrationFor(operationNaturePOSIX)
	if admissionErr != nil {
		return orchestration.SetAttrResponse{}, admissionErr
	}
	err = layer.runForeground(request.Context, func(operationContext context.Context) error {
		request.Context = operationContext
		request.DenyCacheGrowth = func() bool { return layer.Phase() == LifecycleCacheLimited }
		response, err = orchestrationLayer.SetAttr(request)
		return err
	})
	return response, err
}

func (layer *Management) StatFs(request orchestration.StatFsRequest) (response orchestration.StatFsResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("StatFs", started, err) }()
	orchestrationLayer, admissionErr := layer.orchestrationFor(operationNaturePOSIX)
	if admissionErr != nil {
		return orchestration.StatFsResponse{}, admissionErr
	}
	err = layer.runForeground(request.Context, func(operationContext context.Context) error {
		request.Context = operationContext
		response, err = orchestrationLayer.StatFs(request)
		return err
	})
	return response, err
}

func (layer *Management) Symlink(request orchestration.SymlinkRequest) (response orchestration.SymlinkResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("Symlink", started, err) }()
	if layer.Phase() == LifecycleCacheLimited {
		return orchestration.SymlinkResponse{}, distribution.ErrCacheLimited
	}
	orchestrationLayer, admissionErr := layer.orchestrationFor(operationNaturePOSIX)
	if admissionErr != nil {
		return orchestration.SymlinkResponse{}, admissionErr
	}
	err = layer.runForeground(request.Context, func(operationContext context.Context) error {
		if layer.Phase() == LifecycleCacheLimited {
			return distribution.ErrCacheLimited
		}
		request.Context = operationContext
		response, err = orchestrationLayer.Symlink(request)
		return err
	})
	return response, err
}

func (layer *Management) Truncate(request orchestration.TruncateRequest) (response orchestration.TruncateResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("Truncate", started, err) }()
	orchestrationLayer, admissionErr := layer.orchestrationFor(operationNaturePOSIX)
	if admissionErr != nil {
		return orchestration.TruncateResponse{}, admissionErr
	}
	err = layer.runForeground(request.Context, func(operationContext context.Context) error {
		request.Context = operationContext
		request.DenyCacheGrowth = func() bool { return layer.Phase() == LifecycleCacheLimited }
		response, err = orchestrationLayer.Truncate(request)
		return err
	})
	return response, err
}

func (layer *Management) Unlink(request orchestration.UnlinkRequest) (response orchestration.UnlinkResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("Unlink", started, err) }()
	orchestrationLayer, admissionErr := layer.orchestrationFor(operationNaturePOSIX)
	if admissionErr != nil {
		return orchestration.UnlinkResponse{}, admissionErr
	}
	err = layer.runForeground(request.Context, func(operationContext context.Context) error {
		request.Context = operationContext
		response, err = orchestrationLayer.Unlink(request)
		return err
	})
	return response, err
}

func (layer *Management) Write(request orchestration.WriteRequest) (response orchestration.WriteResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("Write", started, err) }()
	orchestrationLayer, admissionErr := layer.orchestrationFor(operationNaturePOSIX)
	if admissionErr != nil {
		return orchestration.WriteResponse{}, admissionErr
	}
	err = layer.runForeground(request.Context, func(operationContext context.Context) error {
		request.Context = operationContext
		request.DenyCacheGrowth = func() bool { return layer.Phase() == LifecycleCacheLimited }
		response, err = orchestrationLayer.Write(request)
		return err
	})
	return response, err
}
