// Package management provides lifecycle admission and public entry points for Orchestration operations.
package management

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/tetsup/flexraid/pkg/distribution"
	physicalio "github.com/tetsup/flexraid/pkg/io"
	"github.com/tetsup/flexraid/pkg/orchestration"
	"github.com/tetsup/flexraid/pkg/shared"
)

type Management struct {
	stateMu                       sync.RWMutex
	workerLifecycleMu             sync.Mutex
	placementReservationMu        sync.Mutex
	driveControlStateMu           sync.RWMutex
	cleanupPermissionUpdateMu     sync.Mutex
	orchestration                 *orchestration.Orchestration
	distribution                  *distribution.Distribution
	ios                           []*physicalio.IO
	driveOrder                    []string
	drives                        map[string]DriveConfig
	driveControlStates            map[string]DriveControlState
	driveReservations             map[string]map[string]uint64
	driveReservationBaseline      map[string]map[string]uint64
	placementReservationCompleted map[string]time.Time
	cleanupPermissionStore        *shared.CleanupPermissionStore
	backgroundProcessesStarted    bool
	scheduler                     *Scheduler
	metrics                       *metricsCollector
	trace                         *traceRecorder
	grpcMu                        sync.Mutex
	grpcServer                    grpcServer
	grpcSocketPath                string
	disableCleanupWorker          bool
}

func New(request NewRequest) (*Management, error) {
	if request.Orchestration == nil && request.Initialization == nil && request.Config.GRPCSocketPath == "" {
		return nil, fmt.Errorf("Orchestration layer or initialization task is required")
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
		metrics:                       newMetricsCollector(),
		trace:                         newTraceRecorder(),
		grpcSocketPath:                request.Config.GRPCSocketPath,
		disableCleanupWorker:          request.Config.DisableCleanupWorker,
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
	if initialization != nil {
		layer.scheduler = NewSchedulerWithLifecycleHooks(initialization, nil, layer.lifecycleHooks())
	}

	return layer, nil
}

func (layer *Management) Cleanup(request orchestration.CleanupRequest) (response orchestration.CleanupResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("Cleanup", started, err) }()
	orchestrationLayer, admissionErr := layer.orchestrationFor(operationNatureCleanupExecution)
	if admissionErr != nil {
		return orchestration.CleanupResponse{}, admissionErr
	}
	return orchestrationLayer.CleanupLocked(request)
}

func (layer *Management) runOrchestrationCleanup(ctx context.Context) (err error) {
	started := time.Now()
	defer func() { layer.recordOperation("OrchestrationCleanup", started, err) }()
	if layer.Phase() != LifecycleReady {
		return nil
	}
	orchestrationLayer, admissionErr := layer.orchestrationFor(operationNatureOrchestrationCleanup)
	if admissionErr != nil {
		return admissionErr
	}
	_, err = orchestrationLayer.CleanupLocked(orchestration.CleanupRequest{Context: ctx})
	return err
}

func (layer *Management) Create(request orchestration.CreateRequest) (response orchestration.CreateResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("Create", started, err) }()
	orchestrationLayer, admissionErr := layer.orchestrationFor(operationNaturePOSIX)
	if admissionErr != nil {
		return orchestration.CreateResponse{}, admissionErr
	}
	return orchestrationLayer.CreateLocked(request)
}

func (layer *Management) Flush(request orchestration.FlushRequest) (response orchestration.FlushResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("Flush", started, err) }()
	orchestrationLayer, admissionErr := layer.orchestrationFor(operationNaturePOSIX)
	if admissionErr != nil {
		return orchestration.FlushResponse{}, admissionErr
	}
	return orchestrationLayer.FlushLocked(request)
}

func (layer *Management) Fsync(request orchestration.FsyncRequest) (response orchestration.FsyncResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("Fsync", started, err) }()
	orchestrationLayer, admissionErr := layer.orchestrationFor(operationNaturePOSIX)
	if admissionErr != nil {
		return orchestration.FsyncResponse{}, admissionErr
	}
	return orchestrationLayer.FsyncLocked(request)
}

func (layer *Management) GetAttr(request orchestration.GetAttrRequest) (response orchestration.GetAttrResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("GetAttr", started, err) }()
	orchestrationLayer, admissionErr := layer.orchestrationFor(operationNaturePOSIX)
	if admissionErr != nil {
		return orchestration.GetAttrResponse{}, admissionErr
	}
	return orchestrationLayer.GetAttrLocked(request)
}

func (layer *Management) Link(request orchestration.LinkRequest) (response orchestration.LinkResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("Link", started, err) }()
	orchestrationLayer, admissionErr := layer.orchestrationFor(operationNaturePOSIX)
	if admissionErr != nil {
		return orchestration.LinkResponse{}, admissionErr
	}
	return orchestrationLayer.LinkLocked(request)
}

func (layer *Management) Lookup(request orchestration.LookupRequest) (response orchestration.LookupResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("Lookup", started, err) }()
	orchestrationLayer, admissionErr := layer.orchestrationFor(operationNaturePOSIX)
	if admissionErr != nil {
		return orchestration.LookupResponse{}, admissionErr
	}
	return orchestrationLayer.LookupLocked(request)
}

func (layer *Management) Mkdir(request orchestration.MkdirRequest) (response orchestration.MkdirResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("Mkdir", started, err) }()
	orchestrationLayer, admissionErr := layer.orchestrationFor(operationNaturePOSIX)
	if admissionErr != nil {
		return orchestration.MkdirResponse{}, admissionErr
	}
	return orchestrationLayer.MkdirLocked(request)
}

func (layer *Management) Open(request orchestration.OpenRequest) (response orchestration.OpenResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("Open", started, err) }()
	orchestrationLayer, admissionErr := layer.orchestrationFor(operationNaturePOSIX)
	if admissionErr != nil {
		return orchestration.OpenResponse{}, admissionErr
	}
	return orchestrationLayer.OpenLocked(request)
}

func (layer *Management) Release(request orchestration.ReleaseRequest) (response orchestration.ReleaseResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("Release", started, err) }()
	orchestrationLayer, admissionErr := layer.orchestrationFor(operationNatureBookkeeping)
	if admissionErr != nil {
		return orchestration.ReleaseResponse{}, admissionErr
	}
	return orchestrationLayer.ReleaseLocked(request)
}

func (layer *Management) Read(request orchestration.ReadRequest) (response orchestration.ReadResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("Read", started, err) }()
	orchestrationLayer, admissionErr := layer.orchestrationFor(operationNaturePOSIX)
	if admissionErr != nil {
		return orchestration.ReadResponse{}, admissionErr
	}
	return orchestrationLayer.ReadLocked(request)
}

func (layer *Management) ReadDir(request orchestration.ReadDirRequest) (response orchestration.ReadDirResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("ReadDir", started, err) }()
	orchestrationLayer, admissionErr := layer.orchestrationFor(operationNaturePOSIX)
	if admissionErr != nil {
		return orchestration.ReadDirResponse{}, admissionErr
	}
	return orchestrationLayer.ReadDirLocked(request)
}

func (layer *Management) ReadLink(request orchestration.ReadLinkRequest) (response orchestration.ReadLinkResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("ReadLink", started, err) }()
	orchestrationLayer, admissionErr := layer.orchestrationFor(operationNaturePOSIX)
	if admissionErr != nil {
		return orchestration.ReadLinkResponse{}, admissionErr
	}
	return orchestrationLayer.ReadLinkLocked(request)
}

func (layer *Management) Rename(request orchestration.RenameRequest) (response orchestration.RenameResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("Rename", started, err) }()
	orchestrationLayer, admissionErr := layer.orchestrationFor(operationNaturePOSIX)
	if admissionErr != nil {
		return orchestration.RenameResponse{}, admissionErr
	}
	return orchestrationLayer.RenameLocked(request)
}

func (layer *Management) Rmdir(request orchestration.RmdirRequest) (response orchestration.RmdirResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("Rmdir", started, err) }()
	orchestrationLayer, admissionErr := layer.orchestrationFor(operationNaturePOSIX)
	if admissionErr != nil {
		return orchestration.RmdirResponse{}, admissionErr
	}
	return orchestrationLayer.RmdirLocked(request)
}

func (layer *Management) SetAttr(request orchestration.SetAttrRequest) (response orchestration.SetAttrResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("SetAttr", started, err) }()
	orchestrationLayer, admissionErr := layer.orchestrationFor(operationNaturePOSIX)
	if admissionErr != nil {
		return orchestration.SetAttrResponse{}, admissionErr
	}
	return orchestrationLayer.SetAttrLocked(request)
}

func (layer *Management) StatFs(request orchestration.StatFsRequest) (response orchestration.StatFsResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("StatFs", started, err) }()
	orchestrationLayer, admissionErr := layer.orchestrationFor(operationNaturePOSIX)
	if admissionErr != nil {
		return orchestration.StatFsResponse{}, admissionErr
	}
	return orchestrationLayer.StatFsLocked(request)
}

func (layer *Management) Symlink(request orchestration.SymlinkRequest) (response orchestration.SymlinkResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("Symlink", started, err) }()
	orchestrationLayer, admissionErr := layer.orchestrationFor(operationNaturePOSIX)
	if admissionErr != nil {
		return orchestration.SymlinkResponse{}, admissionErr
	}
	return orchestrationLayer.SymlinkLocked(request)
}

func (layer *Management) Truncate(request orchestration.TruncateRequest) (response orchestration.TruncateResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("Truncate", started, err) }()
	orchestrationLayer, admissionErr := layer.orchestrationFor(operationNaturePOSIX)
	if admissionErr != nil {
		return orchestration.TruncateResponse{}, admissionErr
	}
	return orchestrationLayer.TruncateLocked(request)
}

func (layer *Management) Unlink(request orchestration.UnlinkRequest) (response orchestration.UnlinkResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("Unlink", started, err) }()
	orchestrationLayer, admissionErr := layer.orchestrationFor(operationNaturePOSIX)
	if admissionErr != nil {
		return orchestration.UnlinkResponse{}, admissionErr
	}
	return orchestrationLayer.UnlinkLocked(request)
}

func (layer *Management) Write(request orchestration.WriteRequest) (response orchestration.WriteResponse, err error) {
	started := time.Now()
	defer func() { layer.recordOperation("Write", started, err) }()
	orchestrationLayer, admissionErr := layer.orchestrationFor(operationNaturePOSIX)
	if admissionErr != nil {
		return orchestration.WriteResponse{}, admissionErr
	}
	return orchestrationLayer.WriteLocked(request)
}
