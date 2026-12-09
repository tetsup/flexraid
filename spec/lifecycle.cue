package spec

// [LifecyclePhase]
#LifecyclePhase: "Initializing" | "Ready" | "Draining" | "Maintenance" | "Failed"

// [OperationClass]
// Groups are based on the operation's effect and safety boundary, not its CLI prefix.
#OperationClass: "POSIX" | "Bookkeeping" | "Observation" | "Audit" | "MaintenanceRequest" | "Reinitialize" | "Stop" | "CleanupExecution" | "CleanupPolicyMutation"

// [Errno]
#Errno: "EBUSY" | "EIO"

// [AdmissionRule]
#AdmissionRule: close({
	phase:     #LifecyclePhase
	operation: #OperationClass
	accepted:  bool
	errno?:    #Errno

	if operation == "POSIX" && phase == "Ready" {accepted: true}
	if operation == "POSIX" && phase != "Ready" {accepted: false}
	if operation == "POSIX" && phase == "Failed" {errno: "EIO"}
	if operation == "POSIX" && phase != "Failed" && phase != "Ready" {errno: "EBUSY"}

	if operation == "Bookkeeping" || operation == "Observation" || operation == "Stop" || operation == "CleanupPolicyMutation" {accepted: true}

	if operation == "Audit" && (phase == "Ready" || phase == "Maintenance" || phase == "Failed") {accepted: true}
	if operation == "Audit" && (phase == "Initializing" || phase == "Draining") {accepted: false, errno: "EBUSY"}

	if operation == "MaintenanceRequest" && phase != "Initializing" {accepted: true}
	if operation == "MaintenanceRequest" && phase == "Initializing" {accepted: false, errno: "EBUSY"}

	if operation == "Reinitialize" && phase == "Maintenance" {accepted: true}
	if operation == "Reinitialize" && phase != "Maintenance" {accepted: false, errno: "EBUSY"}

	if operation == "CleanupExecution" && (phase == "Ready" || phase == "Maintenance") {accepted: true}
	if operation == "CleanupExecution" && phase == "Failed" {accepted: false, errno: "EIO"}
	if operation == "CleanupExecution" && (phase == "Initializing" || phase == "Draining") {accepted: false, errno: "EBUSY"}
})

// [AdmissionMatrix]
#AdmissionMatrix: [...#AdmissionRule]

// [MapIntegrityCounter]
#MapIntegrityCounter: close({
	mapKind: "Orchestration.HeaderMap" | "Orchestration.ObjectMap" | "Orchestration.DirectoryChildrenMap" | "Orchestration.StripeCacheMap" | "Orchestration.DeletionQueueMap" | "Orchestration.ProtectedObjectsMap" | "Distribution.ObjectMap" | "Distribution.StripeMap" | "Distribution.StripeChunksMap" | "Distribution.VersionChunksMap" | "Distribution.VersionMissingMap" | "Distribution.OrphanMap" | "Distribution.CleanupQueuePendingMap" | "Distribution.CleanupQueueInFlightMap"
	entryKey: string & != ""
	lastResult: "Normal" | "Anomaly"
	anomalyCount: int & >=0
	failureThreshold: int & >0
	if lastResult == "Normal" {anomalyCount: 0}
	if lastResult == "Anomaly" {anomalyCount: >0}
})

// [LifecycleDriveFailure]
#LifecycleDriveFailure: close({
	availableDriveCount: int & >=0
	failed: availableDriveCount == 0
})

// [MapIntegrityFailure]
#MapIntegrityFailure: close({
	counter: #MapIntegrityCounter
	failed: counter.anomalyCount >= counter.failureThreshold
})

// [SystemFailureCondition]
#SystemFailureCondition: close({
	availableDriveCount: int & >=0
	mapCounters: [...#MapIntegrityCounter]
	failed: availableDriveCount == 0 || len([for counter in mapCounters if counter.anomalyCount >= counter.failureThreshold {counter}]) > 0
})

// [Transition]
#Transition:
	{from: "Initializing", to: "Ready", trigger: "InitializationCompleted"} |
	{from: "Initializing", to: "Failed", trigger: "InitializationFailedSystemFailure"} |
	{from: "Initializing", to: "Maintenance", trigger: "InitializationFailedRecoverable"} |
	{from: "Initializing", to: "Maintenance", trigger: "StopAtInitializationBoundary"} |
	{from: "Ready", to: "Draining", trigger: "ExclusiveRequested"} |
	{from: "Ready", to: "Draining", trigger: "MaintenanceRequested"} |
	{from: "Ready", to: "Failed", trigger: "NoAvailableDrive"} |
	{from: "Ready", to: "Failed", trigger: "MapIntegrityThresholdExceeded"} |
	{from: "Ready", to: "Failed", trigger: "FatalError"} |
	{from: "Draining", to: "Maintenance", trigger: "ActiveWorkDrained"} |
	{from: "Failed", to: "Draining", trigger: "MaintenanceRequested"} |
	{from: "Draining", to: "Failed", trigger: "NoAvailableDrive"} |
	{from: "Draining", to: "Failed", trigger: "MapIntegrityThresholdExceeded"} |
	{from: "Draining", to: "Failed", trigger: "FatalError"} |
	{from: "Maintenance", to: "Initializing", trigger: "ReinitializeRequested"} |
	{from: "Maintenance", to: "Failed", trigger: "NoAvailableDrive"} |
	{from: "Maintenance", to: "Failed", trigger: "MapIntegrityThresholdExceeded"} |
	{from: "Maintenance", to: "Failed", trigger: "FatalError"} |
	{from: "Failed", to: "Failed", trigger: "StopRequested"}

// [TransitionSet]
#TransitionSet: [...#Transition]

// [LifecycleSnapshotIntegrity]
#LifecycleSnapshotIntegrity: {
	phase: #LifecyclePhase
	activeOperations: [...(string & != "")]
	exclusiveQueue: [...{
		id: string & != ""
		kind: "Maintenance" | "Stop"
	}]
	runningExclusive?: {
		id: string & != ""
		kind: "Maintenance" | "Stop"
	}
	stopRequested: bool
	backgroundUnit: string
	initializationStarted: bool

	if initializationStarted {
		phase: "Initializing"
	}
	if phase == "Initializing" {
		activeOperations: []
		backgroundUnit: ""
	}
	if phase == "Maintenance" {
		initializationStarted: false
		activeOperations: []
		backgroundUnit: ""
	}
	if runningExclusive != _|_ {
		phase: "Maintenance" | "Failed"
	}
}

#LifecycleSnapshot: #LifecycleSnapshotIntegrity

admissionMatrix: #AdmissionMatrix & [
	{phase: "Initializing", operation: "POSIX", accepted: false, errno: "EBUSY"},
	{phase: "Initializing", operation: "Bookkeeping", accepted: true},
	{phase: "Initializing", operation: "Observation", accepted: true},
	{phase: "Initializing", operation: "Audit", accepted: false, errno: "EBUSY"},
	{phase: "Initializing", operation: "MaintenanceRequest", accepted: false, errno: "EBUSY"},
	{phase: "Initializing", operation: "Reinitialize", accepted: false, errno: "EBUSY"},
	{phase: "Initializing", operation: "Stop", accepted: true},
	{phase: "Initializing", operation: "CleanupExecution", accepted: false, errno: "EBUSY"},
	{phase: "Initializing", operation: "CleanupPolicyMutation", accepted: true},
	{phase: "Ready", operation: "POSIX", accepted: true},
	{phase: "Ready", operation: "Bookkeeping", accepted: true},
	{phase: "Ready", operation: "Observation", accepted: true},
	{phase: "Ready", operation: "Audit", accepted: true},
	{phase: "Ready", operation: "MaintenanceRequest", accepted: true},
	{phase: "Ready", operation: "Reinitialize", accepted: false, errno: "EBUSY"},
	{phase: "Ready", operation: "Stop", accepted: true},
	{phase: "Ready", operation: "CleanupExecution", accepted: true},
	{phase: "Ready", operation: "CleanupPolicyMutation", accepted: true},
	{phase: "Draining", operation: "POSIX", accepted: false, errno: "EBUSY"},
	{phase: "Draining", operation: "Bookkeeping", accepted: true},
	{phase: "Draining", operation: "Observation", accepted: true},
	{phase: "Draining", operation: "Audit", accepted: false, errno: "EBUSY"},
	{phase: "Draining", operation: "MaintenanceRequest", accepted: true},
	{phase: "Draining", operation: "Reinitialize", accepted: false, errno: "EBUSY"},
	{phase: "Draining", operation: "Stop", accepted: true},
	{phase: "Draining", operation: "CleanupExecution", accepted: false, errno: "EBUSY"},
	{phase: "Draining", operation: "CleanupPolicyMutation", accepted: true},
	{phase: "Maintenance", operation: "POSIX", accepted: false, errno: "EBUSY"},
	{phase: "Maintenance", operation: "Bookkeeping", accepted: true},
	{phase: "Maintenance", operation: "Observation", accepted: true},
	{phase: "Maintenance", operation: "Audit", accepted: true},
	{phase: "Maintenance", operation: "MaintenanceRequest", accepted: true},
	{phase: "Maintenance", operation: "Reinitialize", accepted: true},
	{phase: "Maintenance", operation: "Stop", accepted: true},
	{phase: "Maintenance", operation: "CleanupExecution", accepted: true},
	{phase: "Maintenance", operation: "CleanupPolicyMutation", accepted: true},
	{phase: "Failed", operation: "POSIX", accepted: false, errno: "EIO"},
	{phase: "Failed", operation: "Bookkeeping", accepted: true},
	{phase: "Failed", operation: "Observation", accepted: true},
	{phase: "Failed", operation: "Audit", accepted: true},
	{phase: "Failed", operation: "MaintenanceRequest", accepted: true},
	{phase: "Failed", operation: "Reinitialize", accepted: false, errno: "EBUSY"},
	{phase: "Failed", operation: "Stop", accepted: true},
	{phase: "Failed", operation: "CleanupExecution", accepted: false, errno: "EIO"},
	{phase: "Failed", operation: "CleanupPolicyMutation", accepted: true},
]

transitions: #TransitionSet & [
	{from: "Initializing", to: "Ready", trigger: "InitializationCompleted"},
	{from: "Initializing", to: "Failed", trigger: "InitializationFailedSystemFailure"},
	{from: "Initializing", to: "Maintenance", trigger: "InitializationFailedRecoverable"},
	{from: "Initializing", to: "Maintenance", trigger: "StopAtInitializationBoundary"},
	{from: "Ready", to: "Draining", trigger: "ExclusiveRequested"},
	{from: "Ready", to: "Draining", trigger: "MaintenanceRequested"},
	{from: "Ready", to: "Failed", trigger: "NoAvailableDrive"},
	{from: "Ready", to: "Failed", trigger: "MapIntegrityThresholdExceeded"},
	{from: "Ready", to: "Failed", trigger: "FatalError"},
	{from: "Draining", to: "Maintenance", trigger: "ActiveWorkDrained"},
	{from: "Failed", to: "Draining", trigger: "MaintenanceRequested"},
	{from: "Draining", to: "Failed", trigger: "NoAvailableDrive"},
	{from: "Draining", to: "Failed", trigger: "MapIntegrityThresholdExceeded"},
	{from: "Draining", to: "Failed", trigger: "FatalError"},
	{from: "Maintenance", to: "Initializing", trigger: "ReinitializeRequested"},
	{from: "Maintenance", to: "Failed", trigger: "NoAvailableDrive"},
	{from: "Maintenance", to: "Failed", trigger: "MapIntegrityThresholdExceeded"},
	{from: "Maintenance", to: "Failed", trigger: "FatalError"},
	{from: "Failed", to: "Failed", trigger: "StopRequested"},
]

// TODO: 未確定 - Stop 完了後は Lifecycle の追加状態を設けずプロセス終了要求を出す。
//       したがって終了後状態はこの5状態の遷移モデルに含めない。
// TODO: 未確定 - ExclusiveFailed の失敗後遷移は実行中の要求種別・残存キュー・現在 Phase に依存する。
//       reducer は settleLifecycle / 次要求起動を含む複合処理のため、単一の Phase 間遷移だけでは表現しきれない。
// [OperationClassScope]
// POSIX: ordinary FUSE filesystem operations, including Flush; accepted only in Ready.
// Bookkeeping: Release / Releasedir / Forget / Interrupt; accepted in every phase so
// kernel resources can be released even when ordinary filesystem operations are denied.
// Observation: low-cost status, list, metrics, and cleanup-progress queries; all phases.
// Audit: potentially expensive read-only inspection/scan; Ready, Maintenance, and Failed.
// MaintenanceRequest: enter/continue the common Draining -> Maintenance path; a request
// may join an existing Draining operation or be idempotent in Maintenance.
// Reinitialize: Maintenance -> Initializing only; Ready follows only on successful init.
// Stop: request Worker shutdown at a safe boundary; accepted in every phase.
// CleanupExecution: an explicit request to run a cleanup cycle through its owning layer;
// Ready or Maintenance only. It does not select candidates or bypass autonomous cleanup
// ownership, and is not a MaintenanceExecutor WorkItem.
// CleanupPolicyMutation: update permission flags only; it does not invoke a cleanup
// operation itself. A running autonomous worker may observe the new permission at its
// next safe unit. It is safe to accept in every phase. Policy reads are Observation.
// Controller-only commands (frcon serve/system start/system stop/config show/validate/reload)
// do not target a Worker Lifecycle and are outside this matrix. Worker process start is
// likewise outside the matrix; it creates a Worker whose first phase is Initializing.
// No CLI command is currently named for MaintenanceRequest or Reinitialize. Recovery and
// Scrub are workflow concepts, not enumerated CLI commands; their operation-level admission
// must be assigned when their public command/API surface is specified.


#LifecycleFixture: {
	snapshot: #LifecycleSnapshot
	transition: #Transition
}
