package spec

// [LifecyclePhase]
#LifecyclePhase: "Initializing" | "Ready" | "Draining" | "Maintenance" | "Failed"

// [OperationClass]
#OperationClass: "POSIX" | "StateQuery" | "Bookkeeping"

// [Errno]
#Errno: "EBUSY" | "EIO"

// [AdmissionRule]
#AdmissionRule:
	{phase: "Ready", operation: "POSIX", accepted: true} |
	{phase: "Initializing", operation: "POSIX", accepted: false, errno: "EBUSY"} |
	{phase: "Draining", operation: "POSIX", accepted: false, errno: "EBUSY"} |
	{phase: "Maintenance", operation: "POSIX", accepted: false, errno: "EBUSY"} |
	{phase: "Failed", operation: "POSIX", accepted: false, errno: "EIO"} |
	{phase: #LifecyclePhase, operation: "StateQuery", accepted: true} |
	{phase: #LifecyclePhase, operation: "Bookkeeping", accepted: true}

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
	{phase: "Initializing", operation: "StateQuery", accepted: true},
	{phase: "Initializing", operation: "Bookkeeping", accepted: true},
	{phase: "Ready", operation: "POSIX", accepted: true},
	{phase: "Ready", operation: "StateQuery", accepted: true},
	{phase: "Ready", operation: "Bookkeeping", accepted: true},
	{phase: "Draining", operation: "POSIX", accepted: false, errno: "EBUSY"},
	{phase: "Draining", operation: "StateQuery", accepted: true},
	{phase: "Draining", operation: "Bookkeeping", accepted: true},
	{phase: "Maintenance", operation: "POSIX", accepted: false, errno: "EBUSY"},
	{phase: "Maintenance", operation: "StateQuery", accepted: true},
	{phase: "Maintenance", operation: "Bookkeeping", accepted: true},
	{phase: "Failed", operation: "POSIX", accepted: false, errno: "EIO"},
	{phase: "Failed", operation: "StateQuery", accepted: true},
	{phase: "Failed", operation: "Bookkeeping", accepted: true},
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
// TODO: 未確定 - Interrupt の具体的な FUSE callback 対象範囲は文書上「など」とされる。
//       Bookkeeping は Release / Releasedir / Forget / Interrupt を含む抽象分類とする。
// TODO: 未確定 - 状態照会の全 API 名と分類は固定されていない。
//       状態照会は全 Phase で受理される抽象操作として定義する。


#LifecycleFixture: {
	snapshot: #LifecycleSnapshot
	transition: #Transition
}
