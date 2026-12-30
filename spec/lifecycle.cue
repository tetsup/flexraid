package spec

import "list"

// [LifecyclePhase]
#LifecyclePhase: "Initializing" | "Ready" | "CacheLimited" | "Draining" | "Maintenance" | "Failed"

// [OperationNature]
// The nature of work is the canonical key for execution requirements and admission.
#OperationNature: "POSIX" | "CacheRead" | "Bookkeeping" | "Status" | "Observation" | "Audit" | "MaintenanceRequest" | "Reinitialize" | "Stop" | "CleanupExecution" | "CleanupPolicyMutation" | "TaskControl" | "OrchestrationWriteback" | "OrchestrationCleanup" | "ManagementBackgroundWork" | "Recovery" | "Scrub"

// [ExecutionMode]
#ExecutionMode: "Background" | "Foreground"

// [ExecutionResponse]
// Foreground work completes synchronously or is managed as a Task.
#ExecutionResponse: "Synchronous" | "Task"

// [ExecutionSchedulerState]
// The scheduler accounts for every active safe unit, including independent
// Writeback and Cleanup queues.
#ExecutionSchedulerState: close({
	activeForeground:         int & >=0
	waitingForeground:        int & >=0
	activeBackgroundUnits:    int & >=0 & <=1
	exclusiveAdmissionClosed: bool
	queuedExclusiveRequests:  int & >=0
	activeExclusive:          bool
	stopRequested:            bool
	backgroundQueuesEmpty:    *true | bool

	if activeExclusive {
		exclusiveAdmissionClosed: true
		activeForeground:         0
		activeBackgroundUnits:    0
	}
	if queuedExclusiveRequests > 0 {exclusiveAdmissionClosed: true}
	if stopRequested {exclusiveAdmissionClosed: true}
})

// [ExecutionAdmission]
// The scheduler-level gate admits work in Ready and CacheLimited; the generated
// Phase × OperationNature matrix remains the operation-specific authority.
// In CacheLimited, ordinary POSIX / CacheRead / Bookkeeping Foreground work and
// the CacheLimited-enabled Background profiles pass that matrix. Cache growth is
// enforced separately at cache mutation boundaries. New Foreground
// requests are rejected after Exclusive / Stop closes admission, except
// Bookkeeping operations. Requests registered before closure remain
// admissible even if their queue publication races behind the Exclusive request.
// In Ready, each Background unit checks Foreground demand immediately before
// dispatch. If Foreground is active or waiting, retry the check after one second;
// otherwise dispatch without an idle delay. During Draining, only existing
// Background queues may run until they report empty.
#ExecutionAdmission: close({
	state:                 #ExecutionSchedulerState
	mode:                  #ExecutionMode
	phase:                 *"Ready" | #LifecyclePhase
	bookkeeping:           *false | bool
	acceptedBeforeClosure: *false | bool
	canAccept:             bool
	canStart:              bool
	canRunAccepted:        bool
	if mode == "Foreground" {
		canAccept: (phase == "Ready" || phase == "CacheLimited") && (!state.exclusiveAdmissionClosed || bookkeeping) ||
				bookkeeping && phase != "Initializing"
		canStart:       canAccept && !state.activeExclusive
		canRunAccepted: (canAccept || acceptedBeforeClosure &&
			(phase == "Draining" || phase == "Maintenance")) && !state.activeExclusive
	}
	if mode == "Background" {
		canAccept: (phase == "Ready" || phase == "CacheLimited") && !state.exclusiveAdmissionClosed
		canStart:  (canAccept ||
			phase == "Draining" && state.exclusiveAdmissionClosed &&
			(state.queuedExclusiveRequests > 0 || state.stopRequested) && !state.backgroundQueuesEmpty) &&
			!state.activeExclusive && state.activeForeground == 0 &&
				state.waitingForeground == 0 && state.activeBackgroundUnits == 0
		canRunAccepted: canStart
	}
})

// [ExclusiveAdmission]
// Exclusive / Stop begins only after all accepted Foreground requests have
// drained, the active Background safe unit has completed, and all Background
// worker queues report empty. During Draining, existing Background queues may
// continue one safe unit at a time until empty.
#ExclusiveAdmission: close({
	state:    #ExecutionSchedulerState
	canStart: bool
	canStart: (state.queuedExclusiveRequests > 0 || state.stopRequested) &&
		state.exclusiveAdmissionClosed && !state.activeExclusive &&
		state.activeForeground == 0 && state.waitingForeground == 0 &&
		state.activeBackgroundUnits == 0 && state.backgroundQueuesEmpty
})

// [ExecutionSchedulerContract]
// Management owns one admission gate and the Background dispatcher shared by
// all independent worker queues. A callback containing multiple Management API calls registers once;
// nested calls reuse its Context. A callback containing one API call registers
// at that Management API entry. Foreground requests may run concurrently.
// Management selects a worker by priority for each safe unit. Worker queues and
// candidate state remain owned by their source layers. Writeback precedes Cleanup.
// Before each Background unit, Management checks for active / waiting Foreground
// work. If present it retries after one second; otherwise it dispatches immediately.
// Units run consecutively while no Foreground request arrives. Once all workers
// report no work, the dispatcher rechecks their queues once per second.
// Exclusive / Stop closes new Foreground admission, lets accepted Foreground
// requests drain, and continues already queued Background work at safe-unit
// boundaries until all worker queues are empty before starting Exclusive work.
// Bookkeeping requests remain admissible while normal admission is closed and
// are drained between Exclusive safe units. Handle-release Bookkeeping ignores
// request cancellation after admission. FUSE close Flush also ignores request
// cancellation after Foreground admission so dirty cache publication completes.
// The Scheduler mutex is never held
// while a granted operation executes. Continuous Foreground demand may postpone
// Background work indefinitely; Background never delays a waiting Foreground
// request beyond its current safe unit.
#ExecutionSchedulerContract: close({
	owner:                      "Management"
	foregroundEntry:            "FUSE -> Management"
	foregroundAdmissionUnit:    "CompleteFUSECallback"
	singleAPICallbackAdmission: "ManagementAPIEntry"
	nestedManagementAPIs:       "ReuseForegroundContext"
	backgroundAdmission:        "ManagementPermitPerUnit"
	backgroundDispatchOwner:    "Management"
	backgroundSelection:        "PriorityPerSafeUnit"
	backgroundInitialPriority: ["OrchestrationWriteback", "OrchestrationCleanup"]
	backgroundForegroundRetryIntervalMs:     1000
	backgroundInterUnitDelayMs:              0
	backgroundIdleRecheckIntervalMs:         1000
	backgroundQueuesIndependent:             true
	backgroundWorkerOwnsCandidateState:      true
	backgroundQueuesDrainBeforeExclusive:    true
	foregroundRegistration:                  "AtomicBeforeWaiting"
	backgroundBoundary:                      "MinimumSafeUnit"
	orchestrationCleanupUnit:                "ObjectIDPhysicalVersionCandidatesOrOneDeletedObjectStripeVersion"
	maintenanceWorkUnit:                     "ProviderMinimumSafeUnit"
	preemption:                              "BetweenUnitsOnly"
	exclusiveAdmission:                      "CloseBeforeEnqueue"
	exclusiveDrain:                          "AcceptedForegroundAndAllBackgroundQueues"
	acceptedForegroundAfterClosure:          "DrainBeforeExclusiveUnit"
	bookkeepingDuringExclusiveDrain:         true
	bookkeepingRequestCancellation:          "IgnoredAfterAdmission"
	fuseCloseFlushCancellation:              "IgnoredAfterAdmission"
	stopAdmission:                           "CloseAndDrain"
	concurrentForeground:                    true
	schedulerMutexHeldDuringExecution:       false
	backgroundMayStartWithForegroundWaiting: false
	backgroundMayStartWithForegroundActive:  false
	backgroundMayStartAfterExclusiveClosure: false
	foregroundStartsDuringBackgroundUnit:    true
	exclusiveWaitsForActiveForeground:       true
	exclusiveWaitsForActiveBackgroundUnit:   true
})

// [ExecutionProfile]
// `condition` is the single source for both execution eligibility and admission.
// Background work has no request-scoped response or Task; Foreground work does.
#ExecutionProfile: close({
	condition: [...#LifecyclePhase]
	mode:      #ExecutionMode
	response?: #ExecutionResponse
	if mode == "Foreground" {response: #ExecutionResponse}
	if mode == "Background" {response?: _|_}
})

// [OperationProfiles]
// Every nature has exactly one execution profile; operations inherit it through their nature.
#OperationProfiles: close({
	// [CacheLimitedAdmission] Ordinary POSIX operations retain Ready admission in CacheLimited.
	POSIX: #ExecutionProfile & {
		condition: ["Ready", "CacheLimited"]
		mode:     "Foreground"
		response: "Synchronous"
	}
	CacheRead: #ExecutionProfile & {
		condition: ["Ready", "CacheLimited"]
		mode:     "Foreground"
		response: "Synchronous"
	}
	Bookkeeping: #ExecutionProfile & {
		condition: ["Ready", "Draining", "Maintenance", "Failed"]
		mode:     "Foreground"
		response: "Synchronous"
	}
	Status: #ExecutionProfile & {
		condition: ["Initializing", "Ready", "Draining", "Maintenance", "Failed"]
		mode:     "Foreground"
		response: "Synchronous"
	}
	Observation: #ExecutionProfile & {
		condition: ["Ready", "Draining", "Maintenance", "Failed"]
		mode:     "Foreground"
		response: "Synchronous"
	}
	Audit: #ExecutionProfile & {
		condition: ["Ready", "Maintenance", "Failed"]
		mode:     "Foreground"
		response: "Synchronous"
	}
	MaintenanceRequest: #ExecutionProfile & {
		condition: ["Ready", "Draining", "Maintenance", "Failed"]
		mode:     "Foreground"
		response: "Synchronous"
	}
	Reinitialize: #ExecutionProfile & {
		condition: ["Maintenance"]
		mode:     "Foreground"
		response: "Synchronous"
	}
	Stop: #ExecutionProfile & {
		condition: ["Initializing", "Ready", "Draining", "Maintenance", "Failed"]
		mode:     "Foreground"
		response: "Synchronous"
	}
	TaskControl: #ExecutionProfile & {
		condition: ["Ready", "Draining", "Maintenance", "Failed"]
		mode:     "Foreground"
		response: "Synchronous"
	}
	CleanupExecution: #ExecutionProfile & {
		condition: ["Ready"]
		mode:     "Foreground"
		response: "Synchronous"
	}
	CleanupPolicyMutation: #ExecutionProfile & {
		condition: ["Ready", "Draining", "Maintenance", "Failed"]
		mode:     "Foreground"
		response: "Synchronous"
	}
	OrchestrationWriteback: #ExecutionProfile & {
		condition: ["Ready", "CacheLimited"]
		mode: "Background"
	}
	OrchestrationCleanup: #ExecutionProfile & {
		condition: ["Ready", "CacheLimited"]
		mode: "Background"
	}
	ManagementBackgroundWork: #ExecutionProfile & {
		condition: ["Ready"]
		mode: "Background"
	}
	Recovery: #ExecutionProfile & {
		condition: ["Maintenance"]
		mode:     "Foreground"
		response: "Task"
	}
	Scrub: #ExecutionProfile & {
		condition: ["Maintenance"]
		mode:     "Foreground"
		response: "Task"
	}
})

// [OperationDefinition]
// Each operation declares only its nature. Its execution profile is derived from that nature.
#OperationDefinition: close({
	nature:    #OperationNature
	execution: #OperationProfiles[nature]
})

// [OperationCatalog]
// FilesystemRead is distinct from other POSIX filesystem operations so CacheLimited
// can admit Read requests; Distribution denies cache-miss reads per Stripe.
#OperationCatalog: close({
	FilesystemOther: #OperationDefinition & {nature: "POSIX"}
	FilesystemRead: #OperationDefinition & {nature: "CacheRead"}
	KernelBookkeeping: #OperationDefinition & {nature: "Bookkeeping"}
	Status: #OperationDefinition & {nature: "Status"}
	DetailedStatus: #OperationDefinition & {nature: "Observation"}
	Inspect: #OperationDefinition & {nature: "Audit"}
	MaintenanceRequest: #OperationDefinition & {nature: "MaintenanceRequest"}
	Reinitialize: #OperationDefinition & {nature: "Reinitialize"}
	WorkerStop: #OperationDefinition & {nature: "Stop"}
	CleanupCycleRequest: #OperationDefinition & {nature: "CleanupExecution"}
	CleanupPolicyRead: #OperationDefinition & {nature: "Observation"}
	CleanupPolicyMutation: #OperationDefinition & {nature: "CleanupPolicyMutation"}
	OrchestrationWritebackWorker: #OperationDefinition & {nature: "OrchestrationWriteback"}
	OrchestrationCleanupWorker: #OperationDefinition & {nature: "OrchestrationCleanup"}
	ManagementBackgroundWork: #OperationDefinition & {nature: "ManagementBackgroundWork"}
	Recovery: #OperationDefinition & {nature: "Recovery"}
	RecoveryStatus: #OperationDefinition & {nature: "Observation"}
	RecoveryCancel: #OperationDefinition & {nature: "TaskControl"}
	Scrub: #OperationDefinition & {nature: "Scrub"}
	ScrubStatus: #OperationDefinition & {nature: "Observation"}
	ScrubCancel: #OperationDefinition & {nature: "TaskControl"}
})
operationCatalog: #OperationCatalog

// [Errno]
#Errno: "EBUSY" | "EIO"

// [AdmissionMatrix]
// The Phase × nature matrix is generated from the canonical execution conditions.
#AdmissionMatrix: close({[#LifecyclePhase]: close({[#OperationNature]: bool})})
#LifecyclePhases: ["Initializing", "Ready", "CacheLimited", "Draining", "Maintenance", "Failed"]
lifecyclePhases:   #LifecyclePhases
operationProfiles: #OperationProfiles
admissionMatrix: #AdmissionMatrix & {
	for phase in lifecyclePhases {
		"\(phase)": {
			for operation, profile in operationProfiles {
				"\(operation)": list.Contains(profile.condition, phase)
			}
		}
	}
}

// [AdmissionRule]
// A concrete admission assertion is checked against the generated matrix by spec/test.sh.
#AdmissionRule: close({
	phase:     #LifecyclePhase
	operation: #OperationNature
	accepted:  bool
	errno?:    #Errno

	if accepted {errno?: _|_}
	if !accepted && phase == "Failed" && (operation == "POSIX" || operation == "CacheRead" || operation == "CleanupExecution") {errno: "EIO"}
	if !accepted && !(phase == "Failed" && (operation == "POSIX" || operation == "CacheRead" || operation == "CleanupExecution")) {errno: "EBUSY"}
})

// [MapIntegrityCounter]
#MapIntegrityCounter: close({
	mapKind:          "Orchestration.HeaderMap" | "Orchestration.ObjectMap" | "Orchestration.DirectoryChildrenMap" | "Orchestration.StripeCacheMap" | "Orchestration.DeletionQueueMap" | "Orchestration.ProtectedObjectsMap" | "Distribution.ObjectMap" | "Distribution.StripeMap" | "Distribution.StripeChunksMap" | "Distribution.VersionChunksMap" | "Distribution.VersionMissingMap" | "Distribution.OrphanMap" | "Orchestration.CleanupCandidateQueue"
	entryKey:         string & !=""
	lastResult:       "Normal" | "Anomaly"
	anomalyCount:     int & >=0
	failureThreshold: int & >0
	if lastResult == "Normal" {anomalyCount: 0}
	if lastResult == "Anomaly" {anomalyCount: >0}
})

// [LifecycleDriveFailure]
#LifecycleDriveFailure: close({
	availableDriveCount: int & >=0
	failed:              availableDriveCount == 0
})

// [MapIntegrityFailure]
#MapIntegrityFailure: close({
	counter: #MapIntegrityCounter
	failed:  counter.anomalyCount >= counter.failureThreshold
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
	{from: "Ready", to: "CacheLimited", trigger: "CacheSafetyLimitReached"} |
	{from: "CacheLimited", to: "Ready", trigger: "CacheLimitsRecovered"} |
	{from: "CacheLimited", to: "Draining", trigger: "ExclusiveRequested"} |
	{from: "CacheLimited", to: "Draining", trigger: "MaintenanceRequested"} |
	{from: "CacheLimited", to: "Failed", trigger: "NoAvailableDrive"} |
	{from: "CacheLimited", to: "Failed", trigger: "MapIntegrityThresholdExceeded"} |
	{from: "CacheLimited", to: "Failed", trigger: "FatalError"} |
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
// Maintenance has no ordinary active operations or Background unit; a Maintenance-only
// Foreground Task is represented by the existing runningExclusive slot.
#LifecycleSnapshotIntegrity: {
	phase: #LifecyclePhase
	activeOperations: [...(string & !="")]
	exclusiveQueue: [...{
		id:   string & !=""
		kind: "Maintenance" | "Stop"
	}]
	runningExclusive?: {
		id:   string & !=""
		kind: "Maintenance" | "Stop"
	}
	stopRequested:         bool
	backgroundUnit:        string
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

transitions: #TransitionSet & [
	{from: "Initializing", to: "Ready", trigger: "InitializationCompleted"},
	{from: "Initializing", to: "Failed", trigger: "InitializationFailedSystemFailure"},
	{from: "Initializing", to: "Maintenance", trigger: "InitializationFailedRecoverable"},
	{from: "Initializing", to: "Maintenance", trigger: "StopAtInitializationBoundary"},
	{from: "Ready", to: "CacheLimited", trigger: "CacheSafetyLimitReached"},
	{from: "CacheLimited", to: "Ready", trigger: "CacheLimitsRecovered"},
	{from: "CacheLimited", to: "Draining", trigger: "ExclusiveRequested"},
	{from: "CacheLimited", to: "Draining", trigger: "MaintenanceRequested"},
	{from: "CacheLimited", to: "Failed", trigger: "NoAvailableDrive"},
	{from: "CacheLimited", to: "Failed", trigger: "MapIntegrityThresholdExceeded"},
	{from: "CacheLimited", to: "Failed", trigger: "FatalError"},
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
// Operation scopes:
// POSIX: ordinary FUSE filesystem operations, including Flush; Foreground / Synchronous.
// Bookkeeping: Release / Releasedir / Forget / Interrupt; Foreground / Synchronous after initialization.
// Status: lifecycle-only status query; Foreground / Synchronous in every phase.
// Observation: low-cost metrics, list, and cleanup-progress queries; Foreground / Synchronous after initialization.
// Audit: potentially expensive read-only inspection/scan; Foreground / Synchronous.
// MaintenanceRequest: explicit request for the common Draining -> Maintenance path; it does not
// implicitly wrap a Recovery / Scrub operation. A request may join Draining or be idempotent in Maintenance.
// Reinitialize: Maintenance -> Initializing only; Ready follows only on successful initialization.
// Stop: request Worker shutdown at a safe boundary; Foreground / Synchronous in every phase.
// During Initializing, only Status and Stop are admitted; the FUSE mount is deferred until Ready.
// CacheLimited admits ordinary POSIX operations with the same lifecycle execution profile as Ready.
// Cache growth is independently denied at cache mutation boundaries, including new entries and
// increased retained payload; Read / Write cache misses are rejected before Distribution I/O.
// Existing cache entries, metadata operations, writes that do not grow cache, Writeback, and Cleanup remain available.
// TaskControl: cancel a foreground Task at a safe boundary; task progress queries are Observation.
// CleanupExecution: synchronous Foreground request to Cleanup; it does not select Background candidates,
// bypass Object lock ownership, or become a Management Task.
// CleanupPolicyMutation: update permission flags only; it does not invoke Cleanup. Policy reads are Observation.
// OrchestrationWriteback / OrchestrationCleanup: Background mode in Ready and CacheLimited.
// ManagementBackgroundWork remains Ready-only because its work is not universally cache-neutral.
// Writeback and Cleanup have independent queues and worker state. Management owns the shared
// Background dispatcher and selects one worker for each safe unit; the initial priority is
// Writeback before Cleanup. Metric-driven arbitration criteria are not specified here.
// Orchestration owns Writeback / Cleanup queues and candidate state, not the execution loop.
// Recovery: explicit full workflow, not on-demand Stripe reconstruction / same-Version repair in Read.
// Recovery is Foreground / Task and Maintenance-only.
// Scrub is currently Foreground / Task and conservatively Maintenance-only until its scan / repair
// and normal-I/O coexistence contract is defined.
// The caller must explicitly request Maintenance first; no automatic transition is implied.
// Foreground / Synchronous covers one-shot requests and controls. Foreground / Task is the same
// execution mode with separately managed progress/completion/cancellation; it is not a third mode.
// Each catalog entry declares only its nature. Execution condition and mode are derived from its profile.
// AdmissionMatrix is the Phase × nature projection of those same conditions, not a second policy.
// CacheLimited is entered when either the FlexRAID cache cap is reached or available host RAM
// reaches its configured minimum; Ready resumes only after both conditions clear.
// Controller-only commands (frcon serve/system start/system stop/config show/validate/reload)
// do not target a Worker Lifecycle and are outside this matrix. Worker process start is likewise
// outside the matrix; it creates a Worker whose first phase is Initializing.
// CLI names and RPC method names for MaintenanceRequest, Reinitialize, Recovery, and Scrub are
// not yet assigned; their operation contracts are defined here independently of the CLI namespace.

#LifecycleFixture: {
	snapshot:   #LifecycleSnapshot
	transition: #Transition
}
