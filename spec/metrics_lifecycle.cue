package spec

// Control captures the immutable diagnostic payload at its state transition,
// releases its authoritative-state lock, then publishes to the independent queue.
// Aggregation is never part of the Control critical section.
// [MetricsControlBoundary]
#MetricsControlBoundary: close({
	controlOwnsAuthoritativeState:              bool & true
	metricsOwnsEventsAndDiagnosticState:        bool & true
	eventPayloadCapturedBeforeControlUnlock:    bool & true
	eventPublicationOccursAfterControlUnlock:   bool & true
	controlWaitsForAggregation:                 bool & false
	controlWaitsForMetricsAggregationLock:      bool & false
	eventPublicationIsNonBlocking:              bool & true
	eventLossIsSilent:                          bool & false
	eventHasStableIdentityAndRevision:          bool & true
	controlReadsMetricsForCorrectnessDecisions: bool & false
})

// Metrics owns an independent event queue and eagerly maintained aggregate.
// The reducer must never acquire Control locks.
// [MetricsIndependentProcessing]
#MetricsIndependentProcessing: close({
	queueOwner:                          "Metrics"
	aggregationOwner:                    "Metrics"
	queueImplementation:                 "UnboundedFIFO"
	queueConsumerCount:                  1
	publishCompletion:                   "AcceptedIntoQueue"
	eventRevisionAssignedBy:             "Reducer"
	acceptedEventsDrainedOnClose:        bool & true
	reducerErrorsAreReported:            bool & true
	queueSynchronizationDomain:          "MetricsEventQueue"
	aggregationSynchronizationDomain:    "MetricsAggregation"
	queueAndAggregationLocksIndependent: bool & true
	sourceStateLockHeldDuringPublish:    bool & false
	eventPayloadCapturedBeforeUnlock:    bool & true
	publisherCriticalSection:            "QueueAppendOnly"
	sourceMutationOrderPreserved:        bool & true
	aggregatorAcquiresControlLocks:      bool & false
	aggregationMode:                     "Asynchronous"
	eventIdentityIsIdempotent:           bool & true
	globalRevisionIsMonotonic:           bool & true
	aggregateUpdateMode:                 "EagerDelta"
	readMode:                            "LockedAggregateRead"
	getMetricsComplexity:                "O(1)"
	getMetricsTriggersAggregation:       bool & false
	lazyEvaluationAllowed:               bool & false
	getMetricsReadLock:                  "RLock"
	reducerWriteLock:                    "Lock"
	lockHoldWork:                        "BoundedDeltaOnly"
	initializationMayTraverse:           bool & true
	readersObservePartialAggregation:    bool & false
})

// Management consumes only the terminal health view, never Metrics internals.
// A stale or unavailable view is Unknown rather than implicitly Healthy.
// [MetricsManagementReadBoundary]
#MetricsManagementReadBoundary: close({
	consumer:                    "Management"
	provider:                    "Metrics.GetMetrics"
	access:                      "ReadOnly"
	readsIntermediateAggregates: bool & false
	readsEventQueue:             bool & false
	waitsForMetricsLock:         bool & true
	waitsForAggregation:         bool & false
	staleOrUnavailableAs:        "Unknown"
	healthStates: ["Healthy", "Degraded", "Critical", "Unknown"]
})

// Normal operation uses asynchronous observations. Maintenance may request a
// synchronous diagnosis after ordinary work has drained. Diagnosis completion
// and permission to resume normal operation are deliberately separate contracts.
// [MetricsMaintenanceDiagnosis]
#MetricsMaintenanceDiagnosis: close({
	allowedLifecyclePhase:               #LifecyclePhase & "Maintenance"
	requiresOrdinaryWorkDrained:         bool & true
	mode:                                "Synchronous"
	mayInspectAuthoritativeControlState: bool & true
	mayChangeControlState:               bool & false
	completionDeterminesRecoveryPolicy:  bool & false
	recoveryApproval:                    "DefinedBySeparateContract"
})

// Lifecycle remains Management-owned. Metrics health is an input observation,
// not an owner of Lifecycle and not an implicit transition command.
// [ManagementHealthDrivenLifecycle]
#ManagementHealthDrivenLifecycle: close({
	lifecycleOwner: "Management"
	maintenanceEntryTransition: #Transition & {from: "Draining", to: "Maintenance", trigger: "ActiveWorkDrained"}
	healthStateIsLifecyclePhase:      bool & false
	healthObservation:                #MetricsManagementReadBoundary
	healthCanMutateLifecycleDirectly: bool & false
	managementAppliesLifecyclePolicy: bool & true
	maintenanceDiagnosis:             #MetricsMaintenanceDiagnosis
	recoveryConditions:               "DefinedSeparately"
})

#MetricsLifecycleArchitecture: close({
	controlToMetrics: #MetricsControlBoundary
	metrics:          #MetricsIndependentProcessing
	managementRead:   #MetricsManagementReadBoundary
	maintenance:      #MetricsMaintenanceDiagnosis
	lifecycle:        #ManagementHealthDrivenLifecycle
})
