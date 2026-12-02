package spec

snapshot: #LifecycleSnapshot & {
	phase: "Ready"
	activeOperations: ["read-1", "write-2"]
	exclusiveQueue: [{id: "maintenance-1", kind: "Maintenance"}]
	stopRequested: false
	backgroundUnit: ""
	initializationStarted: false
}

transition: #Transition & {
	from: "Ready"
	to: "Draining"
	trigger: "ExclusiveRequested"
}
