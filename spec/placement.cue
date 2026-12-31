package spec

import "list"

// [DrivePlacementCapacity]
#DrivePlacementCapacity: close({
	control:       #DrivePlacementProjection
	reservedBytes: int & >=0

	// Use the projection from DriveControlState as the sole availability source.
	allocatableBytes: int & >=0
	if control.placementAvailableBytes >= reservedBytes {
		allocatableBytes: control.placementAvailableBytes - reservedBytes
	}
	if control.placementAvailableBytes < reservedBytes {
		allocatableBytes: 0
	}
})

// [StripePlacementCapacity]
#StripePlacementCapacity: {
	drives: [string]:               #DrivePlacementCapacity
	requiredBytesByDrive: [string]: int & >0

	// Every Drive used by this placement must be Available and have enough
	// unreserved capacity for the required physical allocation.
	for wwn, required in requiredBytesByDrive {
		drives: "\(wwn)": {
			control: {
				operationalState:        "Available"
				placementAvailableBytes: int & >=required
			}
			allocatableBytes: int & >=required
		}
	}
}

// [ObjectPlacementPolicy]
#ObjectPlacementPolicy: close({
	constants:                #LayoutConstants
	layout:                   #HeaderLayout
	minMirrorCopies:          int & >=2
	maxChunkSize:             constants.maxChunkSize
	_firstChunkAligned:       mod(layout.chunkSize, constants.blockSize) == 0
	_firstChunkWithinMaximum: layout.chunkSize <= maxChunkSize

	if layout.mode == "Mirror" {
		layout: {dataChunks: int & >=minMirrorCopies}
	}
})

// [ObjectPlacementPlan]
#ObjectPlacementPlan: {
	policy: #ObjectPlacementPolicy
	// Stripe assignments may use different Drive sets. StripeID 1 uses the
	// variable first-data-Stripe size; StripeID 2 onward use maxChunkSize.
	stripes: [string]: {
		stripeID:    int & >=0
		layout:      #PhysicalLayout
		chunkSize:   int & >0
		dataStart?:  int & >=0
		dataLength?: int & >0

		if policy.layout.mode == "Mirror" {
			layout: {
				type:       "M"
				driveCount: policy.layout.dataChunks
			}
		}
		if policy.layout.mode == "Stripe" {
			layout: {
				type:       "P"
				driveCount: policy.layout.dataChunks + policy.layout.parityChunks
			}
		}
		if stripeID == 0 {
			chunkSize: policy.constants.stripe0ChunkSize
		}
		if stripeID == 1 {
			chunkSize: policy.layout.chunkSize
		}
		if stripeID >= 2 {
			chunkSize: policy.maxChunkSize
		}
	}
	stripes: "0": {stripeID: 0}
	if len(stripes) >= 3 {
		policy: {layout: {chunkSize: policy.maxChunkSize}}
	}
	let expectedStripeIDs = {for i in list.Range(0, len(stripes), 1) {"\(i)": true}}
	let actualStripeIDs = {for id, _ in stripes {"\(id)": true}}
	_stripeIDsContiguous: true & (len(expectedStripeIDs & actualStripeIDs) == len(stripes))
}

// [VersionPlacementPlan]
// Reservations are per physical file in the owning I/O ledger. A physical
// Write consumes its own token after refreshing actual capacity; unattempted
// tokens are released individually when the placement operation exits.
#VersionPlacementPlan: {
	version:    int & >=0
	objectPlan: #ObjectPlacementPlan
	stripePlacements: [string]: #StripePlacementCapacity
	aggregateCapacity:        #StripePlacementCapacity
	phase:                    "Planned" | "Reserved" | "Writing" | "Committed" | "Aborted"
	reservationsHeld:         bool
	previousVersionExists:   bool
	previousVersionRetained: bool
	previousVersionReleased: bool
	partialWritesRemain:     bool

	// Every logical Stripe in the Object plan has exactly one physical
	// placement in this Version plan.
	_sameStripeCount: true & (len(stripePlacements) == len(objectPlan.stripes))
	for stripeID, _ in objectPlan.stripes {
		stripePlacements: "\(stripeID)": #StripePlacementCapacity
	}
	for stripeID, placement in stripePlacements {
		_driveCount: true & (len(placement.requiredBytesByDrive) == objectPlan.stripes[stripeID].layout.driveCount)
	}

	// The aggregate placement requirement must equal the sum of each Stripe
	// raw payload allocation in this Version, per Drive. Physical Chunk files
	// store raw bytes without a per-file header; reservations use the complete
	// physical Chunk allocation unit even for a short mirror payload.
	for _, stripe in stripePlacements {
		for wwn, _ in stripe.requiredBytesByDrive {
			aggregateCapacity: {requiredBytesByDrive: "\(wwn)": int & >0}
		}
	}
	for wwn, _ in aggregateCapacity.requiredBytesByDrive {
		let stripeRequirements = [
			for _, stripe in stripePlacements
			if stripe.requiredBytesByDrive[wwn] != _|_ {
				stripe.requiredBytesByDrive[wwn]
			},
		]
		aggregateCapacity: {requiredBytesByDrive: "\(wwn)": list.Sum(stripeRequirements)}
	}

	if phase == "Planned" {
		reservationsHeld: false
	}
	if phase == "Reserved" || phase == "Writing" {
		reservationsHeld: true
	}
	// Each attempted physical Write refreshes actual capacity and consumes
	// its own reservation. Unattempted files are released when the plan exits.
	if phase == "Committed" || phase == "Aborted" {
		reservationsHeld: false
	}
	if previousVersionExists && (phase == "Planned" || phase == "Reserved" || phase == "Writing" || phase == "Aborted") {
		previousVersionRetained: true
		previousVersionReleased: false
	}
	if previousVersionExists && phase == "Committed" && previousVersionReleased {
		previousVersionRetained: false
	}
	if previousVersionExists && phase == "Committed" && !previousVersionReleased {
		previousVersionRetained: true
	}
	if !previousVersionExists {
		previousVersionRetained: false
		previousVersionReleased: false
	}
	if previousVersionReleased {
		phase:                   "Committed"
		previousVersionExists:   true
		previousVersionRetained: false
	}
}

// [PlacementWriteOutcome]
#PlacementWriteOutcome: {
	planPhase:                 "Planned" | "Reserved" | "Writing" | "Committed" | "Aborted"
	writeResult:               "NotStarted" | "Succeeded" | "Failed"
	capacityPlanningSatisfied: bool

	if !capacityPlanningSatisfied {
		planPhase:   "Planned"
		writeResult: "NotStarted"
	}
	if writeResult == "Failed" {
		planPhase:                 "Aborted"
		capacityPlanningSatisfied: true
	}
	if writeResult == "Succeeded" {
		planPhase:                 "Committed"
		capacityPlanningSatisfied: true
	}
}

// [CommittedVersionPlacementImmutable]
#CommittedVersionPlacementImmutable: {
	committed: #VersionPlacementPlan & {phase: "Committed"}
	candidate: #VersionPlacementPlan

	// A new Version may choose different Drives, but an existing Version's
	// Object layout and physical Stripe assignments are immutable.
	if candidate.version == committed.version {
		candidate: {objectPlan: committed.objectPlan}
		for stripeID, stripe in committed.stripePlacements {
			candidate: {
				stripePlacements: "\(stripeID)": {
					requiredBytesByDrive: stripe.requiredBytesByDrive
				}
			}
		}
	}
}

// [IOPhysicalFileReservationLedger]
// Each I/O instance owns one ledger keyed by individual physical file reservation IDs.
#IOPhysicalFileReservationLedger: close({
	capacityAvailable:      bool
	physicalAvailableBytes: int & >=0
	reservations:           [string]: int & >0
	reservedBytes:          int & >=0
	allocatableBytes:       int & >=0

	let reservationValues = [for _, bytes in reservations {bytes}]
	reservedBytes: list.Sum(reservationValues)
	if !capacityAvailable {
		allocatableBytes: 0
	}
	if capacityAvailable && physicalAvailableBytes >= reservedBytes {
		allocatableBytes: physicalAvailableBytes - reservedBytes
	}
	if capacityAvailable && physicalAvailableBytes < reservedBytes {
		allocatableBytes: 0
	}
})

// [PlacementReservationAdmission]
// A batch of physical files is admitted atomically by one owning I/O ledger.
// Rejection leaves the complete ledger unchanged; accepted reservations can
// subsequently be released one physical file at a time.
#PlacementReservationAdmission: {
	before: #IOPhysicalFileReservationLedger
	after:  #IOPhysicalFileReservationLedger
	physicalFiles: [string]: int & >0
	result: "Reserved" | "Rejected"

	let requestedValues = [for _, bytes in physicalFiles {bytes}]
	let requestedBytes = list.Sum(requestedValues)
	let duplicateIDs = [
		for id, _ in physicalFiles
		if before.reservations[id] != _|_ {id},
	]

	if result == "Reserved" {
		_eligible: true & (before.capacityAvailable && requestedBytes <= before.allocatableBytes && len(duplicateIDs) == 0)
		after: {
			capacityAvailable:      before.capacityAvailable
			physicalAvailableBytes: before.physicalAvailableBytes
			reservations: {
				for id, bytes in before.reservations {"\(id)": bytes}
				for id, bytes in physicalFiles {"\(id)": bytes}
			}
		}
	}
	if result == "Rejected" {
		after: before
	}
}

// [PhysicalChunkReservationSize]
// Reserve at least one complete physical Chunk allocation unit. The raw file
// contains only payload bytes; there is no per-file length prefix.
#PhysicalChunkReservationSize: {
	chunkSize:       int & >=4096
	payloadBytes:    int & >=0
	reservationBytes: int & >0

	if payloadBytes <= chunkSize {
		reservationBytes: chunkSize
	}
	if payloadBytes > chunkSize {
		reservationBytes: payloadBytes
	}
}

// [PhysicalFileReservationRelease]
// Releasing one physical file removes only that ID and leaves every other
// reservation untouched. An unknown ID is an idempotent no-op.
#PhysicalFileReservationRelease: {
	before: #IOPhysicalFileReservationLedger
	after:  #IOPhysicalFileReservationLedger
	fileID: string & !=""
	result: "Released" | "NotFound"

	if result == "Released" {
		_exists: true & (before.reservations[fileID] != _|_)
		after: {
			capacityAvailable:      before.capacityAvailable
			physicalAvailableBytes: before.physicalAvailableBytes
			reservations: {
				for id, bytes in before.reservations if id != fileID {"\(id)": bytes}
			}
		}
	}
	if result == "NotFound" {
		_notFound: true & (before.reservations[fileID] == _|_)
		after: before
	}
}

// [GeometryBackedObjectPlacementPlan]
// Binds calculated geometry to the existing logical Object plan. The latter
// defines contiguous Stripe IDs and their physical Layout / ChunkSize.
#GeometryBackedObjectPlacementPlan: {
	geometry: #PlacementGeometrySelection
	plan:     #ObjectPlacementPlan

	plan: {
		policy: {
			layout: {
				dataChunks: geometry.selectedN
				if geometry.selectedN == 2 {
					mode:         "Mirror"
					parityChunks: 0
				}
				if geometry.selectedN >= 3 {
					mode:         "Stripe"
					parityChunks: 1
				}
				chunkSize: geometry.stripe1ChunkSize
			}
		}
		stripes: "0": {
			chunkSize: geometry.constants.stripe0ChunkSize
			dataStart: 0
			if geometry.stripeCount == 1 {
				dataLength: geometry.dataSize
			}
			if geometry.stripeCount > 1 {
				dataLength: geometry.stripe0DataCapacity
			}
		}
		if geometry.stripeCount > 1 {
			stripes: "1": {
				chunkSize: geometry.stripe1ChunkSize
				dataStart: geometry.stripe0DataCapacity
				if geometry.stripeCount == 2 {
					dataLength: geometry.dataSize - geometry.stripe0DataCapacity
				}
				if geometry.stripeCount >= 3 {
					dataLength: geometry.stripe1ChunkSize * geometry.selectedN
				}
			}
		}
		if geometry.stripeCount >= 3 {
			policy: {layout: {chunkSize: geometry.constants.maxChunkSize}}
		}
		for id, stripe in plan.stripes {
			if stripe.stripeID >= 2 {
				stripes: "\(id)": {
					dataStart: geometry.stripe0DataCapacity + geometry.constants.maxChunkSize*geometry.selectedN*(stripe.stripeID-1)
					if geometry.dataSize-dataStart >= geometry.constants.maxChunkSize*geometry.selectedN {
						dataLength: geometry.constants.maxChunkSize * geometry.selectedN
					}
					if geometry.dataSize-dataStart < geometry.constants.maxChunkSize*geometry.selectedN {
						dataLength: geometry.dataSize - dataStart
					}
				}
			}
		}
	}
	_stripeCountMatches: len(plan.stripes) == geometry.stripeCount
}

// [GeometryBackedVersionPlacementPlan]
// Version-specific physical Drive assignments and payload-capacity requirements must
// cover exactly the logical Stripe set derived by GeometryBackedObjectPlacementPlan.
#GeometryBackedVersionPlacementPlan: {
	geometryPlan: #GeometryBackedObjectPlacementPlan
	versionPlan:  #VersionPlacementPlan
	versionPlan: {objectPlan: geometryPlan.plan}
	_stripeCountMatches: len(versionPlan.stripePlacements) == geometryPlan.geometry.stripeCount
	for stripeID, stripe in geometryPlan.plan.stripes {
		for _, required in versionPlan.stripePlacements[stripeID].requiredBytesByDrive {
			_physicalChunkSizeMatches: required == stripe.chunkSize
		}
	}
}

// [PlacementResizeStripeChange]
#PlacementResizeStripeChange: {
	oldExists: bool
	newExists: bool
	old: {
		dataStart:  int & >=0
		dataLength: int & >0
		chunkSize:  int & >0
		layout:     #PhysicalLayout
	}
	new: {
		dataStart:  int & >=0
		dataLength: int & >0
		chunkSize:  int & >0
		layout:     #PhysicalLayout
	}
	action: "Retain" | "Rewrite" | "Create" | "Remove"
	if !oldExists && newExists {
		action: "Create"
	}
	if oldExists && !newExists {
		action: "Remove"
	}
	if oldExists && newExists &&
		old.dataStart == new.dataStart && old.dataLength == new.dataLength &&
		old.chunkSize == new.chunkSize && old.layout.type == new.layout.type &&
		old.layout.driveCount == new.layout.driveCount {
		action: "Retain"
	}
	if oldExists && newExists &&
		(old.dataStart != new.dataStart || old.dataLength != new.dataLength ||
		old.chunkSize != new.chunkSize || old.layout.type != new.layout.type ||
		old.layout.driveCount != new.layout.driveCount) {
		action: "Rewrite"
	}
}

// [PlacementResizeTransition]
// Every size change is evaluated against old and newly derived geometry. The
// per-Stripe action map accounts for the union of old and new logical Stripe IDs.
#PlacementResizeTransition: {
	oldPlan: #GeometryBackedObjectPlacementPlan
	newPlan: #GeometryBackedObjectPlacementPlan
	changes: [string]: #PlacementResizeStripeChange
	replacementCommitted:         bool
	obsoletePhysicalDataReleased: bool
	if obsoletePhysicalDataReleased {
		replacementCommitted: true
	}
	unionStripeCount: int & >=oldPlan.geometry.stripeCount & >=newPlan.geometry.stripeCount
	if oldPlan.geometry.stripeCount >= newPlan.geometry.stripeCount {
		unionStripeCount: oldPlan.geometry.stripeCount
	}
	if newPlan.geometry.stripeCount > oldPlan.geometry.stripeCount {
		unionStripeCount: newPlan.geometry.stripeCount
	}
	_unionStripeChangesComplete: len(changes) == unionStripeCount
	for i in list.Range(0, unionStripeCount, 1) {
		changes: "\(i)": {
			oldExists: i < oldPlan.geometry.stripeCount
			newExists: i < newPlan.geometry.stripeCount
		}
		if i < oldPlan.geometry.stripeCount {
			oldPlan: {plan: {stripes: "\(i)": {
				dataStart:  changes["\(i)"].old.dataStart
				dataLength: changes["\(i)"].old.dataLength
				chunkSize:  changes["\(i)"].old.chunkSize
				layout:     changes["\(i)"].old.layout
			}}}
		}
		if i < newPlan.geometry.stripeCount {
			newPlan: {plan: {stripes: "\(i)": {
				dataStart:  changes["\(i)"].new.dataStart
				dataLength: changes["\(i)"].new.dataLength
				chunkSize:  changes["\(i)"].new.chunkSize
				layout:     changes["\(i)"].new.layout
			}}}
		}
	}
}
