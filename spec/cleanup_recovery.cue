package spec

// [CleanupMethod]
#CleanupMethod: "DeleteOldVersion" | "PreserveAbnormal"

// [CleanupCandidateIdentity]
#CleanupCandidateIdentity: close({
	ioIndex:  int & >=0
	objectID: #ObjectID
	stripeID: int & >=0
	version:  int & >=0 & <=18446744073709551615
	method:   #CleanupMethod
})

// [StripeCleanupClassification]
// Orchestration classifies physical Versions while holding the Object lock.
// The cached Stripe 0 watermark and latest Header therefore remain stable
// through the delegated Distribution operation.
#StripeCleanupClassification: {
	objectLockAcquired: bool
	watermarkStable:    bool
	watermark:          int & >=0 & <=18446744073709551615
	_objectLockHeld:    objectLockAcquired == true
	_watermarkStable:   watermarkStable == true
	distribution:       #DistributionObjectIntegrity
	stripeID:           int & >=0
	// Stripe count recovered from the latest Header selected by Stripe 0's watermark.
	logicalStripeCount: int & >=1
	selectedVersion?:   int & >=0 & <=18446744073709551615
	versionNumbers: [int, ...int & >=0 & <=18446744073709551615]

	let stripe = distribution.stripes["\(stripeID)"]
	_watermarkMatchesDistributionSelection: distribution.selection.watermark == watermark
	let versionNumberSet = {for _, version in versionNumbers {"\(version)": true}}
	_versionNumbersUnique:   len(versionNumberSet) == len(versionNumbers)
	_versionNumbersCoverMap: len(versionNumberSet) == len(stripe.versions)
	_versionRecords: {for _, version in versionNumbers {"\(version)": stripe.versions["\(version)"]}}
	if stripeID < logicalStripeCount {
		if stripeID == 0 {
			selectedVersion: watermark
		}
		if stripeID > 0 {
			selectedVersion: int & >=0 & <=watermark
			let selectedItems = [for _, item in distribution.selection.selection.stripes if item.stripeID == stripeID {item}]
			_selectedVersionMatchesPhysicalSelection: selectedItems[0].selected == selectedVersion
		}
		_selectedVersionExists: stripe.versions["\(selectedVersion)"]
	}

	// Logical Stripes use the selected Version as their ActiveVersion. A
	// physical Stripe beyond the latest Header's Stripe count is classified as follows:
	// Versions below the Object watermark are OldVersion, not read candidates.
	// Versions at or above the watermark remain AbnormalVersion.
	classification: {
		for _, version in versionNumbers {
			if stripeID < logicalStripeCount {
				if version == selectedVersion {
					"\(version)": "ActiveVersion"
				}
				if version < selectedVersion {
					"\(version)": "OldVersion"
				}
				if version > selectedVersion {
					"\(version)": "AbnormalVersion"
				}
			}
			if stripeID >= logicalStripeCount {
				if version < watermark {
					"\(version)": "OldVersion"
				}
				if version >= watermark {
					"\(version)": "AbnormalVersion"
				}
			}
		}
	}
}

// [VersionCleanupEligibility]
// Logical eligibility is decided by Orchestration under the Object lock;
// Distribution's Version lock only serializes the physical operation.
#VersionCleanupEligibility: {
	objectLockAcquired: bool
	watermarkStable:    bool
	_objectLockHeld:    objectLockAcquired == true
	_watermarkStable:   watermarkStable == true
	classification:     "OldVersion" | "AbnormalVersion"
	stripeID:           int & >=0
	// Stripe count recovered from the latest Header selected by Stripe 0's watermark.
	logicalStripeCount:            int & >=1
	versionLockAcquired:           bool
	targetVersionRecoverable:      bool
	newerRecoverableVersionExists: bool
	permission:                    #DriveCleanupPermission

	let outsideLogicalRange = stripeID >= logicalStripeCount
	if classification == "OldVersion" && !outsideLogicalRange {
		newerRecoverableVersionExists: true
	}
	if classification == "OldVersion" {
		method: "DeleteOldVersion"
	}
	if classification == "AbnormalVersion" {
		method: "PreserveAbnormal"
	}
	stripeInvalid: !targetVersionRecoverable || newerRecoverableVersionExists || (classification == "OldVersion" && outsideLogicalRange)
	eligible:      objectLockAcquired && watermarkStable && stripeInvalid && ((classification == "OldVersion" && permission.deleteAllowed) || (classification == "AbnormalVersion" && permission.preserveAllowed))
	executable:    eligible && versionLockAcquired
}

// [DeletedObjectCleanupEligibility]
#DeletedObjectCleanupEligibility: {
	objectLockAcquired: bool
	_objectLockHeld:    objectLockAcquired == true
	headerReadable:     bool
	headerDeleted:      bool
	namespaceProtected: bool
	openHandleCount:    int & >=0
	requiredDrives: [int & >=0, ...int & >=0]
	drivePermissions: [#DriveCleanupPermission, ...#DriveCleanupPermission]

	let requiredDriveSet = {for _, drive in requiredDrives {"\(drive)": true}}
	let requiredDrivePermissionRecords = [for _, drive in requiredDrives {drivePermissions[drive]}]
	let deniedDrives = [for _, drive in requiredDrives if !drivePermissions[drive].deleteLogicalObjectsAllowed {drive}]
	_requiredDrivesUnique:          len(requiredDriveSet) == len(requiredDrives)
	_requiredDrivesNonEmpty:        len(requiredDrives) > 0
	_requiredDrivePermissionsExist: requiredDrivePermissionRecords
	// A Deleted Header takes precedence over Namespace validation. For an
	// undeleted Object, a Namespace-protected state must never be reclaimed.
	namespaceProtectionApplies:   !headerDeleted
	effectiveNamespaceProtection: namespaceProtected && !headerDeleted
	eligible:                     objectLockAcquired && headerReadable && headerDeleted && openHandleCount == 0 && len(deniedDrives) == 0 && !effectiveNamespaceProtection
}

// [StripeRecoveryState]
#StripeRecoveryState: {
	version:                  #VersionData
	repairPlacementAvailable: bool
	let v = version
	let dataCount = len([for _, chunk in v.chunks if chunk.role == "data" {chunk}])
	let parityCount = len([for _, chunk in v.chunks if chunk.role == "parity" {chunk}])
	let dataSlots = v.layout.driveCount - 1

	_versionValidity: #VersionValidity & {version: v}

	if v.layout.type == "M" && dataCount == v.layout.driveCount {
		status:       "Healthy"
		repairStatus: "NotRequired"
	}
	if v.layout.type == "M" && dataCount < v.layout.driveCount {
		status: "Degraded"
		if repairPlacementAvailable {repairStatus: "Available"}
		if !repairPlacementAvailable {repairStatus: "Deferred"}
	}
	if v.layout.type == "P" && dataCount == dataSlots && parityCount == 1 {
		status:       "Healthy"
		repairStatus: "NotRequired"
	}
	if v.layout.type == "P" && dataCount == dataSlots && parityCount == 0 {
		status: "Degraded"
		if repairPlacementAvailable {repairStatus: "Available"}
		if !repairPlacementAvailable {repairStatus: "Deferred"}
	}
	if v.layout.type == "P" && dataCount == dataSlots-1 && parityCount == 1 {
		status: "ReconstructionRequired"
		if repairPlacementAvailable {repairStatus: "Available"}
		if !repairPlacementAvailable {repairStatus: "Deferred"}
	}
	if v.layout.type == "P" && (dataCount < dataSlots-1 || (dataCount == dataSlots-1 && parityCount == 0)) {
		status:       "Unrecoverable"
		repairStatus: "Impossible"
	}
}
