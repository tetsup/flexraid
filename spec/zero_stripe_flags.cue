package spec

import "math"

// [ZeroStripeFlagLayout]
// A 512-byte bitmap at the end of the reserved Header area describes Stripe
// IDs 1..4096. Extended bits describe Stripe IDs 4097 and above. The extended
// file is omitted when every extended bit is zero; its absence means that all
// extended bits are zero, not that an older file Version may be selected.
#ZeroStripeFlagLayout: close({
	maxStripeID:          int & >=0
	flagStripeID:         9223372036854775807 & >maxStripeID
	extendedBitCount:     int & >=0
	extendedByteLength:   int & >=0
	extendedFlagsAllZero: bool
	flagFilePresent:      bool

	if maxStripeID > 4096 {
		extendedBitCount: maxStripeID - 4096
	}
	if maxStripeID <= 4096 {
		extendedBitCount: 0
	}
	if extendedBitCount == 0 {
		extendedFlagsAllZero: true
	}
	let requiredBytes = math.Floor((extendedBitCount + 7) / 8)
	if extendedFlagsAllZero {
		flagFilePresent:    false
		extendedByteLength: 0
	}
	if !extendedFlagsAllZero {
		flagFilePresent:    true
		extendedByteLength: requiredBytes
	}
})

// [ZeroStripeFlagVersion]
// A present extended flag file is part of the same committed Object Version
// as its Header. Absence at the Header's Version means all extended flags are
// zero; a previous flag-file Version must never be used as a fallback.
#ZeroStripeFlagVersion: close({
	headerVersion:                int & >=1
	headerRedundancyMode:         "Mirror" | "Stripe"
	flagFilePresent:              bool
	flagFileVersion?:             int & >=1
	flagFileRedundancyMode?:      "Mirror" | "Stripe"
	olderFlagFileVersionFallback: false
	exactVersionLookup:           true
	missingFlagFileMeansZero:     true

	if flagFilePresent {
		flagFileVersion:        headerVersion
		flagFileRedundancyMode: headerRedundancyMode
	}
})

// [ZeroStripeFlagCommit]
// The extended flag file, when present, is persisted before Stripe 0/Header.
// Stripe 0 remains the commit point. A failed flag-file write prevents the
// Header write; a failed Header write leaves the previous watermark selected.
#ZeroStripeFlagCommit: close({
	watermarkBefore:             int & >=0 & <=18446744073709551614
	targetVersion:               watermarkBefore + 1
	flagFilePresent:             bool
	flagFileWriteSucceeded:      bool
	flagFileWrittenBeforeHeader: bool
	headerWriteSucceeded:        bool
	headerCommitSucceeded:       bool
	watermarkAfter:              int & >=0 & <=18446744073709551615

	if !flagFilePresent {
		flagFileWriteSucceeded: true
	}
	if flagFilePresent && headerWriteSucceeded {
		flagFileWriteSucceeded:      true
		flagFileWrittenBeforeHeader: true
	}
	if flagFilePresent && !flagFileWriteSucceeded {
		headerWriteSucceeded: false
	}
	if headerCommitSucceeded {
		headerWriteSucceeded:   true
		flagFileWriteSucceeded: true
		watermarkAfter:         targetVersion
	}
	if !headerCommitSucceeded {
		watermarkAfter: watermarkBefore
	}
})

// [ZeroStripeFlagLock]
// Header and extended flag-file locks are one indivisible lock-group claim.
// Callers may hold both or neither, but may not acquire either independently.
#ZeroStripeFlagLock: close({
	headerLockHeld:   bool
	flagFileLockHeld: headerLockHeld
	sameLockGroup:    bool
	if headerLockHeld {
		sameLockGroup: true
	}
	if !headerLockHeld {
		sameLockGroup: false
	}
})

// [ZeroStripeFlagRead]
// A set flag synthesizes zeroes without reading or caching a data Stripe. A
// clear flag follows the existing cache / persistent-Stripe read path.
#ZeroStripeFlagRead: close({
	flag:                 0 | 1
	source:               "ZeroFill" | "Cache" | "PersistentStorage"
	stripeCacheCreated:   bool
	persistentStripeRead: bool

	if flag == 1 {
		source:               "ZeroFill"
		stripeCacheCreated:   false
		persistentStripeRead: false
	}
	if flag == 0 {
		source: "Cache" | "PersistentStorage"
	}
	if flag == 0 && source == "Cache" {
		stripeCacheCreated:   false
		persistentStripeRead: false
	}
	if flag == 0 && source == "PersistentStorage" {
		persistentStripeRead: true
		stripeCacheCreated:   true
	}
})

// [ZeroStripeFlagWrite]
// A write into a logically-zero Stripe starts from a zeroed payload, overlays
// the caller's bytes, and clears the flag in the pending target Version.
#ZeroStripeFlagWrite: close({
	flagBefore:             0 | 1
	zeroInitializedPayload: bool
	callerDataOverlaid:     bool
	flagAfter:              0 | 1
	stripeDirty:            bool

	if flagBefore == 1 {
		zeroInitializedPayload: true
		callerDataOverlaid:     true
		flagAfter:              0
		stripeDirty:            true
	}
	if flagBefore == 0 {
		flagAfter: 0
	}
})

// [ZeroStripeFlagTruncate]
// Truncate growth may flag newly introduced full Stripes as zero. If growth
// extends an existing final Stripe that already contains logical data, that
// boundary Stripe must preserve its old prefix and materialize the zero tail.
#ZeroStripeFlagTruncate: close({
	newFullStripeCount:            int & >=0
	newFullStripesFlaggedZero:     bool
	extensionWithinExistingStripe: bool
	existingBoundaryHasData:       bool
	boundaryStripeFlag:            0 | 1
	boundaryPayloadMaterialized:   bool

	if newFullStripeCount > 0 {
		newFullStripesFlaggedZero: true
	}
	if newFullStripeCount == 0 {
		newFullStripesFlaggedZero: false
	}
	if extensionWithinExistingStripe && existingBoundaryHasData {
		boundaryStripeFlag:          0
		boundaryPayloadMaterialized: true
	}
})
