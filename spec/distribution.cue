package spec

import "list"

// #Uint64DecimalPattern is the canonical decimal representation of uint64 keys.
#Uint64DecimalPattern: "^(0|[1-9][0-9]{0,18}|1[0-7][0-9]{18}|18[0-3][0-9]{17}|184[0-3][0-9]{16}|18446[0-6][0-9]{14}|184467[0-3][0-9]{13}|1844674[0-3][0-9]{12}|184467440[0-6][0-9]{10}|1844674407[0-2][0-9]{9}|18446744073[0-6][0-9]{8}|1844674407370[0-8][0-9]{6}|18446744073709[0-4][0-9]{5}|184467440737095[0-4][0-9]{4}|1844674407370955[0-0][0-9]{3}|18446744073709551[0-5][0-9]{2}|184467440737095516[0-0][0-9]|1844674407370955161[0-5])$"

// #VersionOwnership defines Distribution's Object -> Stripe -> Version
// identity hierarchy. Map keys carry the identifiers, so identifiers are not
// duplicated in their values. Nesting makes each Version belong to exactly
// one Object and one Stripe within that Object.
// [VersionOwnership]
#VersionOwnership: close({
	let uint64Key = #Uint64DecimalPattern
	objects: close({
		[=~#ObjectIDPattern]: close({
			stripes: close({
				[=~uint64Key]: close({
					versions: close({
						[=~uint64Key]: {}
					})
				})
			})
		})
	})
})

// #StripeDataStructure describes one physical Stripe and its Version candidates.
// Version numbers are map keys; the selected Version is runtime-derived state.
// [StripeDataStructure]
#StripeDataStructure: close({
	let uint64Key = #Uint64DecimalPattern
	versions: close({
		[=~uint64Key]: #VersionData
	})
})

// #ChunkStructure describes one physical Chunk. Role and index are the
// LayoutID components. The physical file contains only raw Chunk payload bytes;
// payloadSize is therefore the complete physical file size. Per-Chunk framing
// or a repeated logical Stripe length is not part of the on-disk format.
// [ChunkStructure]
#ChunkStructure: close({
	role:        "data" | "parity"
	index:       int & >=1
	payloadSize: int & >=0
})

// #VersionData is the physical evidence grouped under one Stripe Version.
#VersionData: close({
	layout:    #PhysicalLayout
	chunkSize: int & >0
	// Logical Stripe payload length derived from the Stripe 0 Header and layout;
	// this is not stored in any physical Chunk.
	dataLength: int & >=0
	chunks: [#ChunkStructure, ...#ChunkStructure]
})

// #VersionDataMatch verifies that the selected-version projection describes the
// same physical Version record stored under its Stripe's Version key.
// [VersionDataMatch]
#VersionDataMatch: {
	actual:             #VersionData
	candidate:          #VersionData
	_layoutTypeMatches: true & (actual.layout.type == candidate.layout.type)
	_driveCountMatches: true & (actual.layout.driveCount == candidate.layout.driveCount)
	_chunkSizeMatches:  true & (actual.chunkSize == candidate.chunkSize)
	_dataLengthMatches: true & (actual.dataLength == candidate.dataLength)
	let actualChunks = {for _, chunk in actual.chunks {"\(chunk.role):\(chunk.index)": chunk}}
	let candidateChunks = {for _, chunk in candidate.chunks {"\(chunk.role):\(chunk.index)": chunk}}
	_chunkSetMatches: true & (len(actualChunks) == len(candidateChunks))
	for id, chunk in actualChunks {
		_chunkRoleMatches:    true & (chunk.role == candidateChunks[id].role)
		_chunkIndexMatches:   true & (chunk.index == candidateChunks[id].index)
		_chunkPayloadMatches: true & (chunk.payloadSize == candidateChunks[id].payloadSize)
	}
}

// #VersionValidity checks structural and metadata consistency of a candidate.
// It does not compare payload contents or detect silent corruption.
// [VersionValidity]
#VersionValidity: {
	version: #VersionData
	let v = version
	let dataSlots = v.layout.driveCount - 1

	for i, left in v.chunks {
		for j, right in v.chunks {
			if i < j {
				_distinctChunkIDs: true & (left.role != right.role || left.index != right.index)
			}
		}
	}

	_dataCount: len([for _, chunk in v.chunks if chunk.role == "data" {chunk}])
	_parityCount: len([for _, chunk in v.chunks if chunk.role == "parity" {chunk}])
	_dataCountMin: true & (_dataCount >= 1)

	for _, chunk in v.chunks {
		if v.layout.type == "M" {
			_mirrorChunk:       true & (chunk.role == "data" && chunk.index <= v.layout.driveCount && chunk.payloadSize >= v.dataLength && chunk.payloadSize <= v.chunkSize)
			_mirrorPayloadSize: true & (chunk.payloadSize == v.chunks[0].payloadSize)
		}
		if v.layout.type == "P" {
			_parityDataChunk: true & (chunk.role != "data" || (chunk.index <= dataSlots && chunk.payloadSize == v.chunkSize))
			_parityChunk:     true & (chunk.role != "parity" || (chunk.index == 1 && chunk.payloadSize == v.chunkSize))
		}
	}

	if v.layout.type == "M" {
		_mirrorDataCountBound: true & (_dataCount <= v.layout.driveCount)
		_parityAbsent:         true & (_parityCount == 0)
		_mirrorLengthBound:    true & (v.dataLength <= v.chunkSize)
	}
	if v.layout.type == "P" {
		_parityDataCountBound: true & (_dataCount <= dataSlots)
		_parityCountBound:     true & (_parityCount <= 1)
		_stripeLengthBound:    true & (v.dataLength <= v.chunkSize*dataSlots)
	}
}

// #StripeRecoverability defines when structurally valid Chunk evidence can
// reconstruct the complete Stripe. Mirror needs one data replica. The
// supported Parity layout has one XOR parity Chunk and can tolerate one missing
// data Chunk.
// [StripeRecoverability]
#StripeRecoverability: {
	version: #VersionData
	let v = version
	_versionValidity: #VersionValidity & {version: v}

	if v.layout.type == "P" {
		_dataCount: len([for _, chunk in v.chunks if chunk.role == "data" {chunk}])
		_parityCount: len([for _, chunk in v.chunks if chunk.role == "parity" {chunk}])
		_parityRecoverable: true & ((_dataCount == v.layout.driveCount-1) || (_dataCount == v.layout.driveCount-2 && _parityCount == 1))
	}
}

// #RecoverableVersion is a selection-time projection of a recoverable Version.
// Its numeric version field exposes the map key for order-independent maximum
// selection; it is not duplicated in the persisted Stripe / Version record.
#RecoverableVersion: {
	version: int & >=0 & <=18446744073709551615
	data:    #VersionData
	let d = data
	_recoverability: #StripeRecoverability & {version: d}
}

// [RuntimeReadFailure]
// Runtime read failures never trigger implicit Version fallback. An
// unrecoverable data Stripe remains failed until explicit Recovery handles it;
// an unrecoverable Stripe 0 fails the entire Object because it owns the commit
// watermark. Full Version selection is reserved for initialization / Recovery.
#RuntimeReadFailure: close({
	dataStripe: "FailSelectedStripe"
	stripe0:    "FailObject"
	fallback:   false
	reselection: "ExplicitRecoveryOnly"
})

// #Stripe0VersionSelection defines the commit watermark as the greatest
// recoverable Version candidate on Stripe 0.
#Stripe0VersionSelection: {
	candidates: [#RecoverableVersion, ...#RecoverableVersion]
	selected: list.Max([for _, candidate in candidates {candidate.version}])
	for i, left in candidates {
		for j, right in candidates {
			if i < j {
				_distinctVersions: true & (left.version != right.version)
			}
		}
	}
}

// #DataStripeVersionSelection selects the greatest recoverable Version not
// greater than the Object's Stripe 0 watermark while reconstructing selection
// during initialization or explicit Recovery. Runtime Read does not reselect.
#DataStripeVersionSelection: {
	stripeID:  int & >=1
	watermark: int & >=0 & <=18446744073709551615
	candidates: [#RecoverableVersion, ...#RecoverableVersion]
	let eligible = [for _, candidate in candidates if candidate.version <= watermark {candidate.version}]
	selected: list.Max(eligible)
	for i, left in candidates {
		for j, right in candidates {
			if i < j {
				_distinctVersions: true & (left.version != right.version)
			}
		}
	}
}

// #LatestVersionSelection checks each Stripe's locally selected Version during
// initialization or explicit Recovery. Runtime Read does not invoke selection.
// Stripe 0 selects its greatest recoverable candidate. Each data Stripe selects
// its greatest recoverable candidate not above the supplied watermark.
// [LatestVersionSelection]
#LatestVersionSelection: {
	stripe0: #Stripe0VersionSelection
	stripes: [...#DataStripeVersionSelection]

	_stripeIDs: {for _, stripe in stripes {"\(stripe.stripeID)": true}}
	_uniqueStripeIDs: true & (len(_stripeIDs) == len(stripes))
}

// #VersionConsistency validates one Object's cross-Stripe commit state.
// Stripe 0 anchors the watermark; data Stripes may select different Versions.
// [VersionConsistency]
#VersionConsistency: {
	watermark: int & >=0 & <=18446744073709551615
	selection: #LatestVersionSelection

	_watermarkMatchesStripe0: true & (selection.stripe0.selected == watermark)
	for _, stripe in selection.stripes {
		_sameWatermark: true & (stripe.watermark == watermark)
	}
}

// #DistributionObjectIntegrity composes the physical hierarchy and the
// per-Stripe commit selection into one coherent Distribution Object. The
// selected candidate must exist in that Stripe's owned Version map and itself
// be recoverable. The Stripe map is the complete physical Stripe set supplied
// for the Object; Stripe 0 is mandatory. Logical contiguity is checked when this
// physical state is composed with the recovered logical-file layout.
// [DistributionObjectIntegrity]
#DistributionObjectIntegrity: {
	let uint64Key = #Uint64DecimalPattern
	stripes: close({
		"0":           #StripeDataStructure
		[=~uint64Key]: #StripeDataStructure
	})
	selection: #VersionConsistency

	let selectedData = {for _, item in selection.selection.stripes {"\(item.stripeID)": item}}

	// Every selected data Stripe must physically exist. Physical Stripes may
	// outlive the logical layout after an Object shrink; logical membership is
	// checked when this physical state is composed with the recovered Header.
	for id, _ in selectedData {
		_selectedStripeExists: list.Contains([for stripeID, _ in stripes {stripeID}], id)
	}

	// Stripe 0's selected watermark must resolve to an owned, recoverable Version.
	_stripe0SelectedCandidate: [for _, candidate in selection.selection.stripe0.candidates if candidate.version == selection.watermark {candidate}][0]
	_stripe0VersionKeyExists: true & list.Contains([for key, _ in stripes["0"].versions {key}], "\(selection.watermark)")
	_stripe0SelectedExists: stripes["0"].versions["\(selection.watermark)"]
	_stripe0SelectedRecoverable: #StripeRecoverability & {version: _stripe0SelectedExists}
	_stripe0SelectedDataMatches: #VersionDataMatch & {actual: _stripe0SelectedExists, candidate: _stripe0SelectedCandidate.data}
	_watermarkMatchesStripe0: true & (selection.selection.stripe0.selected == selection.watermark)

	selectedVersionKeys: {
		for _, item in selection.selection.stripes {
			"\(item.stripeID)": true & list.Contains([for key, _ in stripes["\(item.stripeID)"].versions {key}], "\(item.selected)")
		}
	}
	selectedVersionDataMatches: {
		for _, item in selection.selection.stripes {
			"\(item.stripeID)": #VersionDataMatch & {
				actual: stripes["\(item.stripeID)"].versions["\(item.selected)"]
				candidate: [for _, candidate in item.candidates if candidate.version == item.selected {candidate.data}][0]
			}
		}
	}
}

// #DistributionState is the complete in-memory physical-state model keyed by
// ObjectID. Each Object value owns its Stripe maps, which in turn own Version
// maps; Chunk descriptors remain inside their Version values.
// [DistributionState]
#DistributionState: close({
	objects: close({
		[=~#ObjectIDPattern]: #DistributionObjectIntegrity
	})
})
