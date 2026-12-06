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
// LayoutID components. payloadSize measures the Chunk payload; its byte-level
// on-disk encoding is intentionally outside this state model.
// [ChunkStructure]
#ChunkStructure: close({
	role:        "data" | "parity"
	index:       int & >=1 & <=9
	payloadSize: int & >=0
})

// #VersionData is the physical evidence grouped under one Stripe Version.
#VersionData: close({
	layout:    #PhysicalLayout
	chunkSize: int & >=4096 & <=2097152
	// Logical Stripe payload length before redundancy encoding.
	dataLength: int & >=0
	chunks: [#ChunkStructure, ...#ChunkStructure]
	_chunkSizeAligned: true & (mod(chunkSize, 4096) == 0)
})

// #VersionValidity checks structural and metadata consistency of a candidate.
// It does not compare payload contents or detect silent corruption.
// [VersionValidity]
#VersionValidity: {
	version: #VersionData
	let v = version
	_dataChunkCount: v.layout.driveCount - 1

	for i, left in v.chunks {
		for j, right in v.chunks {
			if i < j {
				_distinctChunkIDs: true & (left.role != right.role || left.index != right.index)
			}
		}
	}

	for _, chunk in v.chunks {
		if v.layout.type == "M" {
			_mirrorChunk: true & (chunk.role == "data" && chunk.index <= v.layout.driveCount && chunk.payloadSize <= v.chunkSize && chunk.payloadSize >= v.dataLength && chunk.payloadSize == v.chunks[0].payloadSize)
		}
		if v.layout.type == "P" {
			_parityDataChunk: true & (chunk.role != "data" || (chunk.index <= _dataChunkCount && chunk.payloadSize == v.chunkSize))
			_parityChunk:     true & (chunk.role != "parity" || (chunk.index == 1 && chunk.payloadSize == v.chunkSize))
		}
	}

	if v.layout.type == "M" {
		_mirrorLengthBound: true & (v.dataLength <= v.chunkSize)
	}
	if v.layout.type == "P" {
		_stripeLengthBound: true & (v.dataLength <= v.chunkSize*(v.layout.driveCount-1))
	}
}

// #StripeRecoverability defines when structurally valid Chunk evidence can
// reconstruct the complete Stripe. Mirror needs one data replica. XOR 1-parity
// needs all data Chunks, or all but one data Chunk plus the parity Chunk.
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
// greater than the Object's Stripe 0 watermark. Newer candidates are ignored.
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

// #LatestVersionSelection checks each Stripe's locally selected Version.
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
