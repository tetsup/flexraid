package spec

// #HeaderLayout is the layout metadata persisted in the Object Header.
// ChunkSize is the regular-stripe chunk size. Stripe 0 always uses 4 KiB.
// [HeaderLayout]
#HeaderLayout: {
	mode:         "Mirror" | "Stripe"
	chunkSize:    int & >=4096 & <=2097152
	dataChunks:   int & >=1 & <=9
	parityChunks: int & >=0 & <=1

	_chunkSizeAligned: mod(chunkSize, 4096) == 0
	if mode == "Mirror" {
		parityChunks: 0
	}
	if mode == "Stripe" {
		dataChunks:   int & <=8
		parityChunks: 1
	}
}

// #PhysicalLayout is reconstructed from the LayoutID encoded in chunk filenames.
// DriveCount includes parity chunks. Mirror stores replicas; Stripe stores data
// chunks plus one XOR parity chunk.
// [PhysicalLayout]
#PhysicalLayout: {
	type:       "M" | "P"
	driveCount: int & >=1 & <=9

	if type == "P" {
		driveCount: int & >=2
	}
}

// #PlacementConfiguration is the external policy used when planning new data.
// [PlacementConfiguration]
#PlacementConfiguration: {
	diskCount:    int & >=1 & <=9
	dataChunks:   int & >=1 & <=8
	parityChunks: 1
	maxChunkSize: int & >=4096 & <=2097152

	_maxChunkSizeAligned: mod(maxChunkSize, 4096) == 0
	diskCount:            int & >=(dataChunks + parityChunks)
}

// #NewPlacementCandidate checks that a proposed layout is permitted by the
// current data length and external placement configuration. It deliberately
// does not prescribe one unique chunk size or stripe count.
// [NewPlacementCandidate]
#NewPlacementCandidate: {
	dataSize:      int & >=0 & <=17592186044416
	configuration: #PlacementConfiguration
	layout:        #HeaderLayout

	if dataSize <= 3072 {
		layout: {
			mode:         "Mirror"
			dataChunks:   2
			parityChunks: 0
			chunkSize:    4096
		}
	}
	if dataSize > 3072 {
		layout: {
			mode:         "Stripe"
			dataChunks:   configuration.dataChunks
			parityChunks: configuration.parityChunks
			chunkSize:    int & <=configuration.maxChunkSize
		}
	}
}

// #ActiveStripe is the selected recoverable layout for one logical StripeID.
// The map key in #RecoveredObjectLayout is the StripeID; it is not repeated here.
// [ActiveStripe]
#ActiveStripe: {
	layout:    #PhysicalLayout
	chunkSize: int & >=4096 & <=2097152

	_chunkSizeAligned: mod(chunkSize, 4096) == 0
}

// #RecoveredObjectLayout validates persisted evidence, not today's placement
// policy. Only selected, recoverable stripes within the logical file are passed
// in; stale physical stripes beyond EOF are intentionally omitted.
// [RecoveredObjectLayout]
#RecoveredObjectLayout: {
	dataSize: int & >=0 & <=17592186044416
	header:   #HeaderLayout

	// The Stripe 0 LayoutID is the authoritative physical-layout evidence.
	stripe0FilenameLayout: #PhysicalLayout

	// Every entry is a selected recoverable stripe, keyed by its decimal ID.
	// Stripe 0 is mandatory because it contains the Header and anchors recovery.
	stripes: close({
		"0":                 #ActiveStripe
		[=~"^[1-9][0-9]*$"]: #ActiveStripe
	})

	stripes: "0": {
		layout:    stripe0FilenameLayout
		chunkSize: 4096
	}

	// The file length determines whether Stripe 0 uses Mirror or Parity.
	if dataSize <= 3072 {
		stripe0FilenameLayout: {type: "M"}
		header: {chunkSize: 4096}
		stripes: close({"0": #ActiveStripe})
	}
	if dataSize > 3072 {
		stripe0FilenameLayout: {type: "P"}
	}

	// Header metadata and the filename-derived Stripe 0 layout must agree.
	if stripe0FilenameLayout.type == "M" {
		header: {
			mode:         "Mirror"
			dataChunks:   stripe0FilenameLayout.driveCount
			parityChunks: 0
		}
	}
	if stripe0FilenameLayout.type == "P" {
		header: {
			mode:         "Stripe"
			dataChunks:   stripe0FilenameLayout.driveCount - 1
			parityChunks: 1
		}
	}

	// All selected recoverable stripes of this Object use the same physical
	// redundancy layout. Regular stripes use the Header's persisted chunk size.
	for id, stripe in stripes {
		stripes: "\(id)": {layout: stripe0FilenameLayout}
		if id != "0" {
			stripes: "\(id)": {chunkSize: header.chunkSize}
		}
	}
}
