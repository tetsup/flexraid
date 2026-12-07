package spec

import "list"

// #LayoutConstants contains format-level sizes. Values are supplied by the
// format configuration rather than hard-coded into the placement constraints.
#LayoutConstants: {
	blockSize:        int & >0
	stripe0ChunkSize: int & >0
	headerSize:       int & >=0

	_stripe0Aligned: true & (mod(stripe0ChunkSize, blockSize) == 0)
	_headerFits:     true & (headerSize < stripe0ChunkSize)
}

// #HeaderLayout is the layout metadata persisted in the Object Header.
// chunkSize applies to every regular Stripe (StripeID >= 1); Stripe 0 uses
// the format-level stripe0ChunkSize instead.
// [HeaderLayout]
#HeaderLayout: {
	mode:         "Mirror" | "Stripe"
	chunkSize:    int & >0
	dataChunks:   int & >0
	parityChunks: int & >=0

	if mode == "Mirror" {
		dataChunks:   int & >=2
		parityChunks: 0
	}
	if mode == "Stripe" {
		dataChunks:   int & >=2
		parityChunks: 1
	}
}

// #PlacementConfiguration is the policy and format input for new placement.
// Disk counts and sizes are parameters; this definition does not prescribe
// concrete block, Stripe 0, or maximum Chunk sizes.
// [PlacementConfiguration]
#PlacementConfiguration: {
	constants:       #LayoutConstants
	diskCount:       int & >0
	minMirrorCopies: int & >=2
	dataChunks:      int & >=2
	parityChunks:    1
	maxChunkSize:    int & >=constants.blockSize

	_maxChunkAligned: true & (mod(maxChunkSize, constants.blockSize) == 0)
	_mirrorFits:      true & (diskCount >= minMirrorCopies)
}

// #StripeCapacity carries the capacity boundaries derived by the placement
// planner from the format constants and selected layout. The derivation is:
//   Mirror: Stripe0 = stripe0ChunkSize - headerSize; regular = chunkSize.
//   Stripe: Stripe0 = stripe0ChunkSize * dataChunks - headerSize;
//           regular = chunkSize * dataChunks.
// DriveCount is dataChunks + parityChunks. minimumDataSize is the capacity
// before the final Stripe; maximumDataSize is the capacity after it. These are
// explicit derived values because CUE cannot symbolically calculate products
// and sums of unconstrained integer fields.
// [StripeCapacity]
#StripeCapacity: {
	mode:                  "Mirror" | "Stripe"
	stripe0ChunkSize:      int & >0
	headerSize:            int & >=0
	chunkSize:             int & >0
	dataChunks:            int & >0
	parityChunks:          int & >=0
	driveCount:            int & >0
	stripeCount:           int & >=1
	stripe0DataCapacity:   int & >0
	regularStripeCapacity: int & >0
	minimumDataSize:       int & >=0
	maximumDataSize:       int & >minimumDataSize

	if stripeCount == 1 {
		minimumDataSize: 0
		maximumDataSize: stripe0DataCapacity
	}
	if stripeCount > 1 {
		minimumDataSize: int & >=stripe0DataCapacity
	}
}

// #NewPlacementCandidate checks that a proposed layout fits the logical data
// size and configured resources. Stripe 0 has a format-fixed Chunk size; every
// regular Stripe uses the same selected, block-aligned Chunk size.
// [NewPlacementCandidate]
#NewPlacementCandidate: {
	dataSize:      int & >=0
	configuration: #PlacementConfiguration
	layout:        #HeaderLayout
	stripe0:       #ActiveStripe
	stripeCount:   int & >=1
	capacity:      #StripeCapacity

	layout: {
		chunkSize:     int & >=configuration.constants.blockSize & <=configuration.maxChunkSize
		_chunkAligned: true & (mod(chunkSize, configuration.constants.blockSize) == 0)
	}
	capacity: {
		mode:                  layout.mode
		stripe0ChunkSize:      stripe0.chunkSize
		headerSize:            configuration.constants.headerSize
		chunkSize:             layout.chunkSize
		dataChunks:            layout.dataChunks
		parityChunks:          layout.parityChunks
		driveCount:            stripe0.layout.driveCount
		stripeCount:           stripeCount
		stripe0DataCapacity:   int & >0
		regularStripeCapacity: int & >0
		maximumDataSize:       int & >=dataSize
		if layout.mode == "Mirror" {
			stripe0DataCapacity:   int & <=stripe0ChunkSize
			regularStripeCapacity: layout.chunkSize
		}
		if layout.mode == "Stripe" {
			regularStripeCapacity: int & >=layout.chunkSize
		}
	}
	let selectedLayout = layout
	stripe0: {
		chunkSize: configuration.constants.stripe0ChunkSize
		layout: {driveCount: int & <=configuration.diskCount}
	}

	if layout.mode == "Mirror" {
		layout: {
			dataChunks:   int & >=configuration.minMirrorCopies & <=configuration.diskCount
			parityChunks: 0
		}
		stripe0: {layout: {type: "M", driveCount: selectedLayout.dataChunks}}
	}
	if layout.mode == "Stripe" {
		layout: {
			dataChunks:   configuration.dataChunks
			parityChunks: configuration.parityChunks
		}
		stripe0: {
			layout: {type: "P", driveCount: selectedLayout.dataChunks + selectedLayout.parityChunks}
		}
	}

	if stripeCount == 1 {
		dataSize: int & >=capacity.minimumDataSize & <=capacity.maximumDataSize
	}
	if stripeCount > 1 {
		dataSize: int & >capacity.minimumDataSize & <=capacity.maximumDataSize
	}
}

// #ActiveStripe is the selected recoverable layout for one logical StripeID.
// The map key in #RecoveredObjectLayout is the StripeID; it is not repeated here.
// [ActiveStripe]
#ActiveStripe: {
	layout:    #PhysicalLayout
	chunkSize: int & >0
}

// #RecoveredObjectLayout validates persisted evidence using format constants,
// not today's placement policy. Stripe 0 has the fixed format Chunk size; every
// regular Stripe has the same Header-defined Chunk size.
// [RecoveredObjectLayout]
#RecoveredObjectLayout: {
	dataSize:    int & >=0
	constants:   #LayoutConstants
	header:      #HeaderLayout
	stripeCount: int & >=1
	capacity:    #StripeCapacity

	// Stripe 0 is mandatory because it contains the Header and anchors recovery.
	stripe0FilenameLayout: #PhysicalLayout
	stripes: close({
		"0":                 #ActiveStripe
		[=~"^[1-9][0-9]*$"]: #ActiveStripe
	})

	stripes: "0": {
		layout:    stripe0FilenameLayout
		chunkSize: constants.stripe0ChunkSize
	}

	stripeCount: len(stripes)
	let expectedStripeIDs = {for i in list.Range(0, stripeCount, 1) {"\(i)": true}}
	let actualStripeIDs = {for id, _ in stripes {"\(id)": true}}
	_stripeIDsContiguous: true & (len(expectedStripeIDs & actualStripeIDs) == stripeCount)

	header: {
		chunkSize:     int & >0
		_chunkAligned: true & (mod(chunkSize, constants.blockSize) == 0)
	}
	capacity: {
		mode:                  header.mode
		stripe0ChunkSize:      constants.stripe0ChunkSize
		headerSize:            constants.headerSize
		chunkSize:             header.chunkSize
		dataChunks:            header.dataChunks
		parityChunks:          header.parityChunks
		driveCount:            stripe0FilenameLayout.driveCount
		stripeCount:           stripeCount
		stripe0DataCapacity:   int & >0
		regularStripeCapacity: int & >0
		maximumDataSize:       int & >=dataSize
		if header.mode == "Mirror" {
			stripe0DataCapacity:   int & <=stripe0ChunkSize
			regularStripeCapacity: header.chunkSize
		}
		if header.mode == "Stripe" {
			regularStripeCapacity: int & >=header.chunkSize
		}
	}

	if stripeCount == 1 {
		dataSize: int & >=capacity.minimumDataSize & <=capacity.maximumDataSize
	}
	if stripeCount > 1 {
		dataSize: int & >capacity.minimumDataSize & <=capacity.maximumDataSize
	}

	if header.mode == "Mirror" {
		stripe0FilenameLayout: {type: "M", driveCount: header.dataChunks}
	}
	if header.mode == "Stripe" {
		stripe0FilenameLayout: {type: "P", driveCount: header.dataChunks + header.parityChunks}
	}

	for id, stripe in stripes {
		stripes: "\(id)": {layout: stripe0FilenameLayout}
		if id != "0" {
			stripes: "\(id)": {chunkSize: header.chunkSize}
		}
	}
}
