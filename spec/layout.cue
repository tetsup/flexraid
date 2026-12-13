package spec

import (
	"list"
	"math"
)

// #LayoutConstants contains format-level sizes. Values are supplied by the
// format configuration rather than hard-coded into the placement constraints.
#LayoutConstants: {
	blockSize:        int & >0
	stripe0ChunkSize: int & >0
	headerSize:       int & >=0
	maxChunkSize:     int & >=blockSize

	_stripe0Aligned:  true & (mod(stripe0ChunkSize, blockSize) == 0)
	_maxChunkAligned: true & (mod(maxChunkSize, blockSize) == 0)
	_headerFits:      true & (headerSize < stripe0ChunkSize)
}

// The production on-disk format uses 4 KiB blocks and Stripe 0 chunks,
// a 1 KiB Header, and a 2 MiB maximum data Chunk.
#FlexRAIDFormatConstants: #LayoutConstants & {
	blockSize:        4096
	stripe0ChunkSize: 4096
	headerSize:       1024
	maxChunkSize:     2097152
}

// #HeaderLayout is the layout metadata persisted in the Object Header.
// chunkSize is the size of the first data Stripe (StripeID 1). It may be
// smaller than maxChunkSize while the Object fits in that Stripe. If another
// data Stripe is needed, it is maxChunkSize; StripeID 2 and later are always
// maxChunkSize. Stripe 0 uses the format-level stripe0ChunkSize.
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
	maxChunkSize:    constants.maxChunkSize

	_mirrorFits: true & (diskCount >= minMirrorCopies)
}

// #PlacementGeometrySelection derives the smallest permitted layout that can
// hold the logical file in Stripe 0, then derives the variable first data
// Chunk and total Stripe count. N=2 denotes two-copy Mirror; N>=3 denotes
// single-parity data dispersion. The selected N is an output checked against
// the permitted set and the smallest-fitting rule.
// [PlacementGeometrySelection]
#PlacementGeometrySelection: {
	dataSize: int & >=0
	allowedN: [...int]
	constants:           #LayoutConstants
	selectedN:           int & >=2 & <=8
	mode:                "Mirror" | "Stripe"
	stripe0DataCapacity: int & >0
	stripe1ChunkSize:    int & >0
	stripeCount:         int & >=1

	_allowedNNonempty: len(allowedN) > 0
	_selectedNAllowed: list.Contains(allowedN, selectedN)
	let allowedNSet = {for n in allowedN {"\(n)": true}}
	_allowedNUnique: len(allowedNSet) == len(allowedN)
	let checkedAllowedN = [for n in allowedN {n & >=2 & <=8}]
	_allowedNRange: allowedN == checkedAllowedN
	for n in allowedN if n < selectedN {
		if n == 2 {
			_smallerNDoesNotFit: true & (dataSize > constants.stripe0ChunkSize-constants.headerSize)
		}
		if n >= 3 {
			_smallerNDoesNotFit: true & (dataSize > constants.stripe0ChunkSize*n-constants.headerSize)
		}
	}
	if dataSize > stripe0DataCapacity {
		selectedN: list.Max(allowedN)
	}

	if selectedN == 2 {
		mode:                "Mirror"
		stripe0DataCapacity: constants.stripe0ChunkSize - constants.headerSize
		stripe1ChunkSize:    constants.blockSize
		stripeCount:         1
		dataSize:            int & <=stripe0DataCapacity
	}
	if selectedN >= 3 {
		mode:                "Stripe"
		stripe0DataCapacity: constants.stripe0ChunkSize*selectedN - constants.headerSize
		if dataSize <= stripe0DataCapacity {
			stripe1ChunkSize: constants.blockSize
			stripeCount:      1
		}
		if dataSize > stripe0DataCapacity {
			let remaining = dataSize - stripe0DataCapacity
			let blockCapacity = selectedN * constants.blockSize
			let rawChunkSize = math.Floor((remaining+blockCapacity-1)/blockCapacity) * constants.blockSize
			if rawChunkSize <= constants.maxChunkSize {
				stripe1ChunkSize: rawChunkSize
			}
			if rawChunkSize > constants.maxChunkSize {
				stripe1ChunkSize: constants.maxChunkSize
			}
			let regularCapacity = stripe1ChunkSize * selectedN
			stripeCount: 2 + math.Floor((remaining-1)/regularCapacity)
		}
	}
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
// size and configured resources. Stripe 0 has a format-fixed Chunk size.
// StripeID 1 may be variable up to maxChunkSize; if StripeID 2 is needed,
// StripeID 1 and every later data Stripe must use maxChunkSize.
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

	if stripeCount >= 3 {
		layout: {chunkSize: configuration.maxChunkSize}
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
// not today's placement policy. Stripe 0 has the fixed format Chunk size;
// StripeID 1 uses Header.chunkSize, and StripeID 2 onward use the fixed
// format maxChunkSize.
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
		chunkSize:     int & >0 & <=constants.maxChunkSize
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
	if stripeCount >= 3 {
		header: {chunkSize: constants.maxChunkSize}
	}

	if header.mode == "Mirror" {
		stripe0FilenameLayout: {type: "M", driveCount: header.dataChunks}
	}
	if header.mode == "Stripe" {
		stripe0FilenameLayout: {type: "P", driveCount: header.dataChunks + header.parityChunks}
	}

	for id, _ in stripes {
		if id != "0" {
			stripes: "\(id)": {layout: stripe0FilenameLayout}
		}
		if id == "1" {
			stripes: "\(id)": {chunkSize: header.chunkSize}
		}
		if id != "0" && id != "1" {
			stripes: "\(id)": {chunkSize: constants.maxChunkSize}
		}
	}
}
