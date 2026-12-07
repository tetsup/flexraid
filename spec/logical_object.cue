package spec

// #LogicalObjectIntegrity composes Distribution's selected physical evidence
// with the recovered logical-file layout. Every logical Stripe resolves to the
// Version selected by the Object watermark, and that Version's physical Layout
// and ChunkSize agree with the recovered logical layout. Logical data-size
// bounds are checked by #RecoveredObjectLayout.
// [LogicalObjectIntegrity]
#LogicalObjectIntegrity: {
	layout:       #RecoveredObjectLayout
	distribution: #DistributionObjectIntegrity

	let logicalStripeIDs = {for id, _ in layout.stripes {"\(id)": true}}
	let distributionStripeIDs = {for id, _ in distribution.stripes {"\(id)": true}}
	_stripeCountMatches: true & (layout.stripeCount == len(distributionStripeIDs))
	_stripeIDSetMatches: true & (len(logicalStripeIDs & distributionStripeIDs) == layout.stripeCount)

	_stripe0Selected:         distribution.stripes["0"].versions["\(distribution.selection.watermark)"]
	_stripe0LayoutMatches:    true & (layout.stripes["0"].layout.type == _stripe0Selected.layout.type && layout.stripes["0"].layout.driveCount == _stripe0Selected.layout.driveCount)
	_stripe0ChunkSizeMatches: true & (layout.stripes["0"].chunkSize == _stripe0Selected.chunkSize)
	if layout.stripeCount == 1 {
		_stripe0DataLength: true & (_stripe0Selected.dataLength == layout.dataSize)
	}
	if layout.stripeCount > 1 {
		_stripe0DataLength: true & (_stripe0Selected.dataLength == layout.capacity.stripe0DataCapacity)
	}

	_selectedDataStripes: {
		for _, item in distribution.selection.selection.stripes {
			"\(item.stripeID)": {
				selected:          distribution.stripes["\(item.stripeID)"].versions["\(item.selected)"]
				active:            layout.stripes["\(item.stripeID)"]
				_layoutMatches:    true & (active.layout.type == selected.layout.type && active.layout.driveCount == selected.layout.driveCount)
				_chunkSizeMatches: true & (active.chunkSize == selected.chunkSize)
				if "\(item.stripeID)" == "\(layout.stripeCount-1)" {
					_dataLengthMatches: true & (selected.dataLength == layout.dataSize-layout.capacity.minimumDataSize)
				}
				if "\(item.stripeID)" != "\(layout.stripeCount-1)" {
					_dataLengthMatches: true & (selected.dataLength == layout.capacity.regularStripeCapacity)
				}
			}
		}
	}
	for id, _ in distribution.stripes {
		_layoutStripeExists: layout.stripes[id]
	}
}
