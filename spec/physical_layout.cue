package spec

// #PhysicalLayout is reconstructed from the LayoutID encoded in chunk filenames.
// DriveCount includes parity chunks. Mirror stores replicas; Stripe stores data
// chunks plus one XOR parity chunk.
// [PhysicalLayout]
#PhysicalLayout: {
	type:       "M" | "P"
	driveCount: int & >0

	if type == "P" {
		driveCount: int & >=2
	}
}
