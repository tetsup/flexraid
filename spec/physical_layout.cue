package spec

// #PhysicalLayout is reconstructed from the LayoutID encoded in chunk filenames.
// DriveCount includes all physical chunks. Mirror has at least two replicas;
// Parity has at least two data chunks plus one XOR parity chunk.
// [PhysicalLayout]
#PhysicalLayout: {
	type:       "M" | "P"
	driveCount: int & >0

	if type == "M" {
		driveCount: int & >=2
	}
	if type == "P" {
		driveCount: int & >=3
	}
}
