package spec

// Expected to fail: POSIX operations are not admitted while Draining.
rule: #AdmissionRule & {
	phase: "Draining"
	operation: "POSIX"
	accepted: true
}
