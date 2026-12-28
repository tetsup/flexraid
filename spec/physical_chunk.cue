package spec

// [PhysicalChunkEncoding]
// A physical Chunk file stores only its payload. The logical Stripe length
// comes from the cached Stripe 0 Header and is never repeated in each Chunk.
#PhysicalChunkFile: close({
	payloadSize:       int & >=0
	physicalFileSize:  int & >=0
	_noPerChunkPrefix: true & (physicalFileSize == payloadSize)
})
