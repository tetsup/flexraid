package distribution

import (
	"context"
	"fmt"
	"time"

	physicalio "github.com/tetsup/flexraid/pkg/io"
	"github.com/tetsup/flexraid/pkg/shared"
	"github.com/tetsup/flexraid/pkg/storage"
)

type WriteStripeRequest struct {
	Context   context.Context
	ObjectID  shared.ObjectID
	StripeID  storage.StripeID
	ChunkSize uint32
	Layout    Layout
	IOIndexes []int
	Data      []byte
	Sync      bool
}
type WriteStripeResponse struct {
	Version storage.StripeVersion
	// [PlacementWriteOutcome] Successfully persisted physical chunks, including partial failures.
	WrittenChunks int
}

func (d *Distribution) WriteStripe(request WriteStripeRequest) (response WriteStripeResponse, err error) {
	started := time.Now()
	defer func() {
		logOperation(d, "WriteStripe", started, err, "object_id", request.ObjectID.String(), "stripe_id", request.StripeID, "bytes", len(request.Data))
	}()
	if request.ChunkSize == 0 {
		return response, fmt.Errorf("chunk size must be positive")
	}
	if err = request.Context.Err(); err != nil {
		return response, err
	}
	key := stripeIDKey{objectID: request.ObjectID, stripeID: request.StripeID}
	unlockStripe, unlockMap := d.lockStripe(key)
	defer unlockStripe()
	if err = d.cacheStripeLocked(request.Context, key); err != nil {
		unlockMap()
		return response, err
	}
	unlockMap()
	method, err := request.Layout.method()
	if err != nil {
		return response, err
	}
	capacity := int(request.ChunkSize) * int(method.numChunks)
	if method.distributionType == distributionMirror {
		capacity = int(request.ChunkSize)
	}
	if len(request.Data) > capacity {
		return response, fmt.Errorf("stripe data exceeds chunk capacity")
	}
	required := int(method.numChunks)
	if method.distributionType == distributionParity {
		required++
	}
	if err = validateIOIndexes(request.IOIndexes, len(d.ios), required); err != nil {
		return response, err
	}
	if method.distributionType == distributionMirror && len(request.IOIndexes) < int(method.numChunks) {
		return response, errInsufficientChunks
	}
	if method.distributionType == distributionParity && len(request.IOIndexes) < required {
		return response, errInsufficientChunks
	}
	finishVersion := d.startTraceSpan("StripeVersionAllocate")
	d.mapMu.Lock()
	version := d.nextVersion(key)
	d.mapMu.Unlock()
	finishVersion(nil)
	chunks := make(map[chunkNo][]byte, required)
	if method.distributionType == distributionMirror {
		finishCopy := d.startTraceSpan("MirrorChunkCopy")
		for i := uint8(0); i < method.numChunks; i++ {
			chunks[chunkNo(i)] = append([]byte(nil), request.Data...)
		}
		finishCopy(nil)
	} else {
		finishSplit := d.startTraceSpan("StripeSplit")
		chunks = splitStripeWithSize(request.Data, method.numChunks, int(request.ChunkSize))
		finishSplit(nil)
		finishParity := d.startTraceSpan("ParityGenerate")
		chunks[parityFlag] = generateParity(orderedDataChunks(chunks, method.numChunks))
		finishParity(nil)
	}
	written := make(map[chunkNo]chunkLocation, len(chunks))
	savePartial := func() {
		if len(written) > 0 {
			d.mapMu.Lock()
			defer d.mapMu.Unlock()
			versions := d.versions[key]
			if versions == nil {
				versions = make(map[storage.StripeVersion]*versionInfo)
				d.versions[key] = versions
			}
			versions[version] = &versionInfo{method: method, chunkSize: request.ChunkSize, chunks: cloneChunks(written), recoverable: false}
			d.refreshStripeCleanupQueueLocked(key)
		}
	}
	for _, no := range orderedChunkNos(chunks) {
		if err = request.Context.Err(); err != nil {
			savePartial()
			return response, err
		}
		ioIndex := request.IOIndexes[int(no.index())]
		if no.isParity() {
			ioIndex = request.IOIndexes[int(method.numChunks)]
		}
		fileKey := storage.FileKey{ObjectID: request.ObjectID, StripeVersion: version, LayoutID: layoutFor(method, no), StripeID: request.StripeID}
		finishEncode := d.startTraceSpan("ChunkEncode")
		encoded := encodeChunk(uint64(len(request.Data)), chunks[no])
		finishEncode(nil)
		_, writeErr := d.ios[ioIndex].Write(physicalio.WriteRequest{Context: request.Context, Key: fileKey, Data: encoded, Sync: request.Sync})
		d.recordChunkOperation("Write", writeErr)
		if writeErr != nil {
			savePartial()
			err = fmt.Errorf("write chunk %d to I/O %d: %w", no, ioIndex, writeErr)
			d.logger.Error("stripe write failed", "object_id", request.ObjectID.String(), "stripe_id", request.StripeID, "io_index", ioIndex, "chunk", no, "error", err)
			return response, err
		}
		written[no] = chunkLocation{ioIndex: ioIndex, key: fileKey, data: append([]byte(nil), chunks[no]...), totalLength: uint64(len(request.Data)), sizeBytes: uint64(len(encoded))}
		response.WrittenChunks++
	}
	finishPublish := d.startTraceSpan("StripeVersionPublish")
	defer func() { finishPublish(err) }()
	d.mapMu.Lock()
	defer d.mapMu.Unlock()
	versions := d.versions[key]
	if versions == nil {
		versions = make(map[storage.StripeVersion]*versionInfo)
		d.versions[key] = versions
	}
	versions[version] = &versionInfo{method: method, chunkSize: request.ChunkSize, chunks: cloneChunks(written), recoverable: true}
	stripes := d.objects[request.ObjectID]
	if stripes == nil {
		stripes = make(map[storage.StripeID]*stripeInfo)
		d.objects[request.ObjectID] = stripes
	}
	stripes[request.StripeID] = &stripeInfo{version: version, method: method, chunkSize: request.ChunkSize, chunks: cloneChunks(written)}
	// Refresh the Stripe's cleanup hints only after the new Version is fully
	// written and published as the selected current Version. mapMu is held,
	// establishing the lock order mapMu -> cleanupQueue.mu.
	d.refreshStripeCleanupQueueLocked(key)
	response.Version = version
	return response, nil
}

func validateIOIndexes(indexes []int, total, minimum int) error {
	if len(indexes) < minimum {
		return errInsufficientChunks
	}
	seen := make(map[int]struct{}, len(indexes))
	for _, index := range indexes {
		if index < 0 || index >= total {
			return fmt.Errorf("I/O index %d out of range", index)
		}
		if _, ok := seen[index]; ok {
			return fmt.Errorf("duplicate I/O index %d", index)
		}
		seen[index] = struct{}{}
	}
	return nil
}
func splitStripe(data []byte, count uint8) map[chunkNo][]byte {
	if count == 0 {
		return map[chunkNo][]byte{}
	}
	size := (len(data) + int(count) - 1) / int(count)
	return splitStripeWithSize(data, count, size)
}

func splitStripeWithSize(data []byte, count uint8, size int) map[chunkNo][]byte {
	result := make(map[chunkNo][]byte, count)
	if count == 0 || size < 0 || len(data) > size*int(count) {
		return result
	}
	for i := 0; i < int(count); i++ {
		chunk := make([]byte, size)
		start := i * size
		if start < len(data) {
			end := start + size
			if end > len(data) {
				end = len(data)
			}
			copy(chunk, data[start:end])
		}
		result[chunkNo(i)] = chunk
	}
	return result
}
func orderedDataChunks(chunks map[chunkNo][]byte, count uint8) [][]byte {
	result := make([][]byte, count)
	for i := range result {
		result[i] = chunks[chunkNo(i)]
	}
	return result
}
func orderedChunkNos(chunks map[chunkNo][]byte) []chunkNo {
	result := make([]chunkNo, 0, len(chunks))
	for no := range chunks {
		result = append(result, no)
	}
	for i := 0; i < len(result); i++ {
		for j := i + 1; j < len(result); j++ {
			if result[j] < result[i] {
				result[i], result[j] = result[j], result[i]
			}
		}
	}
	return result
}
