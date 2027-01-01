package distribution

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	physicalio "github.com/tetsup/flexraid/pkg/io"
	"github.com/tetsup/flexraid/pkg/metrics"
	"github.com/tetsup/flexraid/pkg/shared"
	"github.com/tetsup/flexraid/pkg/storage"
)

type WriteStripeRequest struct {
	Context        context.Context
	ObjectID       shared.ObjectID
	StripeID       storage.StripeID
	ChunkSize      uint32
	Version        storage.StripeVersion // Optional object-wide Version supplied by Orchestration.
	Layout         Layout
	IOIndexes      []int
	ReservationIDs map[int]string
	Data           []byte
	Sync           bool
}
type WriteStripeResponse struct {
	Version storage.StripeVersion
	// [PlacementWriteOutcome] Successfully persisted physical chunks, including partial failures.
	WrittenChunks int
}

// writeStripe is a low-level helper for Distribution package tests. Production
// callers must use WriteStripeSet to preserve the Object-wide commit boundary.
func (d *Distribution) writeStripe(request WriteStripeRequest) (response WriteStripeResponse, err error) {
	started := time.Now()
	defer func() {
		logOperation(d, "WriteStripe", started, err, "object_id", request.ObjectID.String(), "stripe_id", request.StripeID, "bytes", len(request.Data))
	}()
	if request.Context == nil {
		request.Context = context.Background()
	}
	if request.ChunkSize == 0 {
		return response, fmt.Errorf("chunk size must be positive")
	}
	if err = request.Context.Err(); err != nil {
		return response, err
	}
	key := stripeIDKey{objectID: request.ObjectID, stripeID: request.StripeID}
	unlockStripe, unlockMap := d.lockStripe(key, true)
	unlockMap()
	defer unlockStripe()
	version := request.Version
	validateVersion := version != 0
	if version == 0 {
		finishVersion := d.startTraceSpan("StripeVersionAllocate")
		d.mapMu.Lock()
		version = d.nextVersion(key)
		d.mapMu.Unlock()
		finishVersion(nil)
	}
	unlockVersion := d.lockVersion(key, version, true)
	defer unlockVersion()
	response, err = d.writeStripeLocked(request, version, validateVersion, nil)
	// This package-private helper builds arbitrary test states one Stripe at a
	// time. Production commits use WriteStripeSet and publish incrementally.
	if err == nil {
		d.mapMu.Lock()
		d.selectObjectVersionsLocked(request.ObjectID)
		d.mapMu.Unlock()
	}
	return response, err
}

func (d *Distribution) writeStripeLocked(request WriteStripeRequest, version storage.StripeVersion, validateVersion bool, commitStripeIDs []storage.StripeID) (response WriteStripeResponse, err error) {
	if request.Context == nil {
		request.Context = context.Background()
	}
	if request.ChunkSize == 0 {
		return response, fmt.Errorf("chunk size must be positive")
	}
	if err = request.Context.Err(); err != nil {
		return response, err
	}
	request.Version = version
	key := stripeIDKey{objectID: request.ObjectID, stripeID: request.StripeID}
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
	if request.StripeID == 0 && validateVersion {
		d.mapMu.Lock()
		for key, versions := range d.versions {
			if key.objectID != request.ObjectID || key.stripeID == 0 {
				continue
			}
			if candidate := versions[request.Version]; candidate != nil && !candidate.recoverable {
				d.mapMu.Unlock()
				return response, fmt.Errorf("data Stripe %d Version %d is not recoverable: %w", key.stripeID, request.Version, ErrDataCorrupted)
			}
		}
		d.mapMu.Unlock()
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
	if validateVersion {
		d.mapMu.Lock()
		watermark, hasWatermark := d.watermarks[request.ObjectID]
		if (hasWatermark && version != watermark+1) || (!hasWatermark && version != 1) {
			d.mapMu.Unlock()
			return response, ErrAbandonedVersion
		}
		var partial []chunkLocation
		if existing := d.versions[key][version]; existing != nil {
			if existing.recoverable {
				d.mapMu.Unlock()
				return response, ErrVersionAlreadyExists
			}
			for number, location := range existing.chunks {
				_, location.missing = existing.missing[number]
				partial = append(partial, location)
			}
		}
		d.mapMu.Unlock()
		for _, location := range partial {
			if _, deleteErr := d.ios[location.ioIndex].Delete(physicalio.DeleteRequest{Context: request.Context, Key: location.key}); deleteErr != nil && !errors.Is(deleteErr, os.ErrNotExist) {
				return response, fmt.Errorf("remove incomplete Version %d chunk: %w", version, deleteErr)
			}
			d.publishPhysicalFileRemoved(location)
		}
		if len(partial) > 0 {
			d.mapMu.Lock()
			if existing := d.versions[key][version]; existing != nil {
				for chunk, location := range existing.chunks {
					d.enqueueChunkCacheResidency(request.ObjectID, request.StripeID, version, chunk, metrics.DistributionChunkCacheVersion, location, false)
					d.enqueueVersionChunk(request.ObjectID, request.StripeID, version, chunk, location, false)
				}
				for chunk := range existing.missing {
					d.enqueueVersionMissing(request.ObjectID, request.StripeID, version, chunk, false)
				}
				d.enqueueVersionState(request.ObjectID, request.StripeID, version, existing, false)
				d.enqueueMetricsEvents(metrics.DistributionVersionMembershipChanged{ObjectID: request.ObjectID, StripeID: request.StripeID, Version: version, Present: false})
			}
			delete(d.versions[key], version)
			d.mapMu.Unlock()
		}
	}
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
			versions := d.versions[key]
			if versions == nil {
				versions = make(map[storage.StripeVersion]*versionInfo)
				d.versions[key] = versions
			}
			if existing := versions[version]; existing != nil {
				for chunk, location := range existing.chunks {
					d.enqueueChunkCacheResidency(request.ObjectID, request.StripeID, version, chunk, metrics.DistributionChunkCacheVersion, location, false)
					d.enqueueVersionChunk(request.ObjectID, request.StripeID, version, chunk, location, false)
				}
				for chunk := range existing.missing {
					d.enqueueVersionMissing(request.ObjectID, request.StripeID, version, chunk, false)
				}
			} else {
				d.addVersionKeyLocked(versionIDKey{stripeIDKey: key, version: version})
				d.enqueueMetricsEvents(metrics.DistributionVersionMembershipChanged{ObjectID: request.ObjectID, StripeID: request.StripeID, Version: version, Present: true})
			}
			partial := &versionInfo{method: method, chunkSize: request.ChunkSize, chunks: cloneChunks(written), recoverable: false}
			versions[version] = partial
			d.enqueueVersionState(request.ObjectID, request.StripeID, version, partial, true)
			for chunk, location := range written {
				d.enqueueVersionChunk(request.ObjectID, request.StripeID, version, chunk, location, true)
			}
			d.mapMu.Unlock()
		}
	}
	chunkNos := orderedChunkNos(chunks)
	writeRequests := make([]chunkWriteRequest, len(chunkNos))
	for index, no := range chunkNos {
		if err = request.Context.Err(); err != nil {
			savePartial()
			return response, err
		}
		ioIndex := request.IOIndexes[int(no.index())]
		if no.isParity() {
			ioIndex = request.IOIndexes[int(method.numChunks)]
		}
		fileKey := storage.FileKey{ObjectID: request.ObjectID, StripeVersion: version, LayoutID: layoutFor(method, no), StripeID: request.StripeID}
		encoded := chunks[no]
		sparse := len(encoded) > 0 && allZeroBytes(chunks[no])
		writeRequests[index] = chunkWriteRequest{
			chunk:   no,
			ioIndex: ioIndex,
			request: physicalio.WriteRequest{Context: request.Context, Key: fileKey, Data: encoded, Sparse: sparse, Sync: request.Sync, ReservationID: reservationIDForChunk(request.ReservationIDs, no, method.numChunks)},
		}
	}
	writeResults := writeChunksConcurrently(writeRequests, func(writeRequest chunkWriteRequest) error {
		_, writeErr := d.ios[writeRequest.ioIndex].Write(writeRequest.request)
		return writeErr
	})
	var firstWriteErr error
	for index, result := range writeResults {
		writeRequest := writeRequests[index]
		d.recordChunkOperation("Write", result.err)
		if result.err != nil {
			if firstWriteErr == nil {
				firstWriteErr = fmt.Errorf("write chunk %d to I/O %d: %w", writeRequest.chunk, writeRequest.ioIndex, result.err)
			}
			continue
		}
		written[writeRequest.chunk] = chunkLocation{
			ioIndex:   writeRequest.ioIndex,
			key:       writeRequest.request.Key,
			sizeBytes: uint64(len(writeRequest.request.Data)),
		}
		d.enqueueMetricsEvents(metrics.PhysicalFileCreated{FileKey: writeRequest.request.Key})
		response.WrittenChunks++
	}
	if firstWriteErr != nil {
		savePartial()
		err = firstWriteErr
		d.logger.Error("stripe write failed", "object_id", request.ObjectID.String(), "stripe_id", request.StripeID, "error", err)
		return response, err
	}
	finishPublish := d.startTraceSpan("StripeVersionPublish")
	defer func() { finishPublish(err) }()
	d.mapMu.Lock()
	versions := d.versions[key]
	if versions == nil {
		versions = make(map[storage.StripeVersion]*versionInfo)
		d.versions[key] = versions
	}
	if existing := versions[version]; existing != nil {
		for chunk, location := range existing.chunks {
			d.enqueueChunkCacheResidency(request.ObjectID, request.StripeID, version, chunk, metrics.DistributionChunkCacheVersion, location, false)
			d.enqueueVersionChunk(request.ObjectID, request.StripeID, version, chunk, location, false)
		}
		for chunk := range existing.missing {
			d.enqueueVersionMissing(request.ObjectID, request.StripeID, version, chunk, false)
		}
	} else {
		d.addVersionKeyLocked(versionIDKey{stripeIDKey: key, version: version})
		d.enqueueMetricsEvents(metrics.DistributionVersionMembershipChanged{ObjectID: request.ObjectID, StripeID: request.StripeID, Version: version, Present: true})
	}
	committedVersion := &versionInfo{method: method, chunkSize: request.ChunkSize, chunks: cloneChunks(written), recoverable: true}
	versions[version] = committedVersion
	d.enqueueVersionState(request.ObjectID, request.StripeID, version, committedVersion, true)
	for chunk, location := range written {
		d.enqueueVersionChunk(request.ObjectID, request.StripeID, version, chunk, location, true)
	}
	if request.StripeID == 0 && len(commitStripeIDs) > 0 {
		if err = d.commitStripeSetSelectionLocked(request.ObjectID, version, commitStripeIDs); err != nil {
			d.mapMu.Unlock()
			return response, err
		}
	}
	d.mapMu.Unlock()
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

func allZeroBytes(data []byte) bool {
	for _, value := range data {
		if value != 0 {
			return false
		}
	}
	return true
}

func reservationIDForChunk(reservations map[int]string, no chunkNo, dataChunkCount uint8) string {
	if reservations == nil {
		return ""
	}
	index := int(no.index())
	if no.isParity() {
		index = int(dataChunkCount)
	}
	return reservations[index]
}
