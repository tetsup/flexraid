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

type ReadStripeRequest struct {
	Context            context.Context
	ObjectID           shared.ObjectID
	StripeID           storage.StripeID
	ChunkSize          uint32
	RepairIOIndexes    []int
	DenyPersistentRead func() bool
}
type ReadStripeResponse struct {
	Data     []byte
	Version  storage.StripeVersion
	Repaired bool
}

func (d *Distribution) ReadStripe(request ReadStripeRequest) (response ReadStripeResponse, err error) {
	started := time.Now()
	defer func() {
		logOperation(d, "ReadStripe", started, err, "object_id", request.ObjectID.String(), "stripe_id", request.StripeID, "bytes", len(response.Data))
	}()
	if request.ChunkSize == 0 {
		return response, fmt.Errorf("chunk size must be positive")
	}
	if request.Context == nil {
		request.Context = context.Background()
	}
	if err = request.Context.Err(); err != nil {
		return response, err
	}
	if request.DenyPersistentRead != nil && request.DenyPersistentRead() {
		return response, ErrCacheLimited
	}
	key := stripeIDKey{objectID: request.ObjectID, stripeID: request.StripeID}
	d.mapMu.RLock()
	_, objectFailed := d.failedObjects[request.ObjectID]
	d.mapMu.RUnlock()
	if objectFailed {
		return response, ErrObjectFailed
	}
	unlockStripe, unlockMap := d.lockStripe(key, len(request.RepairIOIndexes) > 0)
	if _, failed := d.failedObjects[request.ObjectID]; failed {
		unlockMap()
		unlockStripe()
		return response, ErrObjectFailed
	}
	info := d.objects[request.ObjectID][request.StripeID]
	if info == nil {
		unlockMap()
		unlockStripe()
		return response, ErrStripeNotFound
	}
	versionNo := info.version
	if versions := d.versions[key]; versions == nil || versions[versionNo] == nil || !versions[versionNo].recoverable {
		unlockMap()
		unlockStripe()
		return response, ErrDataCorrupted
	}
	unlockMap()
	exclusive := len(request.RepairIOIndexes) > 0
	unlockVersion := d.lockVersion(key, versionNo, exclusive)
	if request.DenyPersistentRead != nil && request.DenyPersistentRead() {
		unlockVersion()
		unlockStripe()
		return response, ErrCacheLimited
	}
	markUnrecoverableAfterUnlock := false
	defer func() {
		if markUnrecoverableAfterUnlock {
			d.markStripeUnrecoverableLocked(key, versionNo)
		}
		unlockVersion()
		unlockStripe()
	}()
	d.mapMu.Lock()
	current := d.objects[request.ObjectID][request.StripeID]
	if current == nil || current.version != versionNo {
		d.mapMu.Unlock()
		return response, ErrStripeNotFound
	}
	info = current
	d.mapMu.Unlock()
	needsClassificationRefresh := false
	stripeKey := stripeKeyInfo{objectID: request.ObjectID, stripeID: request.StripeID, stripeVersion: info.version}
	chunks := make([]chunkDataWithInfo, 0, len(info.chunks))
	missing := make([]chunkNo, 0)
	for _, no := range expectedChunkNos(info.method) {
		location, exists := info.chunks[no]
		if !exists {
			missing = append(missing, no)
			continue
		}
		if location.data == nil {
			if request.DenyPersistentRead != nil && request.DenyPersistentRead() {
				return response, ErrCacheLimited
			}
			read, readErr := d.ios[location.ioIndex].Read(physicalio.ReadRequest{Context: request.Context, Key: location.key})
			d.recordChunkOperation("Read", readErr)
			if readErr != nil {
				if !errors.Is(readErr, os.ErrNotExist) {
					return response, readErr
				}
				d.markChunkMissing(key, info.version, no)
				d.enqueueMetricsEvents(metrics.PhysicalFileMissingConfirmed{FileKey: location.key})
				missing = append(missing, no)
				continue
			}
			payload := read.Data
			if info.method.distributionType == distributionParity && len(payload) != int(request.ChunkSize) {
				d.recordIntegrityError()
				missing = append(missing, no)
				continue
			}
			location.data = payload
			d.markChunkPresent(key, info.version, no)
		}
		chunks = append(chunks, chunkDataWithInfo{stripeKey: stripeKey, distributionMethod: info.method, chunkNo: no, data: location.data})
	}
	if info.method.distributionType == distributionMirror {
		maxPayloadSize := 0
		for _, chunk := range chunks {
			if len(chunk.data) > maxPayloadSize {
				maxPayloadSize = len(chunk.data)
			}
		}
		validChunks := chunks[:0]
		for _, chunk := range chunks {
			if len(chunk.data) != maxPayloadSize {
				d.recordIntegrityError()
				missing = append(missing, chunk.chunkNo)
				continue
			}
			validChunks = append(validChunks, chunk)
		}
		chunks = validChunks
	}
	for _, chunk := range chunks {
		if info.method.distributionType == distributionParity && len(chunk.data) != int(request.ChunkSize) {
			d.recordIntegrityError()
			d.recordRecovery(false)
			d.mapMu.Lock()
			info.corrupted = true
			d.enqueueStripeState(request.ObjectID, request.StripeID, info, true)
			d.mapMu.Unlock()
			markUnrecoverableAfterUnlock = true
			return response, ErrDataCorrupted
		}
		if info.method.distributionType == distributionMirror && len(chunk.data) > int(request.ChunkSize) {
			d.recordIntegrityError()
			d.recordRecovery(false)
			d.mapMu.Lock()
			info.corrupted = true
			d.enqueueStripeState(request.ObjectID, request.StripeID, info, true)
			d.mapMu.Unlock()
			markUnrecoverableAfterUnlock = true
			return response, ErrDataCorrupted
		}
	}
	if request.DenyPersistentRead != nil && request.DenyPersistentRead() {
		return response, ErrCacheLimited
	}
	finishRestore := d.startTraceSpan("StripeRestore")
	restored, restoreErr := restoreStripe(chunks)
	finishRestore(restoreErr)
	if restoreErr != nil {
		d.mapMu.Lock()
		info.corrupted = true
		d.enqueueStripeState(request.ObjectID, request.StripeID, info, true)
		d.mapMu.Unlock()
		d.recordIntegrityError()
		d.recordRecovery(false)
		markUnrecoverableAfterUnlock = true
		d.logger.Error("stripe data corrupted", "object_id", request.ObjectID.String(), "stripe_id", request.StripeID, "error", restoreErr)
		return response, ErrDataCorrupted
	}
	response.Data = restored
	response.Version = info.version
	if len(missing) > 0 {
		d.recordRecovery(true)
		d.mapMu.Lock()
		info.corrupted = true
		d.enqueueStripeState(request.ObjectID, request.StripeID, info, true)
		d.mapMu.Unlock()
		d.logger.Warn("stripe recovered from missing chunks", "object_id", request.ObjectID.String(), "stripe_id", request.StripeID, "missing_chunks", len(missing))
		d.repairStripe(request, info, missing, restored)
		response.Repaired = true
		needsClassificationRefresh = true
	}
	if needsClassificationRefresh {
		d.mapMu.Lock()
		if versions := d.versions[key]; versions != nil {
			if version := versions[info.version]; version != nil {
				version.recoverable = true
				d.enqueueVersionClassification(request.ObjectID, request.StripeID, info.version, version)
			}
		}
		d.mapMu.Unlock()
	}
	return response, nil
}

func (d *Distribution) markChunkMissing(key stripeIDKey, version storage.StripeVersion, no chunkNo) {
	d.mapMu.Lock()
	if versions := d.versions[key]; versions != nil {
		if selected := versions[version]; selected != nil {
			if selected.missing == nil {
				selected.missing = make(map[chunkNo]struct{})
			}
			if _, exists := selected.missing[no]; !exists {
				selected.missing[no] = struct{}{}
				if location, exists := selected.chunks[no]; exists {
					location.missing = true
					selected.chunks[no] = location
				}
				if stripe := d.objects[key.objectID][key.stripeID]; stripe != nil && stripe.version == version {
					if location, exists := stripe.chunks[no]; exists {
						location.missing = true
						stripe.chunks[no] = location
					}
				}
				d.enqueueVersionMissing(key.objectID, key.stripeID, version, no, true)
			}
		}
	}
	d.mapMu.Unlock()
}

func (d *Distribution) markChunkPresent(key stripeIDKey, version storage.StripeVersion, no chunkNo) {
	d.mapMu.Lock()
	if versions := d.versions[key]; versions != nil {
		if selected := versions[version]; selected != nil {
			if _, exists := selected.missing[no]; exists {
				delete(selected.missing, no)
				if location, exists := selected.chunks[no]; exists {
					location.missing = false
					selected.chunks[no] = location
				}
				if stripe := d.objects[key.objectID][key.stripeID]; stripe != nil && stripe.version == version {
					if location, exists := stripe.chunks[no]; exists {
						location.missing = false
						stripe.chunks[no] = location
					}
				}
				d.enqueueVersionMissing(key.objectID, key.stripeID, version, no, false)
			}
		}
	}
	d.mapMu.Unlock()
}

// markStripeUnrecoverableLocked updates failure state while ReadStripe still
// holds the Stripe and selected-Version locks.
func (d *Distribution) markStripeUnrecoverableLocked(key stripeIDKey, versionNo storage.StripeVersion) {
	d.mapMu.Lock()
	if versions := d.versions[key]; versions != nil {
		if version := versions[versionNo]; version != nil {
			version.recoverable = false
			d.enqueueVersionClassification(key.objectID, key.stripeID, versionNo, version)
		}
	}
	if key.stripeID == 0 {
		// Stripe 0 is the Object commit record. Losing it fails the Object;
		// ordinary reads must not silently select an older watermark.
		d.failedObjects[key.objectID] = struct{}{}
	}
	if stripe := d.objects[key.objectID][key.stripeID]; stripe != nil && stripe.version == versionNo {
		d.enqueueStripeState(key.objectID, key.stripeID, stripe, true)
	}
	d.mapMu.Unlock()
}

func (d *Distribution) repairStripe(request ReadStripeRequest, info *stripeInfo, missing []chunkNo, data []byte) {
	minimum := 1
	if info.method.distributionType == distributionParity {
		minimum = int(info.method.numChunks)
	}
	if validateIOIndexes(request.RepairIOIndexes, len(d.ios), minimum) != nil {
		return
	}
	chunkData := make(map[chunkNo][]byte)
	if info.method.distributionType == distributionMirror {
		finishCopy := d.startTraceSpan("MirrorChunkCopy")
		for _, no := range missing {
			chunkData[no] = append([]byte(nil), data...)
		}
		finishCopy(nil)
	} else {
		finishSplit := d.startTraceSpan("StripeSplit")
		chunkData = splitStripe(data, info.method.numChunks)
		finishSplit(nil)
		if containsChunk(missing, parityFlag) {
			finishParity := d.startTraceSpan("ParityGenerate")
			chunkData[parityFlag] = generateParity(orderedDataChunks(chunkData, info.method.numChunks))
			finishParity(nil)
		}
	}
	next := 0
	for _, no := range missing {
		payload, ok := chunkData[no]
		if !ok {
			continue
		}
		fileKey := storage.FileKey{ObjectID: request.ObjectID, StripeVersion: info.version, LayoutID: layoutFor(info.method, no), StripeID: request.StripeID}
		oldLocation, hadOld := info.chunks[no]
		if hadOld {
			_, removeErr := d.ios[oldLocation.ioIndex].Delete(physicalio.DeleteRequest{Context: request.Context, Key: oldLocation.key})
			d.recordChunkOperation("Delete", removeErr)
			if removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) {
				return
			}
		}
		reservationID, pathErr := fileKey.Path()
		if pathErr != nil {
			continue
		}
		// [PhysicalChunkReservationSize]
		reservationBytes := uint64(request.ChunkSize)
		if reservationBytes < uint64(len(payload)) {
			reservationBytes = uint64(len(payload))
		}
		if reservationBytes == 0 {
			reservationBytes = 1
		}
		written := false
		for next < len(request.RepairIOIndexes) {
			index := request.RepairIOIndexes[next]
			next++
			if reserveErr := d.ios[index].ReserveCapacity(request.Context, []physicalio.CapacityReservation{{ID: reservationID, Bytes: reservationBytes}}); reserveErr != nil {
				if request.Context.Err() != nil {
					return
				}
				continue
			}
			_, err := d.ios[index].Write(physicalio.WriteRequest{Context: request.Context, Key: fileKey, Data: payload, ReservationID: reservationID})
			if err != nil {
				d.ios[index].ReleaseCapacityReservation(reservationID)
			}
			d.recordChunkOperation("Write", err)
			if err == nil {
				location := chunkLocation{ioIndex: index, key: fileKey, sizeBytes: uint64(len(payload))}
				d.mapMu.RLock()
				wasMissing := false
				stripeKey := stripeIDKey{objectID: request.ObjectID, stripeID: request.StripeID}
				if versions := d.versions[stripeKey]; versions != nil {
					if version := versions[info.version]; version != nil {
						_, wasMissing = version.missing[no]
					}
				}
				d.mapMu.RUnlock()
				d.mapMu.Lock()
				info.chunks[no] = location
				if versions := d.versions[stripeKey]; versions != nil {
					if version := versions[info.version]; version != nil {
						version.chunks[no] = location
						d.enqueueVersionChunk(request.ObjectID, request.StripeID, info.version, no, location, true)
						if _, wasMissingNow := version.missing[no]; wasMissingNow {
							delete(version.missing, no)
							d.enqueueVersionMissing(request.ObjectID, request.StripeID, info.version, no, false)
						}
					}
				}
				d.mapMu.Unlock()
				if wasMissing {
					d.enqueueMetricsEvents(metrics.PhysicalFileRestored{FileKey: fileKey})
				}
				written = true
				break
			}
		}
		if !written {
			return
		}
	}
	d.mapMu.Lock()
	info.corrupted = false
	d.enqueueStripeState(request.ObjectID, request.StripeID, info, true)
	d.mapMu.Unlock()
}
func containsChunk(chunks []chunkNo, target chunkNo) bool {
	for _, no := range chunks {
		if no == target {
			return true
		}
	}
	return false
}
