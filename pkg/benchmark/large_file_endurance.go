package benchmark

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"time"
)

const largeFileEnduranceChunkBytes = 4 << 20

// runLargeFileEnduranceWorkload exercises a single sparse logical file whose
// written extents are distributed across the complete logical address range.
// It writes a bounded dense working set and repeatedly updates selected extents.
// Content verification is skipped only for deliberately lossy backing stores.
func runLargeFileEnduranceWorkload(root string, logicalBytes, writeBytes int64, duration time.Duration, seed int64, recorder *enduranceRecorder, counters *enduranceCounters, evictCache func() error, checkPhysical func() (bool, error), checkMemory func() error, skipVerification bool) error {
	if logicalBytes <= 0 || writeBytes <= 0 || writeBytes > logicalBytes || writeBytes%largeFileEnduranceChunkBytes != 0 {
		return fmt.Errorf("invalid large-file sizes: logical=%d write=%d; write size must be a positive multiple of %d and no larger than logical size", logicalBytes, writeBytes, largeFileEnduranceChunkBytes)
	}
	path := filepath.Join(root, "large-file-image.raw")
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0644)
	if err != nil {
		return fmt.Errorf("create large image: %w", err)
	}
	registered := false
	defer func() {
		if file != nil {
			_ = file.Close()
		}
		if registered && os.Remove(path) == nil {
			counters.deleted.Add(1)
			counters.active.Add(-1)
			counters.bytes.Add(-logicalBytes)
		}
	}()
	if err := file.Truncate(logicalBytes); err != nil {
		return fmt.Errorf("size large image to %d bytes: %w", logicalBytes, err)
	}
	counters.created.Add(1)
	counters.active.Add(1)
	counters.bytes.Add(logicalBytes)
	registered = true

	chunkCount := int(writeBytes / largeFileEnduranceChunkBytes)
	counters.largeFileLogicalBytes.Store(logicalBytes)
	counters.largeFileExtents.Store(uint64(chunkCount))
	logicalSlots := logicalBytes / largeFileEnduranceChunkBytes
	if int64(int(logicalSlots)) != logicalSlots {
		return errors.New("logical image has too many extents for this platform")
	}
	if int64(chunkCount) > logicalSlots {
		return errors.New("written extent count exceeds logical extent slots")
	}
	// Spread extents over the whole image, including high Stripe IDs, while
	// keeping the actual dense write volume bounded by writeBytes.
	rng := rand.New(rand.NewSource(seed))
	permutation := rng.Perm(int(logicalSlots))
	if len(permutation) < chunkCount {
		return errors.New("not enough logical extent slots")
	}
	offsets := make([]int64, chunkCount)
	for index := range offsets {
		offsets[index] = int64(permutation[index]) * largeFileEnduranceChunkBytes
	}
	hashes := make([][32]byte, chunkCount)
	started := time.Now()
	deadline := started.Add(duration)
	batchSize := min(64, chunkCount) // At most 256 MiB per initial batch.
	buffer := make([]byte, largeFileEnduranceChunkBytes)

	for index := 0; index < chunkCount; index++ {
		if _, err := rng.Read(buffer); err != nil {
			return fmt.Errorf("generate initial extent %d: %w", index, err)
		}
		hashes[index] = sha256.Sum256(buffer)
		if _, err := file.WriteAt(buffer, offsets[index]); err != nil {
			return fmt.Errorf("write initial extent %d at offset %d: %w", index, offsets[index], err)
		}
		counters.largeFileWrittenBytes.Add(int64(len(buffer)))
		if (index+1)%batchSize == 0 || index+1 == chunkCount {
			operationStarted := time.Now()
			if err := file.Sync(); err != nil {
				return fmt.Errorf("commit initial extent batch ending at %d: %w", index, err)
			}
			if err := recordLargeFileOperation(recorder, "initial-write-sync", offsets[index], int64((index%batchSize+1)*largeFileEnduranceChunkBytes), operationStarted); err != nil {
				return err
			}
			if evictCache != nil {
				if err := evictCache(); err != nil {
					return fmt.Errorf("evict cache after initial extent batch: %w", err)
				}
			}
			if err := checkLargeFileGuards(checkPhysical, checkMemory); err != nil {
				return err
			}
		}
	}

	// Repeatedly update random extents. Four writes to the same extent are
	// deliberately coalesced before Sync to exercise dirty-cache reuse.
	firstUpdateBatch := true
	for firstUpdateBatch || time.Now().Before(deadline) {
		firstUpdateBatch = false
		var batchWrittenBytes int64
		for update := 0; update < batchSize && (update == 0 || time.Now().Before(deadline)); update++ {
			index := rng.Intn(chunkCount)
			for rewrite := 0; rewrite < 4; rewrite++ {
				if _, err := rng.Read(buffer); err != nil {
					return fmt.Errorf("generate update payload: %w", err)
				}
				if _, err := file.WriteAt(buffer, offsets[index]); err != nil {
					return fmt.Errorf("update extent %d at offset %d: %w", index, offsets[index], err)
				}
				hashes[index] = sha256.Sum256(buffer)
				counters.largeFileWrittenBytes.Add(int64(len(buffer)))
				counters.largeFileUpdates.Add(1)
				batchWrittenBytes += int64(len(buffer))
			}
		}
		operationStarted := time.Now()
		if err := file.Sync(); err != nil {
			return fmt.Errorf("sync updated extents: %w", err)
		}
		if err := recordLargeFileOperation(recorder, "random-update-sync", 0, batchWrittenBytes, operationStarted); err != nil {
			return err
		}
		if evictCache != nil {
			if err := evictCache(); err != nil {
				return fmt.Errorf("evict cache after random update batch: %w", err)
			}
		}
		if err := checkLargeFileGuards(checkPhysical, checkMemory); err != nil {
			return err
		}
		// Read recently updated extents before the next update batch. This
		// alternates cache hits and post-eviction physical reads.
		for sample := 0; sample < 8; sample++ {
			index := rng.Intn(chunkCount)
			if _, err := file.ReadAt(buffer, offsets[index]); err != nil {
				return fmt.Errorf("read extent %d at offset %d: %w", index, offsets[index], err)
			}
			counters.largeFileReadBytes.Add(int64(len(buffer)))
			if !skipVerification && sha256.Sum256(buffer) != hashes[index] {
				return fmt.Errorf("data mismatch after update at extent %d offset %d", index, offsets[index])
			}
		}
	}

	// Verify written extents only when the backing store preserves data.
	verificationStarted := time.Now()
	if !skipVerification {
		for index := range offsets {
			if _, err := file.ReadAt(buffer, offsets[index]); err != nil {
				return fmt.Errorf("verify extent %d at offset %d: %w", index, offsets[index], err)
			}
			counters.largeFileReadBytes.Add(int64(len(buffer)))
			if sha256.Sum256(buffer) != hashes[index] {
				return fmt.Errorf("final data integrity mismatch at extent %d offset %d", index, offsets[index])
			}
		}
	}
	if err := file.Sync(); err != nil {
		return fmt.Errorf("final large image Sync: %w", err)
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("close large image: %w", err)
	}
	file = nil
	if err := os.Remove(path); err != nil {
		return fmt.Errorf("remove verified large image: %w", err)
	}
	counters.deleted.Add(1)
	counters.active.Add(-1)
	counters.bytes.Add(-logicalBytes)
	registered = false
	if skipVerification {
		return recordLargeFileOperation(recorder, "data-verification-skipped", 0, 0, verificationStarted)
	}
	return recordLargeFileOperation(recorder, "full-data-verification", 0, writeBytes, verificationStarted)
}

func checkLargeFileGuards(checkPhysical func() (bool, error), checkMemory func() error) error {
	if checkPhysical != nil {
		reached, err := checkPhysical()
		if err != nil {
			return fmt.Errorf("measure physical storage: %w", err)
		}
		if reached {
			return errors.New("physical storage limit reached")
		}
	}
	if checkMemory != nil {
		if err := checkMemory(); err != nil {
			return err
		}
	}
	return nil
}

func recordLargeFileOperation(recorder *enduranceRecorder, operation string, offset, bytes int64, started time.Time) error {
	if recorder == nil {
		return nil
	}
	now := time.Now()
	return recorder.Record(enduranceOperation{UnixTimeNS: now.UnixNano(), StartedNS: started.UnixNano(), EndedNS: now.UnixNano(), Phase: "large-file-endurance", Operation: operation, Offset: offset, Bytes: bytes, DurationNS: now.Sub(started).Nanoseconds(), Status: "completed"})
}
