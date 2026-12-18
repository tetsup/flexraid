package distribution

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"time"

	"github.com/tetsup/flexraid/pkg/shared"
	"github.com/tetsup/flexraid/pkg/storage"
)

type WriteStripeSetRequest struct {
	Context    context.Context
	ObjectID   shared.ObjectID
	Version    storage.StripeVersion
	Sync       bool
	StripeIDs  []storage.StripeID
	LoadStripe func(context.Context, storage.StripeID) (WriteStripeRequest, error)
}

type WriteStripeSetResponse struct {
	WrittenStripes uint32
	WrittenChunks  int
}

// [LockAcquisitionOrder]
// [LockReleaseOrder]
// [DataConsistencyConcurrency]
// [WriteCommitOrder]
// [WriteCommitLockScope]
// WriteStripeSet writes one Object Version while holding every affected Stripe
// and Version lock through the final Stripe 0 commit. LoadStripe supplies one
// payload at a time so large zero ranges do not require eager payload buffers.
func (d *Distribution) WriteStripeSet(request WriteStripeSetRequest) (response WriteStripeSetResponse, err error) {
	started := time.Now()
	defer func() {
		logOperation(d, "WriteStripeSet", started, err,
			"object_id", request.ObjectID.String(), "version", request.Version,
			"stripe_count", len(request.StripeIDs), "written_stripes", response.WrittenStripes)
	}()

	ctx := request.Context
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return response, err
	}
	if request.Version == 0 {
		return response, fmt.Errorf("Stripe Version must be positive")
	}
	d.mapMu.RLock()
	_, objectFailed := d.failedObjects[request.ObjectID]
	d.mapMu.RUnlock()
	if objectFailed {
		return response, ErrObjectFailed
	}
	if len(request.StripeIDs) == 0 || request.LoadStripe == nil {
		return response, fmt.Errorf("Stripe IDs and loader are required")
	}

	stripeIDs := append([]storage.StripeID(nil), request.StripeIDs...)
	sort.Slice(stripeIDs, func(i, j int) bool { return stripeIDs[i] < stripeIDs[j] })
	containsStripe0 := false
	for index, stripeID := range stripeIDs {
		if index > 0 && stripeIDs[index-1] == stripeID {
			return response, fmt.Errorf("duplicate Stripe ID %d", stripeID)
		}
		containsStripe0 = containsStripe0 || stripeID == 0
	}
	if !containsStripe0 {
		return response, fmt.Errorf("Stripe 0 is required to commit Object Version %d", request.Version)
	}

	stripeUnlocks := make([]func(), 0, len(stripeIDs))
	defer func() {
		for index := len(stripeUnlocks) - 1; index >= 0; index-- {
			stripeUnlocks[index]()
		}
	}()
	finishStripeLocks := d.startTraceSpan("WriteStripeSetLockWait")
	for _, stripeID := range stripeIDs {
		if err := ctx.Err(); err != nil {
			finishStripeLocks(err)
			return response, err
		}
		key := stripeIDKey{objectID: request.ObjectID, stripeID: stripeID}
		unlockStripe, unlockMap := d.lockStripe(key, true)
		unlockMap()
		stripeUnlocks = append(stripeUnlocks, unlockStripe)
	}
	finishStripeLocks(nil)
	d.mapMu.RLock()
	_, objectFailed = d.failedObjects[request.ObjectID]
	d.mapMu.RUnlock()
	if objectFailed {
		return response, ErrObjectFailed
	}

	versionUnlocks := make([]func(), 0, len(stripeIDs))
	defer func() {
		for index := len(versionUnlocks) - 1; index >= 0; index-- {
			versionUnlocks[index]()
		}
	}()
	finishVersionLocks := d.startTraceSpan("WriteStripeSetVersionLockWait")
	for _, stripeID := range stripeIDs {
		if err := ctx.Err(); err != nil {
			finishVersionLocks(err)
			return response, err
		}
		key := stripeIDKey{objectID: request.ObjectID, stripeID: stripeID}
		versionUnlocks = append(versionUnlocks, d.lockVersion(key, request.Version, true))
	}
	finishVersionLocks(nil)

	// Data Stripes are written in ascending order. Stripe 0 is always last and
	// publishes the watermark only after all updated data Versions are ready.
	writeOrder := make([]storage.StripeID, 0, len(stripeIDs))
	for _, stripeID := range stripeIDs {
		if stripeID != 0 {
			writeOrder = append(writeOrder, stripeID)
		}
	}
	writeOrder = append(writeOrder, 0)
	for _, stripeID := range writeOrder {
		if err := ctx.Err(); err != nil {
			return response, err
		}
		finishLoadStripe := d.startTraceSpan("WriteStripeSetLoadStripe")
		stripeRequest, loadErr := request.LoadStripe(ctx, stripeID)
		finishLoadStripe(loadErr)
		if loadErr != nil {
			return response, fmt.Errorf("load Stripe %d for Version %d: %w", stripeID, request.Version, loadErr)
		}
		if stripeRequest.StripeID != stripeID {
			return response, fmt.Errorf("loader returned Stripe %d for requested Stripe %d", stripeRequest.StripeID, stripeID)
		}
		if stripeRequest.ObjectID != (shared.ObjectID{}) && stripeRequest.ObjectID != request.ObjectID {
			return response, fmt.Errorf("loader returned a different ObjectID for Stripe %d", stripeID)
		}
		if stripeRequest.Version != 0 && stripeRequest.Version != request.Version {
			return response, fmt.Errorf("loader returned Version %d for target Version %d", stripeRequest.Version, request.Version)
		}
		stripeRequest.Context = ctx
		stripeRequest.ObjectID = request.ObjectID
		stripeRequest.Version = request.Version
		stripeRequest.Sync = request.Sync
		var commitStripeIDs []storage.StripeID
		if stripeID == 0 {
			commitStripeIDs = stripeIDs
		}
		finishWriteStripe := d.startTraceSpanWithMetadata("WriteStripeSetWriteStripe", shared.TraceMetadata{
			ObjectID: request.ObjectID.String(), StripeID: strconv.FormatUint(uint64(stripeID), 10),
		})
		written, writeErr := d.writeStripeLocked(stripeRequest, request.Version, true, commitStripeIDs)
		finishWriteStripe(writeErr)
		response.WrittenChunks += written.WrittenChunks
		if writeErr != nil {
			return response, fmt.Errorf("write Stripe %d: %w", stripeID, writeErr)
		}
		response.WrittenStripes++
	}

	return response, nil
}
