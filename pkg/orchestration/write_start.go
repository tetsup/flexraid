package orchestration

import (
	"context"
	"errors"

	"github.com/tetsup/flexraid/pkg/distribution"
)

// prepareFileWriteLocked runs with the Object write lock held. It removes
// watermark-above physical Versions and re-dirties cache entries whose backing
// Version was among the removed candidates.
func (layer *Orchestration) prepareFileWriteLocked(ctx context.Context, file *runtimeFile) error {
	request := distribution.PrepareWriteStartRequest{Context: ctx, ObjectID: file.objectID}
	if err := layer.distribution.PrepareWriteStart(request); err != nil {
		return err
	}
	watermarkResponse, err := layer.distribution.ObjectWatermark(distribution.ObjectWatermarkRequest{
		Context: ctx, ObjectID: file.objectID,
	})
	if errors.Is(err, distribution.ErrStripeNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	redirtied := false
	for _, entry := range file.stripeCache {
		if entry != nil && entry.version > watermarkResponse.Version {
			entry.version = watermarkResponse.Version
			entry.state = stripeCacheDirty
			redirtied = true
		}
	}
	if redirtied {
		// PrepareWriteStart can make previously clean cache entries dirty even
		// when the caller later exits before applying its own mutation.
		layer.enqueueDirtyWritebackLocked(file)
	}
	return nil
}
