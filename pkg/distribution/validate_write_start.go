package distribution

import (
	"context"
	"fmt"

	"github.com/tetsup/flexraid/pkg/shared"
)

type ValidateWriteStartRequest struct {
	Context  context.Context
	ObjectID shared.ObjectID
}

// ValidateWriteStart is a read-only assertion that no recognized physical
// Version remains above the committed Stripe 0 watermark.
func (d *Distribution) ValidateWriteStart(request ValidateWriteStartRequest) error {
	ctx := request.Context
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	d.mapMu.RLock()
	if _, failed := d.failedObjects[request.ObjectID]; failed {
		d.mapMu.RUnlock()
		return ErrObjectFailed
	}
	defer d.mapMu.RUnlock()
	watermark, exists := d.watermarks[request.ObjectID]
	if !exists {
		for key := range d.versions {
			if key.objectID == request.ObjectID {
				return ErrStripeNotFound
			}
		}
		if len(d.orphans[request.ObjectID]) == 0 {
			return nil
		}
		return ErrAbandonedVersion
	}
	for key, versions := range d.versions {
		if key.objectID != request.ObjectID {
			continue
		}
		for version := range versions {
			if version > watermark {
				return fmt.Errorf("Stripe %d has uncommitted Version %d above watermark %d: %w", key.stripeID, version, watermark, ErrAbandonedVersion)
			}
		}
	}
	for _, location := range d.orphans[request.ObjectID] {
		if location.key.StripeVersion > watermark {
			return fmt.Errorf("orphan Stripe %d Version %d is above watermark %d: %w", location.key.StripeID, location.key.StripeVersion, watermark, ErrAbandonedVersion)
		}
	}
	return nil
}
