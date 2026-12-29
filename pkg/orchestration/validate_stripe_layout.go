package orchestration

import (
	"context"
	"fmt"
	"math"

	"github.com/tetsup/flexraid/pkg/distribution"
	"github.com/tetsup/flexraid/pkg/shared"
	cfg "github.com/tetsup/flexraid/pkg/shared/config"
	"github.com/tetsup/flexraid/pkg/storage"
)

// validateHeaderStripeLayouts checks every stripe that belongs to the logical
// file. Physical stripes beyond EOF are deliberately ignored.
func validateHeaderStripeLayouts(ctx context.Context, layer *distribution.Distribution, objectID shared.ObjectID, h header) error {
	first, err := geometryFor(h, 0)
	if err != nil {
		return err
	}
	count := uint64(1)
	if h.Size > first.Capacity {
		if first.Layout.Type == distribution.LayoutMirror {
			return fmt.Errorf("%w: mirror file exceeds first-stripe capacity", errInvalidHeader)
		}
		regularCapacity := uint64(h.Layout.ChunkSize) * uint64(first.Layout.NumChunks)
		if regularCapacity == 0 {
			return errInvalidHeader
		}
		remaining := h.Size - first.Capacity
		additional := 1 + (remaining-1)/regularCapacity
		if additional >= uint64(math.MaxInt64) {
			return fmt.Errorf("%w: stripe count exceeds supported range", errInvalidHeader)
		}
		count += additional
	}
	if count > uint64(math.MaxInt64) {
		return fmt.Errorf("%w: stripe count exceeds supported range", errInvalidHeader)
	}
	stripes, err := layer.ListStripeInfos(distribution.ListStripeInfosRequest{Context: ctx, ObjectID: objectID})
	if err != nil {
		return err
	}
	var validated uint64
	for _, info := range stripes.Stripes {
		id := uint64(info.StripeID)
		if id >= count {
			// A physical stripe left behind by a previous larger layout is stale.
			continue
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		geometry, err := geometryFor(h, info.StripeID)
		if err != nil {
			return fmt.Errorf("invalid header geometry for stripe %d: %w", id, err)
		}
		if info.Layout != geometry.Layout {
			return fmt.Errorf("%w: stripe %d layout %v does not match header layout %v",
				distribution.ErrDataCorrupted, id, info.Layout, geometry.Layout)
		}
		// Mirror is only used for stripe zero. Its on-disk payload length is
		// the logical data length, so the physical chunk size cannot be inferred
		// from a scan; stripe zero always uses MinimumChunkSize.
		if id > 0 && info.ChunkSize != geometry.ChunkSize {
			return fmt.Errorf("%w: stripe %d chunk size %d does not match header chunk size %d",
				distribution.ErrDataCorrupted, id, info.ChunkSize, geometry.ChunkSize)
		}
		validated++
	}
	if validated != count {
		return fmt.Errorf("%w: header requires %d stripes but only %d recoverable stripes are present",
			distribution.ErrDataCorrupted, count, validated)
	}
	return nil
}

func (layer *Orchestration) readStripeValidated(ctx context.Context, objectID shared.ObjectID, h header, geometry stripeGeometry) ([]byte, error) {
	data, _, _, err := layer.readStripeValidatedWithVersion(ctx, objectID, h, geometry)
	return data, err
}

func (layer *Orchestration) readStripeValidatedWithVersion(ctx context.Context, objectID shared.ObjectID, h header, geometry stripeGeometry) (data []byte, version storage.StripeVersion, repaired bool, err error) {
	defer func() { layer.recordReadError(objectID, err) }()
	info, err := layer.distribution.GetStripeInfo(distribution.GetStripeInfoRequest{
		Context: ctx, ObjectID: objectID, StripeID: geometry.StripeID,
	})
	if err != nil {
		return nil, 0, false, err
	}
	if info.Layout != geometry.Layout {
		return nil, 0, false, fmt.Errorf("%w: stripe %d layout does not match header", distribution.ErrDataCorrupted, geometry.StripeID)
	}
	if geometry.StripeID > 0 && info.ChunkSize != geometry.ChunkSize {
		return nil, 0, false, fmt.Errorf("%w: stripe %d chunk size %d does not match header chunk size %d",
			distribution.ErrDataCorrupted, geometry.StripeID, info.ChunkSize, geometry.ChunkSize)
	}
	stripe, err := layer.distribution.ReadStripe(distribution.ReadStripeRequest{
		Context: ctx, ObjectID: objectID, StripeID: geometry.StripeID, ChunkSize: geometry.ChunkSize,
	})
	if err != nil {
		return nil, 0, false, err
	}
	logicalLength := uint64(0)
	if geometry.StripeID == 0 {
		logicalLength = cfg.HeaderReservedSize
		if remaining := h.Size; remaining < geometry.Capacity {
			logicalLength += remaining
		} else {
			logicalLength += geometry.Capacity
		}
	} else if geometry.FileOffset < h.Size {
		logicalLength = h.Size - geometry.FileOffset
		if logicalLength > geometry.Capacity {
			logicalLength = geometry.Capacity
		}
	}
	if logicalLength > uint64(len(stripe.Data)) {
		return nil, 0, false, fmt.Errorf("%w: stripe %d restored %d bytes, header requires %d", distribution.ErrDataCorrupted, geometry.StripeID, len(stripe.Data), logicalLength)
	}
	return stripe.Data[:int(logicalLength)], stripe.Version, stripe.Repaired, nil
}
