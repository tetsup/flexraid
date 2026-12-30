package orchestration

import (
	"context"
	"errors"
	"fmt"

	"github.com/tetsup/flexraid/pkg/distribution"
	"github.com/tetsup/flexraid/pkg/shared"
	cfg "github.com/tetsup/flexraid/pkg/shared/config"
	"github.com/tetsup/flexraid/pkg/storage"
)

type initialObject struct {
	objectID         shared.ObjectID
	data             []byte
	stripe0Data      []byte
	stripe0Version   storage.StripeVersion
	zeroStripeRanges []stripeRange
}

func readInitialObjects(ctx context.Context, layer *distribution.Distribution) ([]initialObject, error) {
	objects, err := layer.ListObjects(distribution.ListObjectsRequest{Context: ctx})
	if err != nil {
		return nil, fmt.Errorf("list objects for initialization: %w", err)
	}

	initialObjects := make([]initialObject, 0, len(objects.ObjectIDs))
	for _, objectID := range objects.ObjectIDs {
		data, stripe0Version, err := readInitialHeaderData(ctx, layer, objectID)
		if err != nil {
			return nil, err
		}
		objectHeader, err := decodeInitialHeader(objectID, data)
		if err != nil {
			return nil, err
		}
		var zeroRanges []stripeRange
		if !objectHeader.Deleted && objectHeader.Kind == objectKindFile {
			zeroRanges, err = readInitialZeroStripeFlags(ctx, layer, objectID, objectHeader, stripe0Version, data)
			if err != nil {
				return nil, fmt.Errorf("read zero-Stripe flags for object %s: %w", objectID.String(), err)
			}
		}
		if !objectHeader.Deleted && (objectHeader.Kind == objectKindFile || objectHeader.Kind == objectKindSymlink) {
			if err := validateHeaderStripeLayouts(ctx, layer, objectID, objectHeader, zeroRanges); err != nil {
				if ctx.Err() != nil {
					return nil, ctx.Err()
				}
				if objectHeader.Kind != objectKindSymlink {
					return nil, fmt.Errorf("validate object %s stripe layouts: %w", objectID.String(), err)
				}
				// A broken symlink target is a localized namespace problem.
				// Keep its Header so initialize can protect and hide the link.
				initialObjects = append(initialObjects, initialObject{objectID: objectID, data: data, stripe0Data: append([]byte(nil), data...), stripe0Version: stripe0Version, zeroStripeRanges: zeroRanges})
				continue
			}
		}
		if !objectHeader.Deleted && objectHeader.Kind == objectKindSymlink {
			if objectHeader.Size > uint64(int(^uint(0)>>1))-cfg.HeaderReservedSize {
				// Preserve the Header so initialization can exclude and protect the
				// symlink instead of making the entire namespace unavailable.
				initialObjects = append(initialObjects, initialObject{objectID: objectID, data: data, stripe0Data: append([]byte(nil), data...), stripe0Version: stripe0Version, zeroStripeRanges: zeroRanges})
				continue
			}
			targetData, targetErr := readInitialObjectData(ctx, layer, objectID, int(cfg.HeaderReservedSize)+int(objectHeader.Size), objectHeader.Layout.ChunkSize)
			if targetErr != nil {
				if ctx.Err() != nil {
					return nil, ctx.Err()
				}
				// A broken symlink target is a localized namespace issue. Keep
				// its Header; initialize will mark the target unavailable.
			} else {
				data = targetData
			}
		}
		initialObjects = append(initialObjects, initialObject{objectID: objectID, data: data, stripe0Data: append([]byte(nil), data...), stripe0Version: stripe0Version, zeroStripeRanges: zeroRanges})
	}
	return initialObjects, nil
}

func readInitialZeroStripeFlags(
	ctx context.Context,
	layer *distribution.Distribution,
	objectID shared.ObjectID,
	h header,
	headerVersion storage.StripeVersion,
	stripe0Data []byte,
) ([]stripeRange, error) {
	flagStripeID, maxStripeID, err := zeroStripeFlagFileID(h)
	if err != nil {
		return nil, err
	}
	var extended []byte
	if length := extendedZeroStripeFlagLength(maxStripeID); length > 0 {
		info, infoErr := layer.GetStripeInfo(distribution.GetStripeInfoRequest{
			Context: ctx, ObjectID: objectID, StripeID: flagStripeID, Version: headerVersion,
		})
		if infoErr != nil && !errors.Is(infoErr, distribution.ErrStripeNotFound) {
			return nil, infoErr
		}
		if infoErr == nil {
			geometry, geometryErr := zeroStripeFlagGeometry(h)
			if geometryErr != nil {
				return nil, geometryErr
			}
			if info.Layout != geometry.Layout || info.ChunkSize != geometry.ChunkSize {
				return nil, fmt.Errorf("extended flag Stripe %d has an incompatible layout: %w", flagStripeID, distribution.ErrDataCorrupted)
			}
			read, readErr := layer.ReadStripe(distribution.ReadStripeRequest{
				Context: ctx, ObjectID: objectID, StripeID: flagStripeID, ChunkSize: geometry.ChunkSize,
			})
			if readErr != nil {
				return nil, readErr
			}
			if read.Version != headerVersion || len(read.Data) < length {
				return nil, fmt.Errorf("extended flag Stripe %d does not match Header Version or minimum length: %w", flagStripeID, distribution.ErrDataCorrupted)
			}
			extended = read.Data[:length]
		}
	}
	return decodeZeroStripeFlags(stripe0Data, extended, maxStripeID)
}

func readInitialHeaderData(ctx context.Context, layer *distribution.Distribution, objectID shared.ObjectID) ([]byte, storage.StripeVersion, error) {
	read, err := layer.ReadStripe(distribution.ReadStripeRequest{
		Context: ctx, ObjectID: objectID, StripeID: 0, ChunkSize: cfg.MinimumChunkSize,
	})
	if err != nil {
		return nil, 0, fmt.Errorf("read object %s Stripe 0: %w", objectID.String(), err)
	}
	return read.Data, read.Version, nil
}

// readInitialObjectData reads the leading bytes of an object across stripe boundaries.
func readInitialObjectData(ctx context.Context, layer *distribution.Distribution, objectID shared.ObjectID, size int, chunkSize uint32) ([]byte, error) {
	if size < 0 {
		return nil, fmt.Errorf("negative object data size")
	}
	if chunkSize == 0 {
		return nil, fmt.Errorf("object chunk size must be positive")
	}
	data := make([]byte, 0, size)
	for stripeID := uint64(0); len(data) < size; stripeID++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		stripeChunkSize := chunkSize
		if stripeID == 0 {
			stripeChunkSize = cfg.MinimumChunkSize
		}
		read, err := layer.ReadStripe(distribution.ReadStripeRequest{
			Context:   ctx,
			ObjectID:  objectID,
			StripeID:  storage.StripeID(stripeID),
			ChunkSize: stripeChunkSize,
		})
		if err != nil {
			return nil, fmt.Errorf("read object %s at stripe %d: %w", objectID.String(), stripeID, err)
		}
		if len(read.Data) == 0 {
			return nil, fmt.Errorf("%w: empty stripe while reading object %s", errInvalidHeader, objectID.String())
		}
		data = append(data, read.Data...)
	}
	return data[:size], nil
}
