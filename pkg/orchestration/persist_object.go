package orchestration

import (
	"context"
	"fmt"

	cfg "github.com/tetsup/flexraid/pkg/shared/config"
)

// persistNewObject writes every stripe of a new object before the caller exposes
// it in the in-memory namespace. The returned Header contains its final layout.
func (layer *Orchestration) persistNewObject(ctx context.Context, objectHeader header, content []byte) (header, error) {
	updated, _, err := layer.persistNewObjectWithStripe0Cache(ctx, objectHeader, content)
	return updated, err
}

// [ObjectCreateCache]
// persistNewObjectWithStripe0Cache also returns the committed Stripe 0 entry
// so a newly published File Runtime starts with its mandatory cache populated.
func (layer *Orchestration) persistNewObjectWithStripe0Cache(ctx context.Context, objectHeader header, content []byte) (header, *stripeCacheEntry, error) {
	plan, err := planPlacement(objectHeader.Size)
	if err != nil {
		return header{}, nil, err
	}
	objectHeader.Layout = plan[0].Layout
	if len(plan) > 1 {
		objectHeader.Layout.ChunkSize = plan[1].ChunkSize
	} else {
		objectHeader.Layout.ChunkSize = cfg.MinimumChunkSize
	}

	headerBytes, err := objectHeader.MarshalBinary()
	if err != nil {
		return header{}, nil, err
	}
	if uint64(len(headerBytes)) > cfg.HeaderReservedSize {
		return header{}, nil, fmt.Errorf("serialized Header exceeds reserved area")
	}
	if uint64(len(content)) != objectHeader.Size {
		return header{}, nil, fmt.Errorf("object content size does not match Header size")
	}

	file := &runtimeFile{
		objectID:    objectHeader.ObjectID,
		header:      objectHeader,
		stripeCache: make(map[uint64]*stripeCacheEntry, len(plan)),
	}
	var contentOffset uint64
	for _, placement := range plan {
		if err := ctx.Err(); err != nil {
			return header{}, nil, err
		}
		prefix := uint64(0)
		if placement.StripeID == 0 {
			prefix = cfg.HeaderReservedSize
		}
		if placement.DataSize > uint64(int(^uint(0)>>1))-prefix {
			return header{}, nil, fmt.Errorf("stripe %d exceeds addressable memory", placement.StripeID)
		}
		data := make([]byte, int(prefix+placement.DataSize))
		if placement.StripeID == 0 {
			copy(data, headerBytes)
		}
		end := contentOffset + placement.DataSize
		if end > uint64(len(content)) {
			end = uint64(len(content))
		}
		if contentOffset < end {
			copy(data[int(prefix):], content[int(contentOffset):int(end)])
		}
		contentOffset = end
		file.stripeCache[placement.StripeID] = &stripeCacheEntry{data: data, state: stripeCacheDirty}
	}
	if contentOffset != objectHeader.Size {
		return header{}, nil, fmt.Errorf("placement plan covers %d bytes, want %d", contentOffset, objectHeader.Size)
	}
	if _, err := layer.persistDirtyStripesLocked(ctx, file); err != nil {
		if layer.logger != nil {
			layer.logger.Error("new object stripe persistence failed", "object_id", objectHeader.ObjectID.String(), "kind", objectHeader.Kind, "layout", objectHeader.Layout, "error", err)
		}
		return header{}, nil, err
	}
	stripe0 := file.stripeCache[0]
	if stripe0 == nil || stripe0.state != stripeCacheClean {
		return header{}, nil, fmt.Errorf("new Object %s has no clean Stripe 0 cache entry", objectHeader.ObjectID.String())
	}
	return objectHeader, &stripeCacheEntry{
		data: append([]byte(nil), stripe0.data...), version: stripe0.version, state: stripe0.state,
	}, nil
}
