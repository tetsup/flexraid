package distribution

import (
	"context"
	"fmt"
	"sort"
	"time"

	"github.com/tetsup/flexraid/pkg/shared"
	"github.com/tetsup/flexraid/pkg/storage"
)

type DeleteObjectRequest struct {
	Context  context.Context
	ObjectID shared.ObjectID
}

type DeleteObjectResponse struct {
	DeletedFiles int
	MoreWork     bool
}

type NextObjectDeleteVersionRequest struct {
	Context  context.Context
	ObjectID shared.ObjectID
}

type NextObjectDeleteVersionResponse struct {
	StripeID  storage.StripeID
	Version   storage.StripeVersion
	IOIndexes []int
	Exists    bool
}

type DeleteObjectVersionRequest struct {
	Context  context.Context
	ObjectID shared.ObjectID
	StripeID storage.StripeID
	Version  storage.StripeVersion
}

type objectDeleteFileKey struct {
	ioIndex int
	key     storage.FileKey
}

type objectDeleteLocation struct {
	location chunkLocation
	current  bool
}

// DeleteObject removes every physical version belonging to a logically deleted Object.
// Each iteration delegates to DeleteObjectVersion, which locks and deletes exactly
// one Stripe Version before returning control to the caller.
func (d *Distribution) DeleteObject(request DeleteObjectRequest) (response DeleteObjectResponse, err error) {
	started := time.Now()
	defer func() {
		logOperation(d, "DeleteObject", started, err,
			"object_id", request.ObjectID.String(), "deleted_files", response.DeletedFiles)
	}()
	for {
		plan, planErr := d.NextObjectDeleteVersion(NextObjectDeleteVersionRequest{Context: request.Context, ObjectID: request.ObjectID})
		if planErr != nil {
			return response, planErr
		}
		if !plan.Exists {
			d.finalizeDeletedObject(request.ObjectID)
			return response, nil
		}
		result, deleteErr := d.deleteObjectVersion(DeleteObjectVersionRequest{
			Context: request.Context, ObjectID: request.ObjectID, StripeID: plan.StripeID, Version: plan.Version,
		})
		response.DeletedFiles += result.DeletedFiles
		if deleteErr != nil {
			return response, deleteErr
		}
		if !result.MoreWork {
			return response, nil
		}
	}
}

// NextObjectDeleteVersion selects one physical Stripe Version and returns only
// the drives containing that Version. Non-zero StripeIDs are selected first;
// Stripe 0 is retained until the other Stripe data is gone, and its older
// Versions are selected before the latest one.
func (d *Distribution) NextObjectDeleteVersion(request NextObjectDeleteVersionRequest) (response NextObjectDeleteVersionResponse, err error) {
	ctx := request.Context
	if ctx == nil {
		ctx = context.Background()
	}
	if err = ctx.Err(); err != nil {
		return response, err
	}

	d.mapMu.RLock()
	var selected versionIDKey
	hasSelected := false
	hasNonZeroStripe := false
	considerVersion := func(key versionIDKey) {
		if key.stripeID != 0 {
			if !hasNonZeroStripe {
				selected = key
				hasSelected = true
				hasNonZeroStripe = true
			}
			return
		}
		if !hasNonZeroStripe && (!hasSelected || key.version < selected.version) {
			selected = key
			hasSelected = true
		}
	}
	for key := range d.versionKeysByObject[request.ObjectID] {
		version := d.versions[key.stripeIDKey][key.version]
		if version != nil && len(version.chunks) != 0 {
			considerVersion(key)
			if hasNonZeroStripe {
				break
			}
		}
	}
	if !hasNonZeroStripe {
		for _, location := range d.orphans[request.ObjectID] {
			considerVersion(versionIDKey{
				stripeIDKey: stripeIDKey{objectID: request.ObjectID, stripeID: location.key.StripeID},
				version:     location.key.StripeVersion,
			})
			if hasNonZeroStripe {
				break
			}
		}
	}
	if !hasNonZeroStripe {
		for stripeID, stripe := range d.objects[request.ObjectID] {
			if stripe != nil && len(stripe.chunks) != 0 {
				considerVersion(versionIDKey{stripeIDKey: stripeIDKey{objectID: request.ObjectID, stripeID: stripeID}, version: stripe.version})
				if hasNonZeroStripe {
					break
				}
			}
		}
	}
	if !hasSelected {
		d.mapMu.RUnlock()
		return response, nil
	}
	locations := d.objectDeleteVersionLocationsLocked(selected)
	d.mapMu.RUnlock()

	indexes := make(map[int]struct{}, len(locations))
	for _, item := range locations {
		if item.location.ioIndex < 0 || item.location.ioIndex >= len(d.ios) {
			return response, fmt.Errorf("invalid I/O index %d for Object %s", item.location.ioIndex, request.ObjectID.String())
		}
		indexes[item.location.ioIndex] = struct{}{}
	}
	for index := range indexes {
		response.IOIndexes = append(response.IOIndexes, index)
	}
	sort.Ints(response.IOIndexes)
	response.StripeID = selected.stripeID
	response.Version = selected.version
	response.Exists = true
	return response, nil
}

// DeleteObjectVersion removes every physical file in exactly one Stripe Version.
// The matching Version lock is held across those file deletions and index updates.
func (d *Distribution) DeleteObjectVersion(request DeleteObjectVersionRequest) (response DeleteObjectResponse, err error) {
	started := time.Now()
	defer func() {
		logOperation(d, "DeleteObject", started, err,
			"object_id", request.ObjectID.String(), "stripe_id", request.StripeID,
			"version", request.Version, "deleted_files", response.DeletedFiles)
	}()
	return d.deleteObjectVersion(request)
}

func (d *Distribution) deleteObjectVersion(request DeleteObjectVersionRequest) (response DeleteObjectResponse, err error) {
	ctx := request.Context
	if ctx == nil {
		ctx = context.Background()
	}
	if err = ctx.Err(); err != nil {
		return response, err
	}
	selected := versionIDKey{
		stripeIDKey: stripeIDKey{objectID: request.ObjectID, stripeID: request.StripeID},
		version:     request.Version,
	}
	d.mapMu.RLock()
	locations := d.objectDeleteVersionLocationsLocked(selected)
	d.mapMu.RUnlock()
	work := make([]objectDeleteLocation, 0, len(locations))
	for _, item := range locations {
		if item.location.ioIndex < 0 || item.location.ioIndex >= len(d.ios) {
			return response, fmt.Errorf("invalid I/O index %d for Object %s", item.location.ioIndex, request.ObjectID.String())
		}
		work = append(work, item)
	}
	sort.Slice(work, func(i, j int) bool {
		a, b := work[i], work[j]
		ka, kb := a.location.key, b.location.key
		if a.current != b.current {
			return !a.current
		}
		if ka.LayoutID.Index != kb.LayoutID.Index {
			return ka.LayoutID.Index > kb.LayoutID.Index
		}
		if ka.LayoutID.Role != kb.LayoutID.Role {
			return ka.LayoutID.Role > kb.LayoutID.Role
		}
		return a.location.ioIndex < b.location.ioIndex
	})
	response.DeletedFiles, err = d.deleteObjectPhysicalData(ctx, request.ObjectID, work, []versionIDKey{selected})
	if err != nil {
		return response, err
	}
	response.MoreWork = d.hasObjectDeleteLocations(request.ObjectID)
	if !response.MoreWork {
		d.finalizeDeletedObject(request.ObjectID)
	}
	return response, nil
}

// objectDeleteVersionLocationsLocked snapshots only one Version's locations.
// The caller holds mapMu for reading or writing.
func (d *Distribution) objectDeleteVersionLocationsLocked(versionKey versionIDKey) []objectDeleteLocation {
	locations := make(map[objectDeleteFileKey]objectDeleteLocation)
	addLocation := func(location chunkLocation, current bool) {
		identity := objectDeleteFileKey{ioIndex: location.ioIndex, key: location.key}
		if existing, exists := locations[identity]; exists {
			existing.current = existing.current || current
			locations[identity] = existing
			return
		}
		locations[identity] = objectDeleteLocation{location: location, current: current}
	}
	if version := d.versions[versionKey.stripeIDKey][versionKey.version]; version != nil {
		for _, location := range version.chunks {
			addLocation(location, false)
		}
	}
	if stripe := d.objects[versionKey.objectID][versionKey.stripeID]; stripe != nil && stripe.version == versionKey.version {
		for _, location := range stripe.chunks {
			addLocation(location, true)
		}
	}
	for _, location := range d.orphans[versionKey.objectID] {
		if location.key.StripeID == versionKey.stripeID && location.key.StripeVersion == versionKey.version {
			addLocation(location, false)
		}
	}
	result := make([]objectDeleteLocation, 0, len(locations))
	for _, location := range locations {
		result = append(result, location)
	}
	return result
}
