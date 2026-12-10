package distribution

import "github.com/tetsup/flexraid/pkg/storage"

// stripeChunks partitions the physical chunks belonging to one Stripe.
type stripeChunks struct {
	Current     []chunkLocation
	OldVersions []chunkLocation
	Abnormal    []chunkLocation
}

// classifyStripe classifies a complete in-memory Stripe snapshot. The caller
// must provide the selected latest recoverable version and its version map.
// A false result means that no trustworthy current version can be established;
// callers must hold every cleanup candidate for this Stripe.
func classifyStripe(
	versions map[storage.StripeVersion]*versionInfo,
	orphans []chunkLocation,
	current *stripeInfo,
	watermark storage.StripeVersion,
) (stripeChunks, bool) {
	var result stripeChunks
	if current == nil {
		return result, false
	}
	selected := versions[current.version]
	if selected == nil || selected.invalid || !selected.recoverable {
		return result, false
	}

	for versionNo, version := range versions {
		// Stripe 0 is the commit record. Versions above its watermark are
		// owned by WriteStart cleanup, never by the background cleanup worker.
		if versionNo > watermark {
			continue
		}
		for _, location := range version.chunks {
			switch {
			case versionNo < current.version:
				result.OldVersions = append(result.OldVersions, location)
			case versionNo > current.version:
				result.Abnormal = append(result.Abnormal, location)
			default:
				if version.invalid || !version.recoverable {
					result.Abnormal = append(result.Abnormal, location)
				} else {
					result.Current = append(result.Current, location)
				}
			}
		}
	}

	// Orphan entries have a usable FileKey but their contents or layout could
	// not be admitted into version.chunks. They are never current data.
	for _, location := range orphans {
		if location.key.StripeVersion > watermark {
			continue
		}
		switch {
		case location.key.StripeVersion < current.version:
			result.OldVersions = append(result.OldVersions, location)
		default:
			result.Abnormal = append(result.Abnormal, location)
		}
	}
	return result, true
}
