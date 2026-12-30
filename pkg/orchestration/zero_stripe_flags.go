package orchestration

import (
	"fmt"
	"math"

	cfg "github.com/tetsup/flexraid/pkg/shared/config"
	"github.com/tetsup/flexraid/pkg/storage"
)

const (
	inlineZeroStripeFlagBytes = 512
	inlineZeroStripeFirstID   = uint64(1)
	inlineZeroStripeLastID    = uint64(4096)
	extendedZeroStripeFirstID = inlineZeroStripeLastID + 1
)

func zeroStripeFlagFileID(h header) (storage.StripeID, uint64, error) {
	count, err := logicalStripeCount(h)
	if err != nil {
		return 0, 0, err
	}
	if count == 0 {
		return 0, 0, errInvalidHeader
	}
	if count > math.MaxInt64 {
		return 0, 0, fmt.Errorf("logical Stripe count exceeds reserved metadata namespace")
	}
	// Reserve the upper half of the StripeID namespace for Orchestration
	// metadata. Unlike maxStripeID+1, this ID cannot become a logical data
	// Stripe when the file grows in a later Version.
	return storage.StripeID(math.MaxInt64), count - 1, nil
}

func zeroStripeFlagGeometry(h header) (stripeGeometry, error) {
	flagID, _, err := zeroStripeFlagFileID(h)
	if err != nil {
		return stripeGeometry{}, err
	}
	// Reuse the normal data-Stripe layout and chunk geometry, but do not
	// derive a logical file offset for this reserved metadata Stripe ID.
	geometry, err := geometryFor(h, 1)
	if err != nil {
		return stripeGeometry{}, err
	}
	geometry.StripeID = flagID
	geometry.FileOffset = 0
	return geometry, nil
}

func extendedZeroStripeFlagLength(maxStripeID uint64) int {
	if maxStripeID < extendedZeroStripeFirstID {
		return 0
	}
	bits := maxStripeID - extendedZeroStripeFirstID + 1
	return int((bits + 7) / 8)
}

func encodeInlineZeroStripeFlags(data []byte, ranges []stripeRange) error {
	start := int(cfg.HeaderReservedSize) - inlineZeroStripeFlagBytes
	if len(data) < int(cfg.HeaderReservedSize) {
		return fmt.Errorf("Stripe 0 data is shorter than Header reserved area")
	}
	flags := data[start:int(cfg.HeaderReservedSize)]
	clear(flags)
	for _, item := range ranges {
		first := item.start
		if first < inlineZeroStripeFirstID {
			first = inlineZeroStripeFirstID
		}
		last := item.end
		if last > inlineZeroStripeLastID {
			last = inlineZeroStripeLastID
		}
		if first <= last {
			setZeroStripeFlagRange(flags, first-inlineZeroStripeFirstID, last-inlineZeroStripeFirstID)
		}
	}
	return nil
}

func hasExtendedZeroStripeFlags(ranges []stripeRange, maxStripeID uint64) bool {
	for _, item := range ranges {
		if item.start <= maxStripeID && item.end >= extendedZeroStripeFirstID {
			return true
		}
	}
	return false
}

func encodeExtendedZeroStripeFlags(ranges []stripeRange, maxStripeID uint64) []byte {
	flags := make([]byte, extendedZeroStripeFlagLength(maxStripeID))
	anySet := false
	for _, item := range ranges {
		first := item.start
		if first < extendedZeroStripeFirstID {
			first = extendedZeroStripeFirstID
		}
		last := item.end
		if last > maxStripeID {
			last = maxStripeID
		}
		if first > last {
			continue
		}
		setZeroStripeFlagRange(flags, first-extendedZeroStripeFirstID, last-extendedZeroStripeFirstID)
		anySet = true
	}
	if !anySet {
		return nil
	}
	return flags
}

func setZeroStripeFlagRange(flags []byte, firstBit, lastBit uint64) {
	firstByte := firstBit / 8
	lastByte := lastBit / 8
	firstOffset := firstBit % 8
	lastOffset := lastBit % 8
	if firstByte == lastByte {
		mask := byte((uint16(0xff) << firstOffset) & (uint16(0xff) >> (7 - lastOffset)))
		flags[firstByte] |= mask
		return
	}
	flags[firstByte] |= byte(0xff << firstOffset)
	for index := firstByte + 1; index < lastByte; index++ {
		flags[index] = 0xff
	}
	flags[lastByte] |= byte((uint16(1) << (lastOffset + 1)) - 1)
}

func decodeZeroStripeFlags(stripe0Data, extended []byte, maxStripeID uint64) ([]stripeRange, error) {
	start := int(cfg.HeaderReservedSize) - inlineZeroStripeFlagBytes
	if len(stripe0Data) < int(cfg.HeaderReservedSize) {
		stripe0Data = append(append([]byte(nil), stripe0Data...), make([]byte, int(cfg.HeaderReservedSize)-len(stripe0Data))...)
	}
	wantExtendedLength := extendedZeroStripeFlagLength(maxStripeID)
	if len(extended) != 0 && len(extended) != wantExtendedLength {
		return nil, fmt.Errorf("extended zero-Stripe flag length %d, want %d", len(extended), wantExtendedLength)
	}
	if len(extended) == 0 {
		extended = make([]byte, wantExtendedLength)
	}
	var ranges []stripeRange
	appendFlag := func(id uint64) {
		ranges = appendStripeRange(ranges, id)
	}
	for bit := uint64(0); bit < inlineZeroStripeLastID; bit++ {
		id := inlineZeroStripeFirstID + bit
		set := stripe0Data[start+int(bit/8)]&(1<<uint(bit%8)) != 0
		if set {
			if id > maxStripeID {
				return nil, fmt.Errorf("zero-Stripe flag %d exceeds logical Stripe range %d", id, maxStripeID)
			}
			appendFlag(id)
		}
	}
	for bit := uint64(0); bit < uint64(len(extended))*8; bit++ {
		id := extendedZeroStripeFirstID + bit
		set := extended[bit/8]&(1<<uint(bit%8)) != 0
		if set {
			if id > maxStripeID {
				return nil, fmt.Errorf("extended zero-Stripe flag %d exceeds logical Stripe range %d", id, maxStripeID)
			}
			appendFlag(id)
		}
	}
	return ranges, nil
}
