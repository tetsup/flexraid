package orchestration

import (
	"bytes"
	"errors"
	"testing"
	"time"

	"github.com/tetsup/flexraid/pkg/shared"
)

func sampleHeader() header {
	return header{
		FormatVersion: headerFormatVersion,
		ObjectID:      shared.ObjectID{0x12, 0x34, 0x56, 0x78, 0x9a, 0xbc, 0x4d, 0xef, 0x8a, 0xbc, 0x12, 0x34, 0x56, 0x78, 0x90, 0xab},
		ParentID:      ptrObjectID(shared.ObjectID{0x10, 0x20, 0x30, 0x40, 0x50, 0x60, 0x4a, 0x70, 0x80, 0x90, 0xa0, 0xb0, 0xc0, 0xd0, 0xe0, 0xf0}),
		Kind:          objectKindFile,
		Name:          "メディア.bin",
		Mode:          0644,
		UID:           1000,
		GID:           100,
		Size:          987654321,
		Atime:         time.Unix(1700000000, 123456789),
		Mtime:         time.Unix(1700000001, 234567890),
		Ctime:         time.Unix(1700000002, 345678901),
		Layout:        layout{Mode: layoutModeStripe, ChunkSize: 1 << 20, DataChunks: 4, ParityChunks: 1},
	}
}

func TestHeaderBinaryRoundTrip(t *testing.T) {
	want := sampleHeader()
	want.Deleted = true
	want.TargetID = ptrObjectID(shared.ObjectID{0x21, 0x43, 0x65, 0x87, 0x9a, 0xbc, 0x4d, 0xef, 0x8a, 0xbc, 0x12, 0x34, 0x56, 0x78, 0x90, 0xab})
	want.Kind = objectKindHardLink
	data, err := want.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	if len(data) != headerSize {
		t.Fatalf("got %d want %d", len(data), headerSize)
	}
	var got header
	if err := got.UnmarshalBinary(data); err != nil {
		t.Fatal(err)
	}
	if got.Deleted != want.Deleted || got.ObjectID != want.ObjectID || !equalOptionalObjectID(got.ParentID, want.ParentID) ||
		!equalOptionalObjectID(got.TargetID, want.TargetID) || got.FormatVersion != want.FormatVersion ||
		got.Kind != want.Kind || got.Name != want.Name || got.Mode != want.Mode || got.UID != want.UID ||
		got.GID != want.GID || got.Size != want.Size ||
		!got.Atime.Equal(want.Atime) || !got.Mtime.Equal(want.Mtime) || !got.Ctime.Equal(want.Ctime) || got.Layout != want.Layout {
		t.Fatalf("got %#v want %#v", got, want)
	}
}

func TestHeaderMarshalUsesVersionZero(t *testing.T) {
	h := sampleHeader()
	h.FormatVersion = 0
	b, err := h.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	var got header
	if err := got.UnmarshalBinary(b); err != nil {
		t.Fatal(err)
	}
	if got.FormatVersion != headerFormatVersion {
		t.Fatal(got.FormatVersion)
	}
}

func TestHeaderMarshalValidation(t *testing.T) {
	tests := []struct {
		name   string
		change func(*header)
		want   error
	}{
		{"unsupported version", func(h *header) { h.FormatVersion = 1 }, errUnsupportedFormat},
		{"long name", func(h *header) { h.Name = string(bytes.Repeat([]byte("x"), maxNameSize+1)) }, errNameTooLong},
		{"invalid utf8", func(h *header) { h.Name = string([]byte{0xff}) }, errInvalidName},
		{"empty name", func(h *header) { h.Name = "" }, errInvalidName},
		{"dot name", func(h *header) { h.Name = "." }, errInvalidName},
		{"dot dot name", func(h *header) { h.Name = ".." }, errInvalidName},
		{"slash name", func(h *header) { h.Name = "bad/name" }, errInvalidName},
		{"NUL name", func(h *header) { h.Name = "bad\x00name" }, errInvalidName},
		{"root non-empty name", func(h *header) { h.Kind = objectKindDirectory; h.ParentID = nil; h.Name = "root" }, errInvalidName},
		{"unknown kind", func(h *header) { h.Kind = shared.ObjectKind(99) }, errInvalidHeader},
		{"file with target", func(h *header) {
			h.TargetID = ptrObjectID(shared.ObjectID{0x21, 0x43, 0x65, 0x87, 0x9a, 0xbc, 0x4d, 0xef, 0x8a, 0xbc, 0x12, 0x34, 0x56, 0x78, 0x90, 0xab})
		}, errInvalidHeader},
		{"hard link without target", func(h *header) { h.Kind = objectKindHardLink }, errInvalidHeader},
		{"hard link without parent", func(h *header) {
			h.Kind = objectKindHardLink
			h.TargetID = ptrObjectID(shared.ObjectID{0x21, 0x43, 0x65, 0x87, 0x9a, 0xbc, 0x4d, 0xef, 0x8a, 0xbc, 0x12, 0x34, 0x56, 0x78, 0x90, 0xab})
			h.ParentID = nil
		}, errInvalidHeader},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := sampleHeader()
			tt.change(&h)
			_, err := h.MarshalBinary()
			if !errors.Is(err, tt.want) {
				t.Fatalf("got %v want %v", err, tt.want)
			}
		})
	}
}

func TestHeaderUnmarshalDefersNameValidationToInitialization(t *testing.T) {
	data, err := sampleHeader().MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	const nameOffset = 2 + 1 + 16 + 1 + 16 + 1 + 1 + 16 + 2
	data[nameOffset] = 0xff
	var got header
	if err := got.UnmarshalBinary(data); err != nil {
		t.Fatalf("UnmarshalBinary rejected an individually corrupt Name: %v", err)
	}
	if err := validateName(got.Name, false); !errors.Is(err, errInvalidName) {
		t.Fatalf("validateName error = %v, want errInvalidName", err)
	}
}

func TestHeaderUnmarshalRejectsInvalidLengthAndPadding(t *testing.T) {
	var h header
	if err := h.UnmarshalBinary(make([]byte, headerSize-1)); !errors.Is(err, errInvalidHeader) {
		t.Fatalf("got %v", err)
	}
	b, err := sampleHeader().MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	namePaddingOffset := 2 + 1 + 16 + 1 + 16 + 1 + 1 + 16 + 2 + len([]byte("メディア.bin"))
	b[namePaddingOffset] = 1
	if err := h.UnmarshalBinary(b); !errors.Is(err, errInvalidHeader) {
		t.Fatalf("got %v", err)
	}
}

func TestHeaderUnmarshalRejectsInvalidUUIDv4(t *testing.T) {
	data, err := sampleHeader().MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	data[2+1+6] = (data[2+1+6] & 0x0f) | 0x10
	var got header
	if err := got.UnmarshalBinary(data); !errors.Is(err, errInvalidHeader) {
		t.Fatalf("got %v, want errInvalidHeader", err)
	}
}

func TestHeaderAllowsNullParentIDForRootAndDetachedFile(t *testing.T) {
	for _, kind := range []shared.ObjectKind{objectKindDirectory, objectKindFile} {
		t.Run(string(rune('0'+kind)), func(t *testing.T) {
			h := sampleHeader()
			h.Kind = kind
			h.ParentID = nil
			if kind == objectKindDirectory {
				h.Name = ""
			}
			data, err := h.MarshalBinary()
			if err != nil {
				t.Fatal(err)
			}
			var got header
			if err := got.UnmarshalBinary(data); err != nil {
				t.Fatal(err)
			}
			if got.ParentID != nil || got.Kind != kind {
				t.Fatalf("got ParentID %v, Kind %d", got.ParentID, got.Kind)
			}
		})
	}
}

func TestHeaderRejectsInvalidParentPresence(t *testing.T) {
	data, err := sampleHeader().MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	data[2+1+16] = 2
	var got header
	if err := got.UnmarshalBinary(data); !errors.Is(err, errInvalidHeader) {
		t.Fatalf("got %v, want errInvalidHeader", err)
	}
}

func TestHeaderRejectsInvalidTargetPresence(t *testing.T) {
	h := sampleHeader()
	h.Kind = objectKindHardLink
	h.TargetID = ptrObjectID(shared.ObjectID{0x21, 0x43, 0x65, 0x87, 0x9a, 0xbc, 0x4d, 0xef, 0x8a, 0xbc, 0x12, 0x34, 0x56, 0x78, 0x90, 0xab})
	data, err := h.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	targetPresenceOffset := 2 + 1 + 16 + 1 + 16 + 1
	data[targetPresenceOffset] = 2
	var got header
	if err := got.UnmarshalBinary(data); !errors.Is(err, errInvalidHeader) {
		t.Fatalf("got %v, want errInvalidHeader", err)
	}
}

func TestHeaderRejectsInvalidTargetUUID(t *testing.T) {
	h := sampleHeader()
	h.Kind = objectKindHardLink
	h.TargetID = ptrObjectID(shared.ObjectID{0x21, 0x43, 0x65, 0x87, 0x9a, 0xbc, 0x4d, 0xef, 0x8a, 0xbc, 0x12, 0x34, 0x56, 0x78, 0x90, 0xab})
	data, err := h.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	targetIDOffset := 2 + 1 + 16 + 1 + 16 + 1 + 1
	data[targetIDOffset+6] = (data[targetIDOffset+6] & 0x0f) | 0x10
	var got header
	if err := got.UnmarshalBinary(data); !errors.Is(err, errInvalidHeader) {
		t.Fatalf("got %v, want errInvalidHeader", err)
	}
}

func TestHeaderRejectsInvalidParentUUID(t *testing.T) {
	data, err := sampleHeader().MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	data[2+1+16+1+6] = (data[2+1+16+1+6] & 0x0f) | 0x10
	var got header
	if err := got.UnmarshalBinary(data); !errors.Is(err, errInvalidHeader) {
		t.Fatalf("got %v, want errInvalidHeader", err)
	}
}

func TestHeaderMarshalRejectsInvalidObjectID(t *testing.T) {
	h := sampleHeader()
	h.ObjectID = shared.ObjectID{}
	if _, err := h.MarshalBinary(); !errors.Is(err, errInvalidHeader) {
		t.Fatalf("got %v, want errInvalidHeader", err)
	}
}

func ptrObjectID(id shared.ObjectID) *shared.ObjectID {
	return &id
}

func equalOptionalObjectID(a, b *shared.ObjectID) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return *a == *b
}

func TestHeaderDeletedFlagRoundTrip(t *testing.T) {
	for _, deleted := range []bool{false, true} {
		h := sampleHeader()
		h.Deleted = deleted
		data, err := h.MarshalBinary()
		if err != nil {
			t.Fatal(err)
		}
		var got header
		if err := got.UnmarshalBinary(data); err != nil {
			t.Fatal(err)
		}
		if got.Deleted != deleted {
			t.Fatalf("got Deleted=%v want %v", got.Deleted, deleted)
		}
	}
}

func TestHeaderUnmarshalRejectsInvalidDeletedFlag(t *testing.T) {
	data, err := sampleHeader().MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	data[2] = 2
	var got header
	if err := got.UnmarshalBinary(data); !errors.Is(err, errInvalidHeader) {
		t.Fatalf("got %v, want errInvalidHeader", err)
	}
}

func TestHeaderAllowsParentedFile(t *testing.T) {
	h := sampleHeader()
	h.Kind = objectKindFile
	data, err := h.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	var got header
	if err := got.UnmarshalBinary(data); err != nil {
		t.Fatal(err)
	}
	if got.Kind != objectKindFile || !equalOptionalObjectID(got.ParentID, h.ParentID) || got.Name != h.Name {
		t.Fatalf("round trip = %+v, want parented File %+v", got, h)
	}
}
