package distribution

import (
	"context"
	"errors"
	"testing"
)

func TestGetStripeInfoCanRequireExactVersionWithoutFallback(t *testing.T) {
	ctx := context.Background()
	created, err := New(NewRequest{IOs: makeIOs(t, 2)})
	if err != nil {
		t.Fatal(err)
	}
	request := WriteStripeRequest{
		Context: ctx, ObjectID: testObjectID(), StripeID: 0,
		ChunkSize: 32, Layout: Layout{Type: LayoutMirror, NumChunks: 2},
		IOIndexes: []int{0, 1}, Data: []byte("version one"),
	}
	first, err := created.Layer.writeStripe(request)
	if err != nil {
		t.Fatal(err)
	}
	request.Data = []byte("version two")
	second, err := created.Layer.writeStripe(request)
	if err != nil {
		t.Fatal(err)
	}
	selected, err := created.Layer.GetStripeInfo(GetStripeInfoRequest{Context: ctx, ObjectID: testObjectID(), StripeID: 0})
	if err != nil {
		t.Fatal(err)
	}
	if selected.Version != second.Version {
		t.Fatalf("selected Version = %d, want %d", selected.Version, second.Version)
	}
	exact, err := created.Layer.GetStripeInfo(GetStripeInfoRequest{
		Context: ctx, ObjectID: testObjectID(), StripeID: 0, Version: first.Version,
	})
	if err != nil {
		t.Fatal(err)
	}
	if exact.Version != first.Version {
		t.Fatalf("exact Version = %d, want %d", exact.Version, first.Version)
	}
	if _, err := created.Layer.GetStripeInfo(GetStripeInfoRequest{
		Context: ctx, ObjectID: testObjectID(), StripeID: 0, Version: second.Version + 1,
	}); !errors.Is(err, ErrStripeNotFound) {
		t.Fatalf("missing exact Version error = %v, want ErrStripeNotFound", err)
	}
}

func TestGetStripeInfoExactVersionDoesNotExposeUncommittedStripeVersion(t *testing.T) {
	ctx := context.Background()
	created, err := New(NewRequest{IOs: makeIOs(t, 2)})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := created.Layer.writeStripe(WriteStripeRequest{
		Context: ctx, ObjectID: testObjectID(), StripeID: 0,
		ChunkSize: 32, Layout: Layout{Type: LayoutMirror, NumChunks: 2},
		IOIndexes: []int{0, 1}, Data: []byte("committed header"),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := created.Layer.writeStripe(WriteStripeRequest{
		Context: ctx, ObjectID: testObjectID(), StripeID: 7, Version: 2,
		ChunkSize: 32, Layout: Layout{Type: LayoutMirror, NumChunks: 2},
		IOIndexes: []int{0, 1}, Data: []byte("uncommitted flag"),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := created.Layer.GetStripeInfo(GetStripeInfoRequest{
		Context: ctx, ObjectID: testObjectID(), StripeID: 7, Version: 2,
	}); !errors.Is(err, ErrStripeNotFound) {
		t.Fatalf("uncommitted exact Version error = %v, want ErrStripeNotFound", err)
	}
}
