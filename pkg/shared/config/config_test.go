package config

import "testing"

// [SharedConfigDefaultPlacement]
func TestDefaultPlacementMatchesSharedDefaults(t *testing.T) {
	got := DefaultPlacement()
	want := Placement{
		DiskCount:    DefaultDiskCount,
		DataChunks:   DefaultDataChunks,
		ParityChunks: DefaultParityChunks,
		MaxChunkSize: DefaultChunkSize,
	}
	if got != want {
		t.Fatalf("DefaultPlacement() = %+v, want %+v", got, want)
	}
}

// [SharedConfigDefaultPlacement]
func TestDefaultPlacementSupportsConcurrentCalls(t *testing.T) {
	const callers = 32
	results := make(chan Placement, callers)
	for range callers {
		go func() { results <- DefaultPlacement() }()
	}
	want := DefaultPlacement()
	for range callers {
		if got := <-results; got != want {
			t.Fatalf("concurrent DefaultPlacement() = %+v, want %+v", got, want)
		}
	}
}
