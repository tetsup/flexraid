package distribution

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
)

func TestWriteChunksConcurrentlyRunsEveryChunkAtOnce(t *testing.T) {
	const count = 4
	requests := make([]chunkWriteRequest, count)
	for index := range requests {
		requests[index].chunk = chunkNo(index)
	}

	var active atomic.Int32
	var maximum atomic.Int32
	var completed atomic.Int32
	start := make(chan struct{})
	var started sync.WaitGroup
	started.Add(count)
	go func() {
		started.Wait()
		close(start)
	}()
	writes := writeChunksConcurrently(requests, func(request chunkWriteRequest) error {
		current := active.Add(1)
		for {
			previous := maximum.Load()
			if current <= previous || maximum.CompareAndSwap(previous, current) {
				break
			}
		}
		started.Done()
		<-start
		active.Add(-1)
		completed.Add(1)
		return nil
	})
	for index := range writes {
		if writes[index].err != nil {
			t.Fatalf("chunk %d failed: %v", index, writes[index].err)
		}
	}
	if got := maximum.Load(); got != count {
		t.Fatalf("maximum concurrent writes = %d, want %d", got, count)
	}
	if got := completed.Load(); got != count {
		t.Fatalf("completed writes = %d, want %d", got, count)
	}
}

func TestWriteChunksConcurrentlyWaitsForAllAndRetainsPerChunkErrors(t *testing.T) {
	requests := []chunkWriteRequest{{chunk: 0}, {chunk: 1}, {chunk: 2}}
	wantErr := errors.New("injected write failure")
	var completed atomic.Int32
	results := writeChunksConcurrently(requests, func(request chunkWriteRequest) error {
		defer completed.Add(1)
		if request.chunk == 1 {
			return wantErr
		}
		return nil
	})
	if got := completed.Load(); got != int32(len(requests)) {
		t.Fatalf("completed writes = %d, want %d", got, len(requests))
	}
	if results[0].err != nil || results[2].err != nil {
		t.Fatalf("successful chunk errors = [%v, %v], want nil", results[0].err, results[2].err)
	}
	if !errors.Is(results[1].err, wantErr) {
		t.Fatalf("failed chunk error = %v, want %v", results[1].err, wantErr)
	}
}
