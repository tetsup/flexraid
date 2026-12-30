package io

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/tetsup/flexraid/pkg/metrics"
)

const recentOperationLimit = 1000

func attachIOMetricsReducer(t *testing.T, layer *IO) *metrics.EventQueue {
	t.Helper()
	inventory := metrics.NewInventory()
	if err := inventory.Initialize(nil); err != nil {
		t.Fatal(err)
	}
	queue, err := metrics.NewEventQueue(inventory, nil)
	if err != nil {
		t.Fatal(err)
	}
	go queue.Run(context.Background())
	layer.SetMetricsPublisher(queue, "drive-test")
	t.Cleanup(func() {
		queue.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := queue.Wait(ctx); err != nil {
			t.Errorf("wait Metrics reducer: %v", err)
		}
	})
	return queue
}
func waitIOMetricsReducer(t *testing.T, queue *metrics.EventQueue) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := queue.WaitIdle(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestGetMetricsTracksOperationResultsAndUniqueReadErrors(t *testing.T) {
	layer := newTestLayer(t, t.TempDir())
	queue := attachIOMetricsReducer(t, layer)
	ctx := context.Background()
	key := testFileKey(0)

	if _, err := layer.Read(ReadRequest{Context: ctx, Key: key}); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("first Read error = %v", err)
	}
	if _, err := layer.Read(ReadRequest{Context: ctx, Key: key}); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("second Read error = %v", err)
	}
	if _, err := layer.Write(WriteRequest{Context: ctx, Key: key, Data: []byte("data")}); err != nil {
		t.Fatal(err)
	}
	if _, err := layer.Read(ReadRequest{Context: ctx, Key: key}); err != nil {
		t.Fatal(err)
	}

	waitIOMetricsReducer(t, queue)
	waitIOMetricsReducer(t, queue)
	metrics, err := layer.GetMetrics(GetMetricsRequest{Context: ctx})
	if err != nil {
		t.Fatal(err)
	}
	read := metrics.Operations[OperationRead]
	if read.SuccessCount != 1 || read.FailureCount != 2 {
		t.Fatalf("Read counters = %+v", read)
	}
	if read.ReadErrorCount != 2 || read.UniqueReadErrorFileCount != 1 {
		t.Fatalf("Read error counters = %+v", read)
	}
	if read.Recent.ProcessedCount != 3 || read.Recent.SuccessCount != 1 ||
		read.Recent.FailureCount != 2 || read.Recent.ReadErrorCount != 2 {
		t.Fatalf("recent Read counters = %+v", read.Recent)
	}
	write := metrics.Operations[OperationWrite]
	if write.SuccessCount != 1 || write.FailureCount != 0 {
		t.Fatalf("Write counters = %+v", write)
	}
}

func TestGetMetricsKeepsOnlyLatestThousandOperations(t *testing.T) {
	layer := newTestLayer(t, t.TempDir())
	queue := attachIOMetricsReducer(t, layer)
	ctx := context.Background()
	key := testFileKey(0)

	if _, err := layer.Read(ReadRequest{Context: ctx, Key: key}); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("initial Read error = %v", err)
	}
	if _, err := layer.Write(WriteRequest{Context: ctx, Key: key, Data: []byte("data")}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < recentOperationLimit; i++ {
		if _, err := layer.Read(ReadRequest{Context: ctx, Key: key}); err != nil {
			t.Fatalf("Read %d: %v", i, err)
		}
	}

	waitIOMetricsReducer(t, queue)
	metrics, err := layer.GetMetrics(GetMetricsRequest{Context: ctx})
	if err != nil {
		t.Fatal(err)
	}
	read := metrics.Operations[OperationRead]
	if read.SuccessCount != recentOperationLimit || read.FailureCount != 1 {
		t.Fatalf("cumulative Read counters = %+v", read)
	}
	if read.Recent.ProcessedCount != recentOperationLimit ||
		read.Recent.SuccessCount != recentOperationLimit ||
		read.Recent.FailureCount != 0 || read.Recent.ReadErrorCount != 0 {
		t.Fatalf("recent Read counters = %+v", read.Recent)
	}
	if read.UniqueReadErrorFileCount != 1 {
		t.Fatalf("unique read error files = %d, want 1", read.UniqueReadErrorFileCount)
	}
}

func TestListChunksMetricsCountReadErrorsByFile(t *testing.T) {
	root := t.TempDir()
	layer := newTestLayer(t, root)
	queue := attachIOMetricsReducer(t, layer)
	key := testFileKey(1)
	relative, err := key.Path()
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, filepath.FromSlash(relative))
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(root, "missing-target"), path); err != nil {
		t.Fatal(err)
	}

	var callbackErrors int
	response, err := layer.ListChunks(ListChunksRequest{
		Context: context.Background(),
		Callback: func(entry ScanEntry) error {
			if entry.Error != nil {
				callbackErrors++
			}
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if response.Entries != 1 || callbackErrors != 1 {
		t.Fatalf("response=%+v callbackErrors=%d", response, callbackErrors)
	}

	waitIOMetricsReducer(t, queue)
	metrics, err := layer.GetMetrics(GetMetricsRequest{Context: context.Background()})
	if err != nil {
		t.Fatal(err)
	}
	list := metrics.Operations[OperationListChunks]
	if list.SuccessCount != 1 || list.FailureCount != 0 ||
		list.ReadErrorCount != 1 || list.UniqueReadErrorFileCount != 1 {
		t.Fatalf("ListChunks counters = %+v", list)
	}
}

func TestGetMetricsReturnsIndependentSnapshots(t *testing.T) {
	layer := newTestLayer(t, t.TempDir())
	queue := attachIOMetricsReducer(t, layer)
	ctx := context.Background()
	key := testFileKey(0)
	if _, err := layer.Write(WriteRequest{Context: ctx, Key: key, Data: []byte("data")}); err != nil {
		t.Fatal(err)
	}

	waitIOMetricsReducer(t, queue)
	first, err := layer.GetMetrics(GetMetricsRequest{Context: ctx})
	if err != nil {
		t.Fatal(err)
	}
	first.Operations[OperationWrite] = OperationMetrics{FailureCount: 99}

	second, err := layer.GetMetrics(GetMetricsRequest{Context: ctx})
	if err != nil {
		t.Fatal(err)
	}
	if second.Operations[OperationWrite].SuccessCount != 1 ||
		second.Operations[OperationWrite].FailureCount != 0 {
		t.Fatalf("internal metrics changed through snapshot: %+v", second.Operations[OperationWrite])
	}
}

func TestGetMetricsRequiresReducerConnection(t *testing.T) {
	layer := newTestLayer(t, t.TempDir())
	if _, err := layer.GetMetrics(GetMetricsRequest{Context: context.Background()}); err == nil {
		t.Fatal("GetMetrics succeeded without the shared Metrics reducer")
	}
}

func TestGetMetricsRejectsNilContext(t *testing.T) {
	layer := newTestLayer(t, t.TempDir())
	if _, err := layer.GetMetrics(GetMetricsRequest{}); err == nil {
		t.Fatal("expected nil context error")
	}
}

func TestGetMetricsReadsSharedReducerPerDriveAndDeduplicatesFileKeys(t *testing.T) {
	layer := newTestLayer(t, t.TempDir())
	inventory := metrics.NewInventory()
	if err := inventory.Initialize(nil); err != nil {
		t.Fatal(err)
	}
	queue, err := metrics.NewEventQueue(inventory, nil)
	if err != nil {
		t.Fatal(err)
	}
	go queue.Run(context.Background())
	key := testFileKey(0)
	layer.SetMetricsPublisher(queue, "drive-a")
	ctx := context.Background()
	for i := 0; i < 2; i++ {
		if _, readErr := layer.Read(ReadRequest{Context: ctx, Key: key}); !errors.Is(readErr, os.ErrNotExist) {
			t.Fatalf("Read %d error = %v", i, readErr)
		}
	}
	waitCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	if err := queue.WaitIdle(waitCtx); err != nil {
		t.Fatal(err)
	}
	got, err := layer.GetMetrics(GetMetricsRequest{Context: ctx})
	if err != nil {
		t.Fatal(err)
	}
	read := got.Operations[OperationRead]
	if read.FailureCount != 2 || read.ReadErrorCount != 2 || read.UniqueReadErrorFileCount != 1 {
		t.Fatalf("reducer IO Read metrics: %+v", read)
	}
	queue.Close()
	if err := queue.Wait(waitCtx); err != nil {
		t.Fatal(err)
	}
}

func TestPublicOperationsReportNilContextAsOneFailure(t *testing.T) {
	layer := newTestLayer(t, t.TempDir())
	queue := attachIOMetricsReducer(t, layer)
	key := testFileKey(0)

	if _, err := layer.Read(ReadRequest{Key: key}); err == nil {
		t.Fatal("Read with nil context succeeded")
	}
	if _, err := layer.Write(WriteRequest{Key: key, Data: []byte("data")}); err == nil {
		t.Fatal("Write with nil context succeeded")
	}
	if _, err := layer.Delete(DeleteRequest{Key: key}); err == nil {
		t.Fatal("Delete with nil context succeeded")
	}
	if _, err := layer.ListChunks(ListChunksRequest{Callback: func(ScanEntry) error { return nil }}); err == nil {
		t.Fatal("ListChunks with nil context succeeded")
	}
	if _, err := layer.ScanHeaders(ScanHeadersRequest{Callback: func(ScanEntry) error { return nil }}); err == nil {
		t.Fatal("ScanHeaders with nil context succeeded")
	}
	if _, err := layer.Preserve(PreserveRequest{Key: key}); err == nil {
		t.Fatal("Preserve with nil context succeeded")
	}
	if _, err := layer.Sync(SyncRequest{Key: key}); err == nil {
		t.Fatal("Sync of missing file succeeded")
	}

	waitIOMetricsReducer(t, queue)
	got, err := layer.GetMetrics(GetMetricsRequest{Context: context.Background()})
	if err != nil {
		t.Fatal(err)
	}
	for _, operation := range metricOperations {
		value := got.Operations[operation]
		if value.SuccessCount != 0 || value.FailureCount != 1 || value.Recent.ProcessedCount != 1 || value.Recent.FailureCount != 1 {
			t.Errorf("%s nil-context metrics = %+v, want exactly one failure", operation, value)
		}
	}
}
