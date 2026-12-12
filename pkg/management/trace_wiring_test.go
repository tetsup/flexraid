package management

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/tetsup/flexraid/pkg/distribution"
	physicalio "github.com/tetsup/flexraid/pkg/io"
	"github.com/tetsup/flexraid/pkg/orchestration"
)

func TestTraceRecorderPropagatesToLayersPublishedDuringInitialization(t *testing.T) {
	ctx := context.Background()
	ioLayers := make([]*physicalio.IO, 4)
	disks := make([]DriveConfig, len(ioLayers))
	for index := range ioLayers {
		root := t.TempDir()
		ioLayers[index] = physicalio.New(physicalio.NewRequest{Root: root}).Layer
		disks[index] = DriveConfig{Root: root, Mountpoint: t.TempDir(), WWN: fmt.Sprintf("wwn-trace-test-%d", index)}
	}

	distributed, err := distribution.New(distribution.NewRequest{Context: ctx, IOs: ioLayers})
	if err != nil {
		t.Fatal(err)
	}
	root, err := orchestration.CreateRoot(orchestration.CreateRootRequest{
		Context: ctx, Distribution: distributed.Layer, Mode: 0755,
	})
	if err != nil {
		t.Fatal(err)
	}

	layer, err := New(NewRequest{
		Config:         Config{Disks: disks},
		Initialization: InitializationTaskFunc(func(context.Context) (bool, error) { return true, nil }),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := layer.SetIOs(ioLayers); err != nil {
		t.Fatal(err)
	}
	if err := layer.SetDistribution(distributed.Layer); err != nil {
		t.Fatal(err)
	}
	if err := layer.SetOrchestration(root.Layer); err != nil {
		t.Fatal(err)
	}
	if err := layer.Start(); err != nil {
		t.Fatal(err)
	}
	readyCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := layer.WaitReady(readyCtx); err != nil {
		t.Fatal(err)
	}
	if _, err := layer.StartTrace(StartTraceRequest{Context: ctx}); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := layer.Stop(readyCtx); err != nil {
			t.Errorf("stop Management: %v", err)
		}
	}()

	if _, err := distributed.Layer.ListObjects(distribution.ListObjectsRequest{Context: ctx}); err != nil {
		t.Fatal(err)
	}
	if _, err := root.Layer.GetAttrLocked(orchestration.GetAttrRequest{Context: ctx, ObjectID: root.RootID}); err != nil {
		t.Fatal(err)
	}
	if _, err := ioLayers[0].ListChunks(physicalio.ListChunksRequest{
		Context: ctx, Callback: func(physicalio.ScanEntry) error { return nil },
	}); err != nil {
		t.Fatal(err)
	}

	spans := layer.trace.snapshot().Spans
	found := map[string]bool{}
	for _, span := range spans {
		found[span.Operation] = true
	}
	for _, operation := range []string{"Distribution.ListObjects", "Orchestration.GetAttr", "IO.ListChunks"} {
		if !found[operation] {
			t.Errorf("trace missing %q; recorded spans: %+v", operation, spans)
		}
	}
}
