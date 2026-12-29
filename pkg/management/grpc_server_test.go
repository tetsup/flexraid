package management

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/structpb"
)

func TestWorkerGRPCServerRemainsAvailableAcrossLifecyclePhases(t *testing.T) {
	socketPath := filepath.Join(t.TempDir(), "worker.sock")
	initializationGate := make(chan struct{})
	layer, err := New(NewRequest{
		Config: Config{
			Disks:          []DriveConfig{{Root: t.TempDir(), Mountpoint: t.TempDir(), WWN: "wwn-grpc-test"}},
			GRPCSocketPath: socketPath,
		},
		Initialization: InitializationTaskFunc(func(ctx context.Context) (bool, error) {
			select {
			case <-initializationGate:
				return true, nil
			case <-ctx.Done():
				return false, ctx.Err()
			}
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := layer.Start(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	connection, err := grpc.NewClient(
		"passthrough:///worker",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", socketPath)
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()

	response := new(structpb.Struct)
	if err := connection.Invoke(ctx, "/flexraid.worker.v1.WorkerService/GetStatus", &emptypb.Empty{}, response); err != nil {
		t.Fatalf("GetStatus RPC: %v", err)
	}
	if len(response.Fields) != 1 || response.Fields["Lifecycle"].GetNumberValue() != float64(LifecycleInitializing) {
		t.Fatalf("initial GetStatus must expose only Lifecycle: %v", response)
	}

	for _, method := range []string{"GetDetailedStatus", "Inspect", "GetRuntimeMetrics", "EvictCleanStripeCache", "StartTrace", "GetTrace"} {
		if err := connection.Invoke(ctx, "/flexraid.worker.v1.WorkerService/"+method, &emptypb.Empty{}, new(structpb.Struct)); status.Code(err) != codes.FailedPrecondition {
			t.Errorf("%s during initialization error = %v, want FailedPrecondition", method, err)
		}
	}

	close(initializationGate)
	if err := layer.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	response = new(structpb.Struct)
	if err := connection.Invoke(ctx, "/flexraid.worker.v1.WorkerService/GetStatus", &emptypb.Empty{}, response); err != nil {
		t.Fatalf("GetStatus RPC in Ready: %v", err)
	}
	if got := response.Fields["Lifecycle"].GetNumberValue(); got != float64(LifecycleReady) {
		t.Fatalf("ready lifecycle phase = %v, want %d", got, LifecycleReady)
	}

	runtimeResponse := new(structpb.Struct)
	if err := connection.Invoke(ctx, "/flexraid.worker.v1.WorkerService/GetRuntimeMetrics", &emptypb.Empty{}, runtimeResponse); err != nil {
		t.Fatalf("GetRuntimeMetrics RPC: %v", err)
	}
	if runtimeResponse.Fields["/gc/heap/live:bytes"] == nil {
		t.Fatalf("Go runtime metrics do not include live heap size: %v", runtimeResponse)
	}

	traceResponse := new(structpb.Struct)
	if err := connection.Invoke(ctx, "/flexraid.worker.v1.WorkerService/StartTrace", &emptypb.Empty{}, traceResponse); err != nil {
		t.Fatalf("StartTrace RPC: %v", err)
	}
	for range 3 {
		layer.trace.Record("Create", time.Now(), nil)
	}
	traceRequest, err := structpb.NewStruct(map[string]any{"offset": float64(0), "limit": float64(2)})
	if err != nil {
		t.Fatal(err)
	}
	traceResponse = new(structpb.Struct)
	if err := connection.Invoke(ctx, "/flexraid.worker.v1.WorkerService/GetTrace", traceRequest, traceResponse); err != nil {
		t.Fatalf("GetTrace RPC first page: %v", err)
	}
	traceValue := traceResponse.Fields["Trace"].GetStructValue()
	if !traceValue.Fields["enabled"].GetBoolValue() {
		t.Fatalf("trace was not enabled: %v", traceResponse)
	}
	if got := len(traceValue.Fields["spans"].GetListValue().Values); got != 2 {
		t.Fatalf("first trace page contains %d spans, want 2", got)
	}
	if got := traceResponse.Fields["TotalSpans"].GetNumberValue(); got != 3 {
		t.Fatalf("trace total = %v, want 3", got)
	}
	traceRequest, err = structpb.NewStruct(map[string]any{"offset": float64(2), "limit": float64(2)})
	if err != nil {
		t.Fatal(err)
	}
	traceResponse = new(structpb.Struct)
	if err := connection.Invoke(ctx, "/flexraid.worker.v1.WorkerService/GetTrace", traceRequest, traceResponse); err != nil {
		t.Fatalf("GetTrace RPC second page: %v", err)
	}
	if got := len(traceResponse.Fields["Trace"].GetStructValue().Fields["spans"].GetListValue().Values); got != 1 {
		t.Fatalf("second trace page contains %d spans, want 1", got)
	}
	if err := connection.Invoke(ctx, "/flexraid.worker.v1.WorkerService/StopTrace", &emptypb.Empty{}, new(structpb.Struct)); err != nil {
		t.Fatalf("StopTrace RPC: %v", err)
	}
	traceResponse = new(structpb.Struct)
	if err := connection.Invoke(ctx, "/flexraid.worker.v1.WorkerService/GetTrace", &structpb.Struct{}, traceResponse); err != nil {
		t.Fatalf("GetTrace RPC after stop: %v", err)
	}
	if traceResponse.Fields["Trace"].GetStructValue().Fields["enabled"].GetBoolValue() {
		t.Fatalf("trace remained enabled after stop: %v", traceResponse)
	}

	permissionRequest, err := structpb.NewStruct(map[string]any{"wwn": "wwn-grpc-test", "allowed": true})
	if err != nil {
		t.Fatal(err)
	}
	permissionResponse := new(structpb.Struct)
	if err := connection.Invoke(ctx, "/flexraid.worker.v1.WorkerService/SetDriveDeprecatedVersionDeletionPermission", permissionRequest, permissionResponse); err != nil {
		t.Fatalf("SetDriveDeprecatedVersionDeletionPermission RPC: %v", err)
	}
	getPermissionRequest, err := structpb.NewStruct(map[string]any{"wwn": "wwn-grpc-test"})
	if err != nil {
		t.Fatal(err)
	}
	permissionResponse = new(structpb.Struct)
	if err := connection.Invoke(ctx, "/flexraid.worker.v1.WorkerService/GetDriveCleanupPermissions", getPermissionRequest, permissionResponse); err != nil {
		t.Fatalf("GetDriveCleanupPermissions RPC: %v", err)
	}
	permissions := permissionResponse.Fields["Permissions"].GetStructValue()
	if permissions == nil || !permissions.Fields["DeleteDeprecatedVersionsAllowed"].GetBoolValue() {
		t.Fatalf("cleanup permissions response = %v", permissionResponse)
	}

	if err := layer.Stop(ctx); err != nil {
		t.Fatalf("Management Stop: %v", err)
	}
	if _, err := os.Lstat(socketPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("Worker socket remains after Stop: %v", err)
	}
}

func TestWorkerGRPCEvictCleanStripeCache(t *testing.T) {
	socketPath := filepath.Join(t.TempDir(), "worker.sock")
	layer, _ := newPublicAPIContractManagementWithConfig(t, Config{GRPCSocketPath: socketPath})
	startReadyCacheTestManagement(t, layer)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	connection, err := grpc.NewClient("passthrough:///worker", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", socketPath)
	}))
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	response := new(structpb.Struct)
	if err := connection.Invoke(ctx, "/flexraid.worker.v1.WorkerService/EvictCleanStripeCache", &emptypb.Empty{}, response); err != nil {
		t.Fatalf("EvictCleanStripeCache RPC: %v", err)
	}
	if got := response.Fields["EvictedEntries"].GetNumberValue(); got != 0 {
		t.Fatalf("EvictedEntries = %v, want 0", got)
	}
}
