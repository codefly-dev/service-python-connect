package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	agentv1 "github.com/codefly-dev/core/generated/go/codefly/services/agent/v1"
	builderv1 "github.com/codefly-dev/core/generated/go/codefly/services/builder/v1"
	runtimev1 "github.com/codefly-dev/core/generated/go/codefly/services/runtime/v1"
	"github.com/codefly-dev/core/resources"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"
)

const echoProcedure = "/api.v1.EchoService/Echo"

// TestAScaffoldedServiceServesEveryProtocolBehindTheHop is the agent end to
// end, with nothing stood in: Create scaffolds the service, Sync generates its
// stubs through the proto companion, Init syncs it with a real uv, Start serves
// it with Hypercorn on both endpoints and answers STARTED once it does — and
// then a Connect caller and a native gRPC caller (grpc-go) are each served when
// the hop stamped the call, and refused as unauthenticated, in their own
// protocol, when it did not. The scaffold's own pytest suite runs in between.
func TestAScaffoldedServiceServesEveryProtocolBehindTheHop(t *testing.T) {
	if testing.Short() {
		t.Skip("generates through the proto companion and boots a service with uv")
	}
	if _, err := exec.LookPath("uv"); err != nil {
		t.Skip("uv is not installed: the scaffolded service cannot run")
	}
	if err := exec.Command("docker", "info").Run(); err != nil {
		t.Skipf("docker is not available, the proto companion cannot run: %v", err)
	}
	ctx := context.Background()
	created, root := createServiceForTest(t, map[string]*agentv1.Answer{
		HotReload:      confirmAnswer(false),
		PublicEndpoint: confirmAnswer(false),
	})
	identity, err := created.Identity.Proto()
	require.NoError(t, err)

	builder := NewBuilder(NewService())
	loaded, err := builder.Load(ctx, &builderv1.LoadRequest{Identity: identity})
	require.NoError(t, err)
	require.Equal(t, builderv1.LoadStatus_READY, loaded.GetState().GetState(), loaded.GetState().GetMessage())
	synced, err := builder.Sync(ctx, &builderv1.SyncRequest{})
	require.NoError(t, err)
	require.NotEqual(t, builderv1.SyncStatus_ERROR, synced.GetState().GetState(), synced.GetState().GetMessage())
	for _, generated := range []string{"api_pb2.py", "api_connect.py"} {
		require.FileExists(t, filepath.Join(root, generatedDir, generated))
	}

	runtime := NewRuntime(NewService())
	t.Cleanup(func() { _, _ = runtime.Destroy(context.Background(), &runtimev1.DestroyRequest{}) })
	loadedRuntime, err := runtime.Load(ctx, &runtimev1.LoadRequest{Identity: identity, Environment: localEnvironment(t), DisableCatch: true})
	require.NoError(t, err)
	require.NotEqual(t, runtimev1.LoadStatus_ERROR, loadedRuntime.GetStatus().GetState(), loadedRuntime.GetStatus().GetMessage())

	authority := serveHopAuthority(t)
	mappings, grpcPort, connectPort := proposedMappings(t, runtime.Connect.GRPCEndpoint, runtime.Connect.ConnectEndpoint)
	initialized, err := runtime.Init(ctx, &runtimev1.InitRequest{
		RuntimeContext: resources.NewRuntimeContextNative(), ProposedNetworkMappings: mappings,
		WorkspaceConfigurations: authority.configurations(),
	})
	require.NoError(t, err)
	require.Equal(t, runtimev1.InitStatus_READY, initialized.GetStatus().GetState(), initialized.GetStatus().GetMessage())

	// The scaffold's own suite passes against what Sync generated.
	pytest := exec.Command("uv", "run", "pytest", "-q")
	pytest.Dir = filepath.Join(root, "code")
	out, err := pytest.CombinedOutput()
	require.NoError(t, err, "the scaffold's tests fail:\n%s", out)

	started, err := runtime.Start(ctx, &runtimev1.StartRequest{})
	require.NoError(t, err)
	require.Equal(t, runtimev1.StartStatus_STARTED, started.GetStatus().GetState(), started.GetStatus().GetMessage())

	client := &http.Client{Timeout: 10 * time.Second}
	for _, port := range []uint16{connectPort, grpcPort} {
		// Connect's JSON protocol, the one curl speaks, on both ports.
		status, body := connectCall(t, client, port, authority.stamp(t, echoProcedure))
		require.Equal(t, http.StatusOK, status, "port %d: %s", port, body)
		var answer map[string]string
		require.NoError(t, json.Unmarshal(body, &answer))
		require.Equal(t, "hello", answer["message"])
		require.NotEmpty(t, answer["owner"], "the handler did not read who the call is for from the verified identity")

		status, body = connectCall(t, client, port, nil)
		require.Equal(t, http.StatusUnauthorized, status, "port %d: %s", port, body)
		var refusal map[string]string
		require.NoError(t, json.Unmarshal(body, &refusal))
		require.Equal(t, "unauthenticated", refusal["code"], "%s", body)
	}

	// Native gRPC (HTTP/2 cleartext) on the gRPC endpoint, from grpc-go: what a
	// Go service of the workspace dials.
	conn, err := grpc.NewClient(fmt.Sprintf("127.0.0.1:%d", grpcPort), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	stamped := metadata.MD{}
	for key, values := range authority.stamp(t, echoProcedure) {
		stamped.Append(strings.ToLower(key), values...)
	}
	message, owner, err := grpcEcho(metadata.NewOutgoingContext(ctx, stamped), conn, "over grpc")
	require.NoError(t, err)
	require.Equal(t, "over grpc", message)
	require.NotEmpty(t, owner)

	_, _, err = grpcEcho(ctx, conn, "unstamped")
	require.Equal(t, codes.Unauthenticated, status.Code(err), "%v", err)

	_, err = runtime.Stop(ctx, &runtimev1.StopRequest{})
	require.NoError(t, err)
}

// connectCall is one Connect unary call to Echo over JSON.
func connectCall(t *testing.T, client *http.Client, port uint16, stamp http.Header) (int, []byte) {
	t.Helper()
	request, err := http.NewRequest(http.MethodPost, fmt.Sprintf("http://127.0.0.1:%d%s", port, echoProcedure), strings.NewReader(`{"message":"hello"}`))
	require.NoError(t, err)
	if stamp != nil {
		request.Header = stamp
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := client.Do(request)
	require.NoError(t, err)
	defer func() { _ = response.Body.Close() }()
	body, err := io.ReadAll(response.Body)
	require.NoError(t, err)
	return response.StatusCode, body
}

// rawCodec hands grpc-go the wire bytes as they are, so the test needs no Go
// bindings of the service's proto: it encodes EchoRequest and decodes
// EchoResponse by their field numbers.
type rawCodec struct{}

func (rawCodec) Marshal(v any) ([]byte, error) { return *(v.(*[]byte)), nil }
func (rawCodec) Unmarshal(data []byte, v any) error {
	*(v.(*[]byte)) = append([]byte(nil), data...)
	return nil
}
func (rawCodec) Name() string { return "proto" }

// grpcEcho calls Echo with message and returns the answer's message and owner.
func grpcEcho(ctx context.Context, conn *grpc.ClientConn, message string) (string, string, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	request := protowire.AppendString(protowire.AppendTag(nil, 1, protowire.BytesType), message)
	var reply []byte
	if err := conn.Invoke(ctx, echoProcedure, &request, &reply, grpc.ForceCodec(rawCodec{})); err != nil {
		return "", "", err
	}
	fields := map[protowire.Number]string{}
	for len(reply) > 0 {
		number, kind, n := protowire.ConsumeTag(reply)
		if n < 0 || kind != protowire.BytesType {
			return "", "", fmt.Errorf("unexpected EchoResponse encoding")
		}
		reply = reply[n:]
		value, m := protowire.ConsumeString(reply)
		if m < 0 {
			return "", "", fmt.Errorf("unexpected EchoResponse encoding")
		}
		fields[number] = value
		reply = reply[m:]
	}
	return fields[1], fields[2], nil
}
