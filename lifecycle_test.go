package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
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

const (
	echoProcedure   = "/api.v1.EchoService/Echo"
	streamProcedure = "/api.v1.EchoService/EchoStream"
)

// TestAScaffoldedServiceServesEveryProtocolBehindTheHop is the agent end to
// end, with nothing stood in: Create scaffolds the service, Sync generates its
// stubs through the proto companion, Init syncs it with a real uv, Start serves
// it with Hypercorn on both endpoints and answers STARTED once it does — and
// then a Connect caller and a native gRPC caller (grpc-go) are each served when
// the hop stamped the call, and refused as unauthenticated, in their own
// protocol, when it did not. The scaffold's own pytest suite runs in between.
func TestAScaffoldedServiceServesEveryProtocolBehindTheHop(t *testing.T) {
	needsDockerAndUV(t)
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
	for _, generated := range generatedStubs(filepath.Join(root, generatedDir)) {
		require.FileExists(t, generated)
	}
	// A partial checkout or a cleanup can delete the stubs while the proto, and
	// so its hash, stays: Sync must still put them back rather than report a
	// cache hit.
	require.NoError(t, os.RemoveAll(filepath.Join(root, generatedDir)))
	synced, err = builder.Sync(ctx, &builderv1.SyncRequest{})
	require.NoError(t, err)
	require.NotEqual(t, builderv1.SyncStatus_ERROR, synced.GetState().GetState(), synced.GetState().GetMessage())
	for _, generated := range generatedStubs(filepath.Join(root, generatedDir)) {
		require.FileExists(t, generated, "Sync reported success with the stubs deleted")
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
	// And it is lint- and format-clean as scaffolded, with the project's own ruff.
	for _, args := range [][]string{{"run", "ruff", "check", "src", "tests"}, {"run", "ruff", "format", "--check", "src", "tests"}} {
		ruff := exec.Command("uv", args...)
		ruff.Dir = filepath.Join(root, "code")
		out, err := ruff.CombinedOutput()
		require.NoError(t, err, "uv %s:\n%s", strings.Join(args, " "), out)
	}
	// Import order must not depend on the stubs being on disk: ruff classifies
	// an import by what it finds, and a checkout without src/gen/ is linted too.
	require.NoError(t, os.RemoveAll(filepath.Join(root, generatedDir)))
	bare := exec.Command("uv", "run", "ruff", "check", "src", "tests")
	bare.Dir = filepath.Join(root, "code")
	out, err = bare.CombinedOutput()
	require.NoError(t, err, "the scaffold is not lint-clean without its stubs:\n%s", out)
	resynced, err := builder.Sync(ctx, &builderv1.SyncRequest{})
	require.NoError(t, err)
	require.NotEqual(t, builderv1.SyncStatus_ERROR, resynced.GetState().GetState(), resynced.GetState().GetMessage())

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

	for _, port := range []uint16{grpcPort, connectPort} {
		// Native gRPC (HTTP/2 cleartext), from grpc-go: what a Go service of
		// the workspace dials. Refused as gRPC requires: grpc-status 16 in the
		// trailers.
		conn, err := grpc.NewClient(fmt.Sprintf("127.0.0.1:%d", port), grpc.WithTransportCredentials(insecure.NewCredentials()))
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })
		stamped := metadata.MD{}
		for key, values := range authority.stamp(t, echoProcedure) {
			stamped.Append(strings.ToLower(key), values...)
		}
		message, owner, err := grpcEcho(metadata.NewOutgoingContext(ctx, stamped), conn, "over grpc")
		require.NoError(t, err, "port %d", port)
		require.Equal(t, "over grpc", message)
		require.NotEmpty(t, owner)

		_, _, err = grpcEcho(ctx, conn, "unstamped")
		require.Equal(t, codes.Unauthenticated, status.Code(err), "port %d: %v", port, err)

		// gRPC-Web over HTTP/1.1, as a browser sends it: the status is read
		// from a trailers-only response or the body's trailer frame.
		grpcStatus, message := grpcWebEcho(t, client, port, authority.stamp(t, echoProcedure))
		require.Equal(t, "0", grpcStatus, "port %d", port)
		require.Equal(t, "over grpc-web", message)
		grpcStatus, _ = grpcWebEcho(t, client, port, nil)
		require.Equal(t, "16", grpcStatus, "port %d: an unstamped gRPC-Web call is not refused as unauthenticated", port)

		// Connect server streaming: messages, then the end-of-stream envelope,
		// which is where a refusal is carried.
		messages, end := connectStream(t, client, port, authority.stamp(t, streamProcedure))
		require.Equal(t, []string{"streamed", "streamed"}, messages, "port %d", port)
		require.Empty(t, end, "port %d: an admitted stream ended in an error", port)
		messages, end = connectStream(t, client, port, nil)
		require.Empty(t, messages)
		require.Equal(t, "unauthenticated", end, "port %d", port)
	}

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

// envelope frames one message as gRPC-Web and Connect streaming both do: a
// flags byte, the length, the payload.
func envelope(flags byte, payload []byte) []byte {
	frame := []byte{flags, 0, 0, 0, 0}
	binary.BigEndian.PutUint32(frame[1:], uint32(len(payload)))
	return append(frame, payload...)
}

// frames splits a body into its envelopes.
func frames(t *testing.T, body []byte) (flags []byte, payloads [][]byte) {
	t.Helper()
	for len(body) > 0 {
		require.GreaterOrEqual(t, len(body), 5, "a truncated envelope")
		size := int(binary.BigEndian.Uint32(body[1:5]))
		require.GreaterOrEqual(t, len(body), 5+size, "a truncated envelope")
		flags = append(flags, body[0])
		payloads = append(payloads, body[5:5+size])
		body = body[5+size:]
	}
	return flags, payloads
}

func post(t *testing.T, client *http.Client, port uint16, procedure, contentType string, stamp http.Header, body []byte) *http.Response {
	t.Helper()
	request, err := http.NewRequest(http.MethodPost, fmt.Sprintf("http://127.0.0.1:%d%s", port, procedure), bytes.NewReader(body))
	require.NoError(t, err)
	if stamp != nil {
		request.Header = stamp
	}
	request.Header.Set("Content-Type", contentType)
	response, err := client.Do(request)
	require.NoError(t, err)
	t.Cleanup(func() { _ = response.Body.Close() })
	return response
}

// grpcWebEcho is one gRPC-Web unary call to Echo. It returns the grpc-status
// the call ended with — from the headers of a trailers-only response, else
// from the body's trailer frame — and the answer's message.
func grpcWebEcho(t *testing.T, client *http.Client, port uint16, stamp http.Header) (string, string) {
	t.Helper()
	request := protowire.AppendString(protowire.AppendTag(nil, 1, protowire.BytesType), "over grpc-web")
	response := post(t, client, port, echoProcedure, "application/grpc-web+proto", stamp, envelope(0, request))
	require.Equal(t, http.StatusOK, response.StatusCode)
	body, err := io.ReadAll(response.Body)
	require.NoError(t, err)
	if code := response.Header.Get("Grpc-Status"); code != "" {
		return code, ""
	}
	flags, payloads := frames(t, body)
	var message, code string
	for i, payload := range payloads {
		if flags[i]&0x80 == 0 {
			number, _, n := protowire.ConsumeTag(payload)
			require.Positive(t, n)
			if number == 1 {
				value, _ := protowire.ConsumeString(payload[n:])
				message = value
			}
			continue
		}
		for _, line := range strings.Split(string(payload), "\r\n") {
			if name, value, found := strings.Cut(line, ":"); found && strings.EqualFold(strings.TrimSpace(name), "grpc-status") {
				code = strings.TrimSpace(value)
			}
		}
	}
	require.NotEmpty(t, code, "the gRPC-Web response carried no status")
	return code, message
}

// connectStream is one Connect server-streaming call to EchoStream over JSON.
// It returns the streamed messages and the code of the error the
// end-of-stream envelope carries ("" when it carries none).
func connectStream(t *testing.T, client *http.Client, port uint16, stamp http.Header) ([]string, string) {
	t.Helper()
	response := post(t, client, port, streamProcedure, "application/connect+json", stamp,
		envelope(0, []byte(`{"message":"streamed","repeat":2}`)))
	require.Equal(t, http.StatusOK, response.StatusCode, "a Connect stream answers 200 and reports errors in its end envelope")
	body, err := io.ReadAll(response.Body)
	require.NoError(t, err)
	flags, payloads := frames(t, body)
	require.NotEmpty(t, flags)
	require.Equal(t, byte(0x02), flags[len(flags)-1]&0x02, "the stream did not end with an end-of-stream envelope")
	var messages []string
	for _, payload := range payloads[:len(payloads)-1] {
		var message map[string]string
		require.NoError(t, json.Unmarshal(payload, &message))
		messages = append(messages, message["message"])
	}
	var end struct {
		Error *struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	require.NoError(t, json.Unmarshal(payloads[len(payloads)-1], &end))
	if end.Error == nil {
		return messages, ""
	}
	return messages, end.Error.Code
}
