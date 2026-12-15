package main

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"path"
	"testing"
	"time"

	authorityv1 "github.com/codefly-dev/authority/libraries/authority-client/go/gen/host/authority/v1"
	"github.com/codefly-dev/authority/libraries/hop/go/hoptest"
	basev1 "github.com/codefly-dev/core/generated/go/codefly/base/v1"
	agentv1 "github.com/codefly-dev/core/generated/go/codefly/services/agent/v1"
	builderv1 "github.com/codefly-dev/core/generated/go/codefly/services/builder/v1"
	"github.com/codefly-dev/core/resources"
	"github.com/codefly-dev/core/shared"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

func confirmAnswer(value bool) *agentv1.Answer {
	return &agentv1.Answer{Value: &agentv1.Answer_Confirm{Confirm: &agentv1.ConfirmAnswer{Confirmed: value}}}
}

// createServiceForTest scaffolds a service under testdata/ (inside this
// repository, so the workspace path a container would mount is real) and
// returns the builder that created it and the service's root.
func createServiceForTest(t *testing.T, answers map[string]*agentv1.Answer) (*Builder, string) {
	t.Helper()
	// Create generates the stubs in the proto companion, so every test that
	// creates a service runs a container and claims its own recovery scope.
	ownTestContainers(t)
	ctx := context.Background()
	require.NoError(t, os.MkdirAll("testdata", 0o755))
	tmpDir, err := os.MkdirTemp("testdata", "connect")
	require.NoError(t, err)
	tmpDir = shared.MustSolvePath(tmpDir)
	t.Cleanup(func() { _ = os.RemoveAll(tmpDir) })

	service := resources.Service{Name: fmt.Sprintf("svc-%v", time.Now().UnixNano()), Version: "0.0.0"}
	require.NoError(t, service.SaveAtDir(ctx, path.Join(tmpDir, "mod", service.Name)))
	identity := &basev1.ServiceIdentity{
		Name:                service.Name,
		Version:             service.Version,
		Module:              hopModule,
		Workspace:           "test",
		WorkspacePath:       tmpDir,
		RelativeToWorkspace: path.Join("mod", service.Name),
	}

	builder := NewBuilder(NewService())
	communicate := answers != nil
	_, err = builder.Load(ctx, &builderv1.LoadRequest{Identity: identity, CreationMode: &builderv1.CreationMode{Communicate: communicate}})
	require.NoError(t, err)
	if communicate {
		builder.answers = answers
	}
	created, err := builder.Create(ctx, &builderv1.CreateRequest{})
	require.NoError(t, err)
	require.NotEqual(t, builderv1.CreateStatus_ERROR, created.GetState().GetState(), created.GetState().GetMessage())
	return builder, path.Join(tmpDir, "mod", service.Name)
}

func localEnvironment(t *testing.T) *basev1.Environment {
	t.Helper()
	environment, err := resources.LocalEnvironment().Proto()
	require.NoError(t, err)
	return environment
}

func freePort(t *testing.T) uint16 {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := listener.Addr().(*net.TCPAddr).Port
	require.NoError(t, listener.Close())
	return uint16(port)
}

// proposedMappings are the native mappings of the service's gRPC and Connect
// endpoints, each on a free loopback port.
func proposedMappings(t *testing.T, grpcEndpoint, connectEndpoint *basev1.Endpoint) (mappings []*basev1.NetworkMapping, grpcPort, connectPort uint16) {
	t.Helper()
	grpcPort, connectPort = freePort(t), freePort(t)
	mapping := func(endpoint *basev1.Endpoint, port uint16, address string) *basev1.NetworkMapping {
		return &basev1.NetworkMapping{Endpoint: endpoint, Instances: []*basev1.NetworkInstance{{
			Access: resources.NewNativeNetworkAccess(), Hostname: "localhost", Port: uint32(port), Address: address,
		}}}
	}
	return []*basev1.NetworkMapping{
		mapping(grpcEndpoint, grpcPort, fmt.Sprintf("localhost:%d", grpcPort)),
		mapping(connectEndpoint, connectPort, fmt.Sprintf("http://localhost:%d", connectPort)),
	}, grpcPort, connectPort
}

// Every listener the scaffold generates verifies the hop's admission, and
// refuses to start without the verifier's inputs — so a test that boots a
// scaffolded service composes an authority for it, exactly as a workspace
// does: the authority library's own fixture (hoptest), which signs Work
// Contexts, publishes its hop's admission key through Keys, and stamps a call
// the way the hop stamps one it let through. The module's replay store is the
// process's own, which the verifier accepts only in the run named local.

// hopLabel names the hop that signs for this fixture.
const hopLabel = "python-connect"

// hopModule is the module a test service belongs to: the audience the
// authority knows it by (CODEFLY__MODULE).
const hopModule = "mod"

type hopAuthority struct {
	*hoptest.Authority
	address string
}

type keysServer struct {
	authorityv1.UnimplementedAuthorityServiceServer
	authority *hoptest.Authority
}

func (k keysServer) Keys(ctx context.Context, request *authorityv1.KeysRequest) (*authorityv1.KeysResponse, error) {
	return k.authority.Keys(ctx, request)
}

// serveHopAuthority starts the fixture authority on a loopback address; a
// plaintext endpoint is dialled only to loopback on a local run.
func serveHopAuthority(t *testing.T) *hopAuthority {
	t.Helper()
	authority := hoptest.New(t).PublishHop(hopLabel)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer()
	authorityv1.RegisterAuthorityServiceServer(server, keysServer{authority: authority})
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	return &hopAuthority{Authority: authority, address: listener.Addr().String()}
}

// configurations is what the composition delivers: where the authority answers.
func (a *hopAuthority) configurations() []*basev1.Configuration {
	return []*basev1.Configuration{{
		Origin: resources.ConfigurationWorkspace,
		Infos: []*basev1.ConfigurationInformation{{
			Name:                "authority",
			ConfigurationValues: []*basev1.ConfigurationValue{{Key: "endpoint", Value: a.address}},
		}},
	}}
}

// stamp is one call's headers as the hop writes them, with an admission
// signed for exactly procedure.
func (a *hopAuthority) stamp(t *testing.T, procedure string) http.Header {
	t.Helper()
	header := http.Header{}
	for key, values := range hoptest.Forward(t, a.Issue(t, hopModule), hopLabel, procedure) {
		for _, value := range values {
			header.Add(key, value)
		}
	}
	return header
}
