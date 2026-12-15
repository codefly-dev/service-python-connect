package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	basev1 "github.com/codefly-dev/core/generated/go/codefly/base/v1"
	agentv1 "github.com/codefly-dev/core/generated/go/codefly/services/agent/v1"
	builderv1 "github.com/codefly-dev/core/generated/go/codefly/services/builder/v1"
	runtimev1 "github.com/codefly-dev/core/generated/go/codefly/services/runtime/v1"
	"github.com/codefly-dev/core/resources"
	"github.com/codefly-dev/core/runners/dockerrun"
	"github.com/codefly-dev/core/runners/recoveryscope"
	"github.com/stretchr/testify/require"
)

// needsDockerAndUV skips a test that generates through the proto companion,
// syncs with uv, or runs containers, where those are not available.
func needsDockerAndUV(t *testing.T) {
	t.Helper()
	if testing.Short() {
		t.Skip("generates through the proto companion and runs containers")
	}
	if _, err := exec.LookPath("uv"); err != nil {
		t.Skip("uv is not installed")
	}
	if err := exec.Command("docker", "info").Run(); err != nil {
		t.Skipf("docker is not available: %v", err)
	}
	// Every test here runs containers (the proto companion at least). Under
	// `codefly agent ci` the suite inherits its launcher's recovery scope, and
	// core refuses a container whose marker is another process's.
	ownTestContainers(t)
}

// ownTestContainers scopes the containers this test starts to it, so core's
// recovery removes them and nothing else.
func ownTestContainers(t *testing.T) {
	t.Helper()
	root := t.TempDir()
	scope, err := dockerrun.NewContainerRecoveryScope(root, root, t.Name())
	require.NoError(t, err)
	t.Setenv(recoveryscope.EnvironmentVariable, os.Getenv(recoveryscope.EnvironmentVariable))
	require.NoError(t, dockerrun.SetContainerRecoveryScope(scope))
	inherited, _, err := recoveryscope.Inherited()
	require.NoError(t, err)
	require.NotEmpty(t, inherited)
}

// syncedService scaffolds a service and generates its stubs, as `codefly add
// service` then `codefly sync` do.
func syncedService(t *testing.T) (*basev1.ServiceIdentity, string) {
	t.Helper()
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
	return identity, root
}

// The recipe this agent emits builds, with a real docker, into an image that
// carries what the service needs to serve: its locked dependencies, the
// generated stubs, the agent's entry, and the admission it wraps with.
func TestTheImageOfAScaffoldedServiceBuilds(t *testing.T) {
	needsDockerAndUV(t)
	ctx := context.Background()
	identity, root := syncedService(t)
	code := filepath.Join(root, "code")

	// The recipe copies the lock the developer commits.
	lock := exec.Command("uv", "lock")
	lock.Dir = code
	out, err := lock.CombinedOutput()
	require.NoError(t, err, "uv lock: %s", out)

	builder := NewBuilder(NewService())
	_, err = builder.Load(ctx, &builderv1.LoadRequest{Identity: identity})
	require.NoError(t, err)
	recipe := t.TempDir()
	built, err := builder.Build(ctx, recipeRequest(recipe))
	require.NoError(t, err)
	require.NotEqual(t, builderv1.BuildStatus_ERROR, built.GetState().GetState(), built.GetState().GetMessage())

	image := fmt.Sprintf("codefly-test/python-connect:%d", time.Now().UnixNano())
	build := exec.Command("docker", "build", "--file", filepath.Join(recipe, "Dockerfile"), "--tag", image, root)
	out, err = build.CombinedOutput()
	require.NoError(t, err, "the emitted recipe does not build:\n%s", out)
	t.Cleanup(func() { _ = exec.Command("docker", "rmi", "--force", image).Run() })

	// From the image's own working directory and interpreter, as its CMD runs.
	probe := exec.Command("docker", "run", "--rm", image, "python", "-c",
		"import hypercorn, connectrpc; import src.gen.api_connect, src.hop; import os; assert os.path.isfile('codefly_hop_entry.py'); print('ok')")
	out, err = probe.CombinedOutput()
	require.NoError(t, err, "the image cannot import what it serves:\n%s", out)
	require.Contains(t, string(out), "ok")

	inspect, err := exec.Command("docker", "inspect", "--format", "{{json .Config.Cmd}}", image).Output()
	require.NoError(t, err)
	var cmd []string
	require.NoError(t, json.Unmarshal(inspect, &cmd))
	require.Equal(t, "hypercorn", cmd[0])
	require.Contains(t, strings.Join(cmd, " "), fmt.Sprintf("--bind 0.0.0.0:%d", connectContainerPort()))
}

// In the container runtime the service syncs and serves inside the companion
// image, on the ports the host maps, and still refuses a call the hop did not
// stamp. A container does not share the host's loopback, so it cannot read
// this test's authority keys: what an admitted call does is proved natively.
func TestAScaffoldedServiceStartsInAContainer(t *testing.T) {
	needsDockerAndUV(t)
	ctx := context.Background()
	identity, _ := syncedService(t)

	runtime := NewRuntime(NewService())
	t.Cleanup(func() { _, _ = runtime.Destroy(context.Background(), &runtimev1.DestroyRequest{}) })
	loaded, err := runtime.Load(ctx, &runtimev1.LoadRequest{Identity: identity, Environment: localEnvironment(t), DisableCatch: true})
	require.NoError(t, err)
	require.NotEqual(t, runtimev1.LoadStatus_ERROR, loaded.GetStatus().GetState(), loaded.GetStatus().GetMessage())

	authority := serveHopAuthority(t)
	mappings, _, connectPort := proposedMappings(t, runtime.Connect.GRPCEndpoint, runtime.Connect.ConnectEndpoint)
	initialized, err := runtime.Init(ctx, &runtimev1.InitRequest{
		RuntimeContext: resources.NewRuntimeContextContainer(), ProposedNetworkMappings: mappings,
		WorkspaceConfigurations: authority.configurations(),
	})
	require.NoError(t, err)
	require.Equal(t, runtimev1.InitStatus_READY, initialized.GetStatus().GetState(), initialized.GetStatus().GetMessage())

	started, err := runtime.Start(ctx, &runtimev1.StartRequest{})
	require.NoError(t, err)
	require.Equal(t, runtimev1.StartStatus_STARTED, started.GetStatus().GetState(), started.GetStatus().GetMessage())

	status, body := connectCall(t, &http.Client{Timeout: 10 * time.Second}, connectPort, nil)
	require.Equal(t, http.StatusUnauthorized, status, "%s", body)
	var refusal map[string]string
	require.NoError(t, json.Unmarshal(body, &refusal))
	require.Equal(t, "unauthenticated", refusal["code"], "%s", body)

	_, err = runtime.Stop(ctx, &runtimev1.StopRequest{})
	require.NoError(t, err)
}
