package main

import (
	"context"
	"testing"

	basev1 "github.com/codefly-dev/core/generated/go/codefly/base/v1"
	runtimev1 "github.com/codefly-dev/core/generated/go/codefly/services/runtime/v1"
	"github.com/codefly-dev/core/resources"
	"github.com/codefly-dev/core/standards"
	"github.com/stretchr/testify/require"
)

const storeVariable = "CODEFLY__ENDPOINT__MOD__STORE__REST__REST"

func storeDependency(access *basev1.NetworkAccess) *basev1.NetworkMapping {
	instance := resources.NewHTTPNetworkInstance("store.invalid", uint16(standards.Port(standards.REST)), false)
	instance.Access = access
	return &basev1.NetworkMapping{
		Endpoint:  &basev1.Endpoint{Module: "mod", Service: "store", Name: "rest", Api: standards.REST},
		Instances: []*basev1.NetworkInstance{instance},
	}
}

// startEnvironment is the process environment one Start computes for req.
func startEnvironment(t *testing.T, runtime *Runtime, req *runtimev1.StartRequest) map[string]string {
	t.Helper()
	require.NoError(t, runtime.applyStartInputs(context.Background(), req))
	envs, err := runtime.processEnvironment(req)
	require.NoError(t, err)
	values := map[string]string{}
	for _, env := range envs {
		values[env.Key] = env.ValueAsString()
	}
	return values
}

// A dependency a later Start withdraws, or delivers only for another
// backend, is not exported to the process that Start launches: the
// environment manager used to append each Start's endpoints and never forget
// one.
func TestAWithdrawnDependencyIsNotExportedOnTheNextStart(t *testing.T) {
	runtime := NewRuntime(NewService())
	runtime.Base.Runtime.RuntimeContext = resources.NewRuntimeContextNative()
	native := resources.NewNativeNetworkAccess()

	first := startEnvironment(t, runtime, &runtimev1.StartRequest{DependenciesNetworkMappings: []*basev1.NetworkMapping{storeDependency(native)}})
	require.Contains(t, first, storeVariable)

	withdrawn := startEnvironment(t, runtime, &runtimev1.StartRequest{})
	require.NotContains(t, withdrawn, storeVariable, "a withdrawn dependency is still exported")

	_ = startEnvironment(t, runtime, &runtimev1.StartRequest{DependenciesNetworkMappings: []*basev1.NetworkMapping{storeDependency(native)}})
	elsewhere := startEnvironment(t, runtime, &runtimev1.StartRequest{
		DependenciesNetworkMappings: []*basev1.NetworkMapping{storeDependency(resources.NewContainerNetworkAccess())},
	})
	require.NotContains(t, elsewhere, storeVariable, "a dependency this runtime cannot reach is still exported")
}
