package main

import (
	"context"
	"testing"

	"github.com/codefly-dev/core/agents/contract"
	agentv1 "github.com/codefly-dev/core/generated/go/codefly/services/agent/v1"
	"github.com/stretchr/testify/require"
)

func TestTheAgentIsPythonConnect(t *testing.T) {
	require.Equal(t, "python-connect", agent.Name)
	require.Equal(t, "python-connect", hopEntry.Agent, "the entry's header names the agent that writes it")
	require.Equal(t, "hypercorn", hopEntry.Server)
}

// The advertisement declares what this agent does: Python, uv, both protocols,
// hot reload, and the started-artifact capability its Runtime reports.
func TestTheAdvertisementDeclaresTheRuntime(t *testing.T) {
	info, err := NewService().GetAgentInformation(context.Background(), &agentv1.AgentInformationRequest{})
	require.NoError(t, err)
	require.Contains(t, info.GetReadMe(), "ConnectRPC")
	var protocols []agentv1.Protocol_Type
	for _, protocol := range info.GetProtocols() {
		protocols = append(protocols, protocol.GetType())
	}
	require.ElementsMatch(t, []agentv1.Protocol_Type{agentv1.Protocol_GRPC, agentv1.Protocol_HTTP}, protocols)
	require.Contains(t, info.GetContract().GetCapabilities(), contract.RuntimeStartedArtifact)
}
