package main

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"text/template"

	agenttesting "github.com/codefly-dev/core/agents/testing"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/codefly-dev/service-python/pkg/probes"
)

// deploymentParameters are what Deploy hands the templates for a scaffolded
// service: the probes of its Connect endpoint and both container ports.
func deploymentParameters(t *testing.T, native bool) Parameters {
	t.Helper()
	builder, _ := createServiceForTest(t, nil)
	rendered, err := probes.Render(builder.Connect.ConnectEndpoint, connectContainerPort(), native)
	require.NoError(t, err)
	return Parameters{Probes: rendered, GRPCPort: grpcContainerPort(), ConnectPort: connectContainerPort()}
}

// The kustomize templates render, pass core's manifest conformance, and
// declare what the image binds: both ports on the container and the Service,
// with the protocol each speaks, and the scaffold's probes on the Connect port.
func TestDeploymentRendersBothPortsAndTheScaffoldsProbes(t *testing.T) {
	for _, native := range []bool{false, true} {
		t.Run(fmt.Sprintf("native-probes=%t", native), func(t *testing.T) {
			destination := agenttesting.AssertKustomizeTemplates(t, deploymentFS, deploymentParameters(t, native))

			var deployment struct {
				Spec struct {
					Template struct {
						Spec struct {
							Containers []struct {
								Ports []struct {
									Name          string `yaml:"name"`
									ContainerPort int    `yaml:"containerPort"`
								} `yaml:"ports"`
								ReadinessProbe map[string]any `yaml:"readinessProbe"`
								StartupProbe   map[string]any `yaml:"startupProbe"`
								LivenessProbe  map[string]any `yaml:"livenessProbe"`
							} `yaml:"containers"`
						} `yaml:"spec"`
					} `yaml:"template"`
				} `yaml:"spec"`
			}
			content, err := os.ReadFile(filepath.Join(destination, "base", "deployment.yaml"))
			require.NoError(t, err)
			require.NoError(t, yaml.Unmarshal(content, &deployment))
			require.Len(t, deployment.Spec.Template.Spec.Containers, 1)
			container := deployment.Spec.Template.Spec.Containers[0]
			ports := map[string]int{}
			for _, port := range container.Ports {
				ports[port.Name] = port.ContainerPort
			}
			require.Equal(t, map[string]int{"grpc": grpcContainerPort(), "connect": connectContainerPort()}, ports)
			require.NotEmpty(t, container.ReadinessProbe, "the scaffold's readiness probe was not rendered")
			require.NotEmpty(t, container.StartupProbe)
			require.NotEmpty(t, container.LivenessProbe)
			if native {
				get := container.ReadinessProbe["httpGet"].(map[string]any)
				require.Equal(t, "/ready", get["path"])
				require.Equal(t, connectContainerPort(), get["port"])
			}

			var service struct {
				Spec struct {
					Ports []struct {
						Name        string `yaml:"name"`
						AppProtocol string `yaml:"appProtocol"`
						Port        int    `yaml:"port"`
						TargetPort  int    `yaml:"targetPort"`
					} `yaml:"ports"`
				} `yaml:"spec"`
			}
			content, err = os.ReadFile(filepath.Join(destination, "base", "service.yaml"))
			require.NoError(t, err)
			require.NoError(t, yaml.Unmarshal(content, &service))
			protocols := map[int]string{}
			for _, port := range service.Spec.Ports {
				require.Equal(t, port.Port, port.TargetPort)
				protocols[port.Port] = port.AppProtocol
			}
			// The mesh parses a port by its declared protocol: gRPC is HTTP/2
			// cleartext, and a port declared http would be parsed as HTTP/1.1.
			require.Equal(t, map[int]string{grpcContainerPort(): "kubernetes.io/h2c", connectContainerPort(): "http"}, protocols)
		})
	}
}

// A service that declares no gRPC endpoint renders no gRPC port.
func TestDeploymentWithoutAGRPCEndpointRendersOnlyConnect(t *testing.T) {
	parameters := deploymentParameters(t, true)
	parameters.GRPCPort = 0
	destination := agenttesting.AssertKustomizeTemplates(t, deploymentFS, parameters)
	for _, file := range []string{"deployment.yaml", "service.yaml"} {
		content, err := os.ReadFile(filepath.Join(destination, "base", file))
		require.NoError(t, err)
		require.NotContains(t, string(content), "grpc", file)
	}
}

// A restricted render must also omit a standalone Namespace document from
// the tree. GitOps checks files outside kustomization.yaml's resources.
func TestNamespaceOwnership(t *testing.T) {
	tmpl, err := template.ParseFS(deploymentFS, "templates/deployment/kustomize/base/namespace.yaml.tmpl")
	require.NoError(t, err)
	for _, restricted := range []bool{true, false} {
		var out bytes.Buffer
		require.NoError(t, tmpl.Execute(&out, map[string]any{"Namespace": "example", "Restricted": restricted}))
		if restricted {
			require.Empty(t, strings.TrimSpace(out.String()))
		} else {
			require.Contains(t, out.String(), "kind: Namespace")
		}
	}
}
