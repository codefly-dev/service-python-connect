// Binary service-python-connect is the Codefly agent for proto-first Python
// services on ConnectRPC for Python (connectrpc): one proto contract
// (proto/api.proto) is compiled by `buf generate` into typed messages, a typed
// client and a service base class the author subclasses, and the generated
// ASGI application is served by Hypercorn, so one process answers Connect and
// gRPC-Web (HTTP/1.1 and HTTP/2) and native gRPC (HTTP/2 cleartext).
//
// It composes the generic Python agent (github.com/codefly-dev/service-python)
// — uv, the Code and Tooling surfaces, and the shared uv-project packages
// (uvproject, hop, probes, nixflake, startedartifact, launch) — and adds only
// what this runtime is: Hypercorn supervision, the Connect scaffold and the
// buf generation of its stubs. Dependency management is uv.
package main

import (
	"context"
	"embed"
	"fmt"

	"github.com/codefly-dev/core/agents"
	"github.com/codefly-dev/core/agents/contract"
	"github.com/codefly-dev/core/agents/services"
	"github.com/codefly-dev/core/builders"
	basev1 "github.com/codefly-dev/core/generated/go/codefly/base/v1"
	agentv1 "github.com/codefly-dev/core/generated/go/codefly/services/agent/v1"
	"github.com/codefly-dev/core/resources"
	runnersbase "github.com/codefly-dev/core/runners/base"
	pythonrunner "github.com/codefly-dev/core/runners/python"
	"github.com/codefly-dev/core/shared"
	"github.com/codefly-dev/core/standards"
	"github.com/codefly-dev/core/templates"
	"github.com/codefly-dev/core/toolbox/lang"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pythoncode "github.com/codefly-dev/service-python/pkg/code"
	pythonruntime "github.com/codefly-dev/service-python/pkg/runtime"
	pythonservice "github.com/codefly-dev/service-python/pkg/service"
	pythontooling "github.com/codefly-dev/service-python/pkg/tooling"
)

// Agent version.
var agent = shared.Must(resources.LoadFromFs[resources.Agent](shared.Embed(infoFS)))

// requirements are the sources whose change the hot-reload watcher acts on,
// and the component every image ships (code/src).
var requirements = builders.NewDependencies(agent.Name,
	builders.NewDependency("code/src").WithPathSelect(shared.NewSelect("*.py")))

const (
	HotReload      = "hot-reload"
	PublicEndpoint = "public-endpoint"
)

// Settings inherits the generic Python Settings (python-version) and adds the
// settings of this agent. `yaml:",inline"` keeps the YAML flat:
//
//	python-version: "3.12"   # from generic
//	hot-reload: true         # from this layer
//	public-endpoint: false   # from this layer
type Settings struct {
	pythonservice.Settings `yaml:",inline"`

	// HotReload restarts the application when its Python source changes
	// (Hypercorn --reload), and the process when anything else does.
	HotReload bool `yaml:"hot-reload"`
	// PublicEndpoint makes both endpoints public: reachable from outside the
	// workspace, and addressed publicly.
	PublicEndpoint bool `yaml:"public-endpoint"`

	// RuntimeImage overrides the default codefly-built runtime image.
	// Format: "name:tag". Plain "name" and ":latest" are rejected — pinning is
	// enforced. Leave empty to use ghcr.io/codefly-dev/python:<ver>.
	RuntimeImage string `yaml:"docker-image"`
}

// runtimeImage is the codefly-built Python runtime companion, built from
// core/companions/python/ and pinned by the digest of its multi-platform
// INDEX, so every target platform of the recipe resolves its own entry. Its
// tag is the companion version of the core this agent links; a test holds the
// two together. Re-pin the digest when the tag moves:
//
//	docker buildx imagetools inspect ghcr.io/codefly-dev/python:<tag>
var runtimeImage = &resources.DockerImage{
	Repository: resources.ImageRegistry,
	Name:       "python",
	Tag:        "0.0.16",
	Digest:     "sha256:a1926b8cbf6f75acefd1b70673004bc91457bf13f2ca15135ca536203055c40c",
}

// uvVersion is the uv the emitted build recipe resolves its lockfile with,
// copied from uvImage rather than taken from whatever the base image carries.
// Bump the two together.
const (
	uvVersion = "0.12.16"
	uvImage   = "ghcr.io/astral-sh/uv:" + uvVersion
)

// Service is the python-connect service. It embeds the generic Python
// Service, so methods on *pythonservice.Service and *services.Base are
// promoted.
type Service struct {
	*pythonservice.Service

	// Settings shadows the generic Service.Settings with this agent's, which
	// inline the generic ones; s.Service.Settings is the generic view.
	Settings *Settings

	// GRPCEndpoint is the service's gRPC endpoint (api: grpc). It carries the
	// proto contract (proto/api.proto) dependents generate their clients from,
	// and native gRPC callers dial it.
	GRPCEndpoint *basev1.Endpoint

	// ConnectEndpoint is the service's Connect endpoint (api: connect), the
	// face a browser and the L7 hop reach over HTTP. It declares the service's
	// health: the probes answer on it.
	ConnectEndpoint *basev1.Endpoint
}

// loadEndpoints finds the two endpoints this agent serves. Both are served by
// the same Hypercorn process and the same ASGI application, each on its own
// port, and both speak every protocol: a gRPC caller reaching the Connect port
// is served, and so is a Connect caller on the gRPC port. Codefly models them
// as two endpoints because dependents read the proto contract from the gRPC one
// and the hop routes HTTP to the Connect one. A service may declare either
// alone.
func (s *Service) loadEndpoints(ctx context.Context, endpoints []*basev1.Endpoint) error {
	s.GRPCEndpoint, s.ConnectEndpoint = nil, nil
	var err error
	if len(resources.FindEndpointsByAPI(ctx, standards.GRPC, endpoints)) > 0 {
		if s.GRPCEndpoint, err = resources.FindGRPCEndpoint(ctx, endpoints); err != nil {
			return err
		}
	}
	if len(resources.FindEndpointsByAPI(ctx, standards.CONNECT, endpoints)) > 0 {
		if s.ConnectEndpoint, err = resources.FindConnectEndpoint(ctx, endpoints); err != nil {
			return err
		}
	}
	if s.GRPCEndpoint == nil && s.ConnectEndpoint == nil {
		return fmt.Errorf("nothing would serve this service: it declares neither an endpoint with api: grpc nor one with api: connect")
	}
	return nil
}

// GetAgentInformation advertises what this agent runs and how.
func (s *Service) GetAgentInformation(ctx context.Context, _ *agentv1.AgentInformationRequest) (*agentv1.AgentInformation, error) {
	defer s.Wool.Catch()

	readme, err := templates.ApplyTemplateFrom(ctx, shared.Embed(readmeFS), "templates/agent/README.md", s.Information)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}

	advertisement := services.Advertisement{
		Backends: runnersbase.BackendSupport{
			Local:  pythonrunner.HasUVRuntime,
			Nix:    true,
			Docker: true,
		},
		Toolchains: []agentv1.Toolchain_Type{agentv1.Toolchain_PYTHON},
		HotReload:  true,
		Languages:  []agentv1.Language_Type{agentv1.Language_PYTHON},
		// gRPC on the gRPC endpoint, Connect and gRPC-Web over HTTP on the
		// Connect endpoint (and each protocol on both).
		Protocols: []agentv1.Protocol_Type{agentv1.Protocol_GRPC, agentv1.Protocol_HTTP},
		ReadMe:    readme,
	}.Build()
	// The deployment path is core's DeployKustomize, which judges dependency
	// edges with the request's composition provenance on this core.
	advertisement.Contract = contract.Current()
	advertisement.Contract.Capabilities = append(advertisement.Contract.Capabilities, contract.DeploymentCompositionProvenance)
	// The Runtime names what a native start ran on its StartStatus
	// (startedartifact.go).
	advertisement.Contract.Capabilities = append(advertisement.Contract.Capabilities, contract.RuntimeStartedArtifact)
	return advertisement, nil
}

// NewService constructs a python-connect Service.
func NewService() *Service {
	generic := pythonservice.New(agent.Of(resources.ServiceAgent))
	settings := &Settings{}
	generic.Settings = &settings.Settings // keep the generic view pointing at the inlined half
	return &Service{
		Service:  generic,
		Settings: settings,
	}
}

func main() {
	svc := NewService()

	// Code + Tooling are inherited wholesale from the generic Python layer.
	code := pythoncode.New(svc.Service)
	genericRuntime := pythonruntime.New(svc.Service)
	tooling := pythontooling.New(code, genericRuntime)

	agents.Serve(agents.PluginRegistration{
		Agent:   svc,
		Runtime: NewRuntime(svc),
		Builder: NewBuilder(svc),
		Code:    code,
		Tooling: tooling,
		Toolbox: lang.NewToolboxFromTooling(agent.Name, agent.Version, tooling),
	})
}

//go:embed agent.codefly.yaml
var infoFS embed.FS

//go:embed templates/agent
var readmeFS embed.FS
