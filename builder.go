package main

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"path"
	"path/filepath"
	"strings"

	"github.com/Masterminds/semver"
	"github.com/codefly-dev/core/agents/communicate"
	"github.com/codefly-dev/core/agents/services"
	"github.com/codefly-dev/core/agents/services/upgrade"
	companionindex "github.com/codefly-dev/core/companions/index"
	"github.com/codefly-dev/core/companions/proto"
	basev1 "github.com/codefly-dev/core/generated/go/codefly/base/v1"
	agentv1 "github.com/codefly-dev/core/generated/go/codefly/services/agent/v1"
	builderv1 "github.com/codefly-dev/core/generated/go/codefly/services/builder/v1"
	"github.com/codefly-dev/core/languages"
	"github.com/codefly-dev/core/resources"
	"github.com/codefly-dev/core/shared"
	"github.com/codefly-dev/core/standards"
	"github.com/codefly-dev/core/templates"
	"github.com/codefly-dev/core/wool"
	pb "google.golang.org/protobuf/proto"

	pythonbuilder "github.com/codefly-dev/service-python/pkg/builder"
	"github.com/codefly-dev/service-python/pkg/hop"
	"github.com/codefly-dev/service-python/pkg/probes"
	"github.com/codefly-dev/service-python/pkg/uvproject"
)

// Builder is the python-connect specialization of the generic Python Builder.
//
// Inherited: Init (records dependency endpoints).
// Overridden: Load (source under ./code, the gRPC and Connect endpoints),
// Update (builder templates, the hop entry), Sync (client stubs for declared
// dependencies, this service's own stubs from proto/api.proto, the hop entry),
// Build (Dockerfile and build plan), Deploy (kustomize), Create (scaffold and
// endpoints).
type Builder struct {
	*pythonbuilder.Builder

	Connect *Service

	answers map[string]*agentv1.Answer
}

// NewBuilder composes a python-connect Builder from the generic Python Builder.
func NewBuilder(svc *Service) *Builder {
	return &Builder{
		Builder: pythonbuilder.New(svc.Service),
		Connect: svc,
	}
}

// generatedDir is where `buf generate` writes this service's own stubs — the
// messages, the service base class, the ASGI application and the client —
// relative to the service root: importable as src.gen and excluded from the
// project's lint. Create and Sync both write it, and it is committed with the
// proto it is generated from.
const generatedDir = "code/src/gen"

// Load places the source under <service>/code and finds the endpoints this
// agent serves.
func (s *Builder) Load(ctx context.Context, req *builderv1.LoadRequest) (*builderv1.LoadResponse, error) {
	defer s.Wool.Catch()

	// The generic load with this agent's Settings: it loads them, the
	// Endpoints, and handles CreationMode. It reports a failure in the
	// response's state, not the error: stop there, so the response carries
	// that cause.
	resp, err := s.Base.Builder.LoadService(ctx, req, services.BuilderLoad{Settings: s.Connect.Settings})
	s.Service.SourceLocation = s.Service.ResolveSourceLocation()
	if err != nil || resp.GetState().GetState() == builderv1.LoadStatus_ERROR {
		return resp, err
	}
	requirements.Localize(s.Location)
	s.Service.SourceLocation = s.Local("code")

	if req.CreationMode != nil {
		gettingStarted, err := templates.ApplyTemplateFrom(ctx, shared.Embed(factoryFS), "templates/factory/GETTING_STARTED.md", s.Information)
		if err != nil {
			return s.Base.Builder.LoadError(err)
		}
		s.Base.Builder.GettingStarted = gettingStarted
		return s.Base.Builder.LoadResponse()
	}

	if err := s.Connect.loadEndpoints(ctx, s.Endpoints); err != nil {
		return s.Base.Builder.LoadError(err)
	}
	return s.Base.Builder.LoadResponse()
}

// Update re-applies the builder templates and rewrites the hop entry.
func (s *Builder) Update(ctx context.Context, _ *builderv1.UpdateRequest) (*builderv1.UpdateResponse, error) {
	defer s.Wool.Catch()
	ctx = s.Wool.Inject(ctx)
	if err := s.Base.Templates(ctx, services.WithBuilder(builderFS)); err != nil {
		return nil, s.Wool.Wrapf(err, "cannot copy and apply template")
	}
	if err := s.adoptHopEntry(); err != nil {
		return nil, err
	}
	return &builderv1.UpdateResponse{}, nil
}

// adoptHopEntry writes the entry the service is served through, when the
// project carries the stack it imports, and refuses a project that wraps the
// application a second time.
func (s *Builder) adoptHopEntry() error {
	stack, err := hop.ReadStack(s.SourceLocation)
	if err != nil {
		return err
	}
	if stack.SecondWrap {
		return hop.SecondWrapRefusal()
	}
	if stack.Complete() {
		return writeHopEntry(s.SourceLocation)
	}
	return nil
}

// Sync generates the gRPC client stubs of declared dependencies, this
// service's own Connect stubs from its proto contract, and the hop entry.
func (s *Builder) Sync(ctx context.Context, _ *builderv1.SyncRequest) (*builderv1.SyncResponse, error) {
	defer s.Wool.Catch()
	ctx = s.Wool.Inject(ctx)

	w := s.Wool.In("sync")
	for _, dep := range s.Base.Service.ServiceDependencies {
		ep, err := resources.FindGRPCEndpointFromService(ctx, dep, s.DependencyEndpoints)
		if err != nil {
			return s.Base.Builder.SyncError(err)
		}
		if ep == nil {
			continue
		}
		w.Info("generating grpc code", wool.Field("dependency", dep))
		if err := proto.GenerateGRPC(ctx, languages.PYTHON, s.Local("code/src/external/%s", dep.Unique()), dep.Unique(), ep); err != nil {
			return s.Base.Builder.SyncError(err)
		}
	}

	if err := s.generate(ctx); err != nil {
		return s.Base.Builder.SyncError(err)
	}
	if err := s.adoptHopEntry(); err != nil {
		return s.Base.Builder.SyncError(err)
	}
	return s.Base.Builder.SyncResponse()
}

// generate runs `buf generate` on the service's proto/ inside the proto
// companion — never a buf of the host's — which writes the stubs
// proto/buf.gen.yaml names into generatedDir. The scaffold names only the
// companion's own plugins (protoc-gen-codefly-python for the messages,
// protoc-gen-connectrpc for the service), pinned by its image, so the gencode
// moves with the companion and never ahead of the runtimes pyproject.toml pins.
// It is cached on the proto tree, so it re-runs only when the contract or its
// generation config changes.
func (s *Builder) generate(ctx context.Context) error {
	if err := requireConnectGenerator(); err != nil {
		return err
	}
	buf, err := proto.NewBuf(ctx, s.Location)
	if err != nil {
		return s.Wool.Wrapf(err, "cannot create proto generator")
	}
	// Only the pinned companion: never a buf and plugins of the host's, and
	// nothing cleaned before the companion is known to run. And an unchanged
	// proto is a cache hit only while its stubs exist: a partial checkout or a
	// cleanup can remove them, and the application cannot import without them.
	buf.WithGeneratedDirs(s.Local(generatedDir)).
		RequireCompanion().
		WithExpectedOutputs(generatedStubs(s.Local(generatedDir))...)
	if err := buf.Generate(ctx); err != nil {
		return s.Wool.Wrapf(err, "cannot generate the Connect stubs")
	}
	return nil
}

// minProtoCompanion is the first proto companion that ships
// protoc-gen-connectrpc, the generator the scaffold's buf.gen.yaml names.
const minProtoCompanion = "0.0.32"

// requireConnectGenerator refuses to generate with a proto companion older
// than the one that ships the Connect generator. Which companion a run uses is
// its caller's choice, not this agent's (core's companion index: the CLI's
// index.codefly.yaml, handed to every agent it spawns), so an older CLI runs
// this agent with a companion that has no protoc-gen-connectrpc — and buf then
// fails with nothing but an exit code. Say what is wrong and what moves it.
func requireConnectGenerator() error {
	selected, err := companionindex.Version("proto")
	if err != nil {
		return err
	}
	have, err := semver.NewVersion(selected)
	if err != nil {
		return fmt.Errorf("the proto companion version %q is not a version: %w", selected, err)
	}
	if have.LessThan(semver.MustParse(minProtoCompanion)) {
		return fmt.Errorf("python-connect generates with protoc-gen-connectrpc, which the proto companion ships from %s, and this run selects proto %s: update codefly (its companion index chooses the image)",
			minProtoCompanion, selected)
	}
	return nil
}

// generatedStubs are the files generation must leave in dir for the
// application to import its service: the messages and the Connect module of
// the contract at standards.ProtoPath (proto/api.proto).
func generatedStubs(dir string) []string {
	stem := strings.TrimSuffix(path.Base(standards.ProtoPath), path.Ext(standards.ProtoPath))
	return []string{
		filepath.Join(dir, stem+"_pb2.py"),
		filepath.Join(dir, stem+"_connect.py"),
	}
}

// Env + DockerTemplating are the template context of the builder Dockerfile.
type Env struct {
	Key   string
	Value string
}

type DockerTemplating struct {
	Builder    string
	Components []string
	Envs       []Env

	// UVImage is the pinned uv distribution the builder stage copies its uv
	// from.
	UVImage string

	// ServicePrefix, ProjectWorkdir and Carried describe the build context
	// (service-python pkg/uvproject); empty / defaulted when the recipe builds
	// the service directory itself.
	ServicePrefix  string
	ProjectWorkdir string
	Carried        []uvproject.CarriedSource

	// UVWorkspace is set when the project is a member of a uv workspace rooted
	// in the service.
	UVWorkspace   *uvproject.WorkspaceMembership
	MemberWorkdir string
	// IgnorePatterns are the dockerignore entries of a recipe that copies the
	// service tree whole.
	IgnorePatterns []string
	// GitSources are the repositories of the git commits the lock pins.
	GitSources []uvproject.GitMirror

	// HopEntry is the agent-owned ASGI entry the runtime stage copies, and
	// ServedApp what its CMD serves (hop.go).
	HopEntry  string
	ServedApp string

	// Ports are the container ports Hypercorn binds: the gRPC endpoint's and
	// the Connect endpoint's, as the service declares them.
	Ports []int
}

// grpcContainerPort and connectContainerPort are the ports the application
// binds in a container, the image's CMD, the Service, the containerPorts and
// the probes all read them here, so no number is written anywhere in this
// agent.
func grpcContainerPort() int    { return int(standards.Port(standards.GRPC)) }
func connectContainerPort() int { return int(standards.Port(standards.CONNECT)) }

// containerPorts are the ports the image binds for the declared endpoints.
func (s *Builder) containerPorts() []int {
	var ports []int
	if s.Connect.GRPCEndpoint != nil {
		ports = append(ports, grpcContainerPort())
	}
	if s.Connect.ConnectEndpoint != nil {
		ports = append(ports, connectContainerPort())
	}
	return ports
}

func (s *Builder) BuildCapabilities(context.Context, *builderv1.BuildCapabilitiesRequest) (*builderv1.BuildCapabilitiesResponse, error) {
	return &builderv1.BuildCapabilitiesResponse{BuildxSelection: true}, nil
}

// Build emits the image recipe: a builder stage that syncs the locked
// dependencies with a pinned uv, and a runtime stage that serves the hop entry
// with Hypercorn on every declared port. The generated stubs are part of the
// source the image copies, so Sync must have run.
func (s *Builder) Build(ctx context.Context, req *builderv1.BuildRequest) (*builderv1.BuildResponse, error) {
	defer s.Wool.Catch()
	if req.GetOutputDirectory() == "" {
		return s.Base.Builder.BuildError(errors.New("output_directory is required for CLI image builds"))
	}
	dockerRequest, err := s.Base.Builder.DockerBuildRequest(ctx, req)
	if err != nil {
		return s.Base.Builder.BuildError(err)
	}
	ctx = s.Wool.Inject(ctx)
	outputDir := req.GetOutputDirectory()
	emitted, err := services.PrepareRecipeDestination(builderFS, outputDir)
	if err != nil {
		return s.Base.Builder.BuildError(err)
	}
	stack, err := hop.ReadStack(s.SourceLocation)
	if err != nil {
		return s.Base.Builder.BuildError(err)
	}
	if refusal, warn := hopPolicy.Check(stack); refusal != nil {
		return s.Base.Builder.BuildError(refusal)
	} else if warn != "" {
		s.Wool.Warn(warn)
	}
	if err := writeHopEntry(s.SourceLocation); err != nil {
		return s.Base.Builder.BuildError(err)
	}
	membership, err := uvproject.EnclosingWorkspace(s.Location, s.SourceLocation)
	if err != nil {
		return s.Base.Builder.BuildError(err)
	}
	var assembled *uvproject.AssembledContext
	if membership != nil {
		if err := uvproject.PathSourcesStayInService(s.Location, s.SourceLocation, membership); err != nil {
			return s.Base.Builder.BuildError(err)
		}
	} else {
		assembled, err = uvproject.AssembleContext(s.Location, s.SourceLocation, outputDir)
		if err != nil {
			return s.Base.Builder.BuildError(err)
		}
	}
	components, err := uvproject.ImageComponents(s.SourceLocation, requirements.All())
	if err != nil {
		return s.Base.Builder.BuildError(err)
	}
	gitSources, unmirrored, err := uvproject.LockedGitSources(uvproject.LockPath(s.Location, s.SourceLocation, membership))
	if err != nil {
		return s.Base.Builder.BuildError(err)
	}
	for _, source := range unmirrored {
		// The URL is not logged: a lock may still carry a credential in it.
		s.Wool.Warn("git source is not mirrored: the image build fetches it itself",
			wool.Field("package", source.Package), wool.Field("reason", source.Reason))
	}
	var options []services.RecipeOption
	if len(gitSources) > 0 {
		options = append(options, services.WithGitSourceDownloads(gitSources...))
	}
	docker := DockerTemplating{
		Builder:        runtimeImage.FullName(),
		Components:     components,
		UVImage:        uvImage,
		ProjectWorkdir: uvproject.DefaultProjectWorkdir,
		GitSources:     uvproject.GitMirrors(gitSources),
		HopEntry:       hop.EntryModule,
		ServedApp:      hop.ServedApp(stack),
		Ports:          s.containerPorts(),
	}
	if assembled != nil {
		docker.ServicePrefix = assembled.ServicePrefix
		docker.ProjectWorkdir = assembled.ProjectWorkdir
		docker.Carried = assembled.Carried
	}
	if membership != nil {
		docker.UVWorkspace = membership
		docker.MemberWorkdir = path.Join(uvproject.DefaultProjectWorkdir, membership.Root, membership.Member)
		docker.IgnorePatterns = uvproject.EphemeralIgnorePatterns()
	}
	if err := s.Base.Templates(ctx, docker, services.WithBuilder(builderFS).WithDestination("%s", outputDir)); err != nil {
		return s.Base.Builder.BuildError(err)
	}
	image := s.DockerImage(dockerRequest).FullName()
	if assembled == nil {
		return s.Base.Builder.SingleImageBuildResponse(req, image, emitted, options...)
	}
	recipe := &builderv1.DockerBuildRecipe{
		Name:         "app",
		Dockerfile:   "Dockerfile",
		Context:      ".",
		Dockerignore: uvproject.DockerignoreOf(emitted),
		Image:        image,
		Platforms:    services.RecipeBuildPlatforms(),
	}
	for _, option := range options {
		option(recipe)
	}
	plan, err := services.BuildDockerBuildPlan(outputDir, []*builderv1.DockerBuildRecipe{recipe})
	if err != nil {
		return s.Base.Builder.BuildError(err)
	}
	s.Base.Builder.WithBuildPlan(plan)
	return s.Base.Builder.BuildResponse()
}

// SBOM serves both evidence scopes: the source inventory from uv's lockfile
// (the generic Python builder), and image scope from core's shared scanner
// over the caller's pinned subjects.
func (s *Builder) SBOM(ctx context.Context, req *builderv1.SBOMRequest) (*builderv1.SBOMResponse, error) {
	defer s.Wool.Catch()
	if req.GetScope() != builderv1.SBOMScope_SBOM_SCOPE_IMAGE {
		return s.Builder.SBOM(ctx, req)
	}
	ctx = s.Wool.Inject(ctx)
	return s.Base.Builder.SBOMImages(ctx, req.GetSubjects())
}

// Upgrade bumps the Python dependencies.
func (s *Builder) Upgrade(ctx context.Context, req *builderv1.UpgradeRequest) (*builderv1.UpgradeResponse, error) {
	defer s.Wool.Catch()
	ctx = s.Wool.Inject(ctx)
	res, err := upgrade.Python(ctx, s.Local("code"), upgrade.Options{
		IncludeMajor: req.IncludeMajor,
		DryRun:       req.DryRun,
		Only:         req.Only,
	})
	if err != nil {
		return s.Base.Builder.UpgradeError(err)
	}
	return s.Base.Builder.UpgradeResponse(res.Changes, res.LockfileDiff)
}

// Parameters is the template parameter set for the Kubernetes deployment.
type Parameters struct {
	Probes string
	// GRPCPort and ConnectPort are the in-cluster ports of the declared
	// endpoints: containerPort, Service port and targetPort. Zero when the
	// service does not declare that endpoint.
	GRPCPort    int
	ConnectPort int
	// AutomountServiceAccountToken projects the ServiceAccount token into the
	// pod. It stays false: the identity path is the metadata server or a
	// webhook-projected token, and the app does not call the API server.
	AutomountServiceAccountToken bool
}

// The container runs with readOnlyRootFilesystem, so the template reserves one
// scratch volume and mounts it at the path HOME also points at.
const (
	scratchVolumeName = "tmp"
	scratchMountPath  = "/tmp"
)

// preparePodOverlay normalizes the overlay and rejects a ConfigMount that
// collides with the scratch mount the template reserves.
func preparePodOverlay(overlay *services.PodTemplateOverlay) error {
	if overlay == nil {
		return nil
	}
	overlay.DefaultConfigMounts()
	for _, mount := range overlay.ConfigMounts {
		if mount.VolumeName == scratchVolumeName {
			return fmt.Errorf("config mount %q collides with the reserved scratch volume %q", mount.ConfigMapName, scratchVolumeName)
		}
		if mount.MountPath == scratchMountPath {
			return fmt.Errorf("config mount %q would shadow the scratch mount at %s", mount.ConfigMapName, scratchMountPath)
		}
	}
	return overlay.Validate()
}

// Deploy renders the kustomize manifests. The pod is probed on the Connect
// endpoint, whose /health and /ready the application answers unadmitted.
func (s *Builder) Deploy(ctx context.Context, req *builderv1.DeploymentRequest) (*builderv1.DeploymentResponse, error) {
	defer s.Wool.Catch()

	listener := s.Connect.ConnectEndpoint
	if listener == nil {
		return nil, fmt.Errorf("the deployment probes the Connect endpoint (api: connect), and the service declares none: declare the endpoint its probes answer on")
	}
	stack, err := hop.ReadStack(s.SourceLocation)
	if err != nil {
		return nil, err
	}
	if refusal, warn := hopPolicy.Check(stack); refusal != nil {
		return nil, refusal
	} else if warn != "" {
		s.Wool.Warn(warn)
	}
	plan := resources.PlanEndpointProbes(listener)
	if plan.Startup == nil || plan.Liveness == nil {
		return nil, fmt.Errorf("the Kubernetes manifest profile requires explicit endpoint health.startup and health.liveness; readiness is not a restart policy")
	}
	rendered, err := probes.RenderFor(listener, connectContainerPort(), req.GetDeployment().GetKubernetes().GetProfile())
	if err != nil {
		return nil, err
	}
	for _, endpoint := range s.Endpoints {
		if endpoint.GetName() != listener.GetName() && endpoint.GetHealth() != nil && !s.sharedListenerHealth(endpoint) {
			return nil, fmt.Errorf("declared health on additional endpoint %q requires a combined deployment probe; refusing to ignore it", endpoint.GetName())
		}
	}
	var overlay *services.PodTemplateOverlay
	if err = preparePodOverlay(overlay); err != nil {
		return nil, err
	}
	parameters := Parameters{Probes: rendered, ConnectPort: connectContainerPort()}
	if s.Connect.GRPCEndpoint != nil {
		parameters.GRPCPort = grpcContainerPort()
	}
	return s.Base.Builder.DeployKustomize(ctx, req, services.KustomizeDeployment{
		EnvironmentVariables: s.EnvironmentVariables,
		Templates:            deploymentFS,
		PodOverlay:           overlay,
		Inputs: services.DeploymentInputs{
			OwnConfiguration:         true,
			DependencyConfigurations: true,
		},
		Parameters: parameters,
	})
}

// Options are the questions `codefly add service` asks.
func (s *Builder) Options() []*agentv1.Question {
	return []*agentv1.Question{
		communicate.NewConfirm(&agentv1.Message{Name: PublicEndpoint, Message: "Expose API as public", Description: "is that directly accessible from the internet?"}, false),
		communicate.NewConfirm(&agentv1.Message{Name: HotReload, Message: "Code hot-reload (Recommended)?", Description: "codefly restarts your service when code changes are detected 🔎"}, true),
	}
}

// CreateConfiguration is the template context of the factory templates.
type CreateConfiguration struct {
	*services.Information
	Image *resources.DockerImage
	Envs  []string
}

// Create renders the scaffold, writes the hop entry and declares the gRPC
// and Connect endpoints from the proto contract it rendered.
func (s *Builder) Create(ctx context.Context, _ *builderv1.CreateRequest) (*builderv1.CreateResponse, error) {
	defer s.Wool.Catch()
	ctx = s.Wool.Inject(ctx)

	var err error
	if s.Base.Builder.CreationMode != nil && s.Base.Builder.CreationMode.Communicate && s.answers != nil {
		err = s.settingsFromAnswers()
	} else {
		err = s.settingsFromDefaults()
	}
	if err != nil {
		return s.Base.Builder.CreateError(err)
	}

	create := CreateConfiguration{Information: s.Information, Envs: []string{}}
	if err := s.Base.Templates(ctx, create, services.WithFactory(factoryFS)); err != nil {
		return s.Base.Builder.CreateError(err)
	}
	// The ASGI entry Hypercorn serves. Written rather than rendered from
	// templates/factory, because a factory template becomes the service's own
	// file the moment it is rendered, and this one stays the agent's (hop.go).
	if err := hopEntry.Write(s.SourceLocation); err != nil {
		return s.Base.Builder.CreateError(err)
	}
	if err := s.CreateEndpoints(ctx); err != nil {
		return nil, s.Wool.Wrapf(err, "cannot create endpoints")
	}
	// Create leaves the service in the state Sync leaves it in: with its stubs.
	// src/main.py imports them, so without them a new service imports nothing,
	// its own tests cannot run, and the first sync would be a diff. They are
	// committed with the proto they come from, as generated bindings are
	// everywhere in Codefly.
	if err := s.generate(ctx); err != nil {
		return s.Base.Builder.CreateError(s.Wool.Wrapf(err, "cannot generate the new service's stubs"))
	}
	return s.Base.Builder.CreateResponse(ctx, s.Connect.Settings)
}

// Hypercorn binds both sockets before serving the same application. Check the
// gRPC socket locally without calling an unstamped Health/Check RPC. Kubernetes
// checks the shared worker's admission readiness on the Connect port.
func grpcListenerHealth() *resources.Health {
	return &resources.Health{Readiness: &resources.Probe{Kind: resources.ProbeKindTransport}}
}

func (s *Builder) sharedListenerHealth(endpoint *basev1.Endpoint) bool {
	listener := s.Connect.ConnectEndpoint
	if s.Connect.GRPCEndpoint == nil || endpoint.GetName() != s.Connect.GRPCEndpoint.GetName() {
		return false
	}
	if endpoint.GetApi() != standards.GRPC || listener.GetHealth().GetReadiness().GetHttp().GetPath() != hop.ReadinessPath {
		return false
	}
	expected, err := grpcListenerHealth().Proto(standards.GRPC)
	return err == nil && pb.Equal(endpoint.GetHealth(), expected)
}

// CreateEndpoints declares the gRPC endpoint, carrying the proto contract at
// standards.ProtoPath where core's LoadEndpoints and every dependent re-read
// it, and the Connect endpoint, which declares the service's health.
//
// Readiness is /ready, which the admission leaves open and which answers 200
// only while the replica holds the authority's keys, so a replica that cannot
// admit a call withdraws from rotation instead of refusing every call it is
// given. Startup and liveness are transport probes.
func (s *Builder) CreateEndpoints(ctx context.Context) error {
	grpcAPI, err := resources.LoadGrpcAPI(ctx, shared.Pointer(s.Local("%s", standards.ProtoPath)))
	if err != nil {
		return s.Wool.Wrapf(err, "cannot load the proto contract %s", standards.ProtoPath)
	}
	grpc := s.endpoint(standards.GRPC)
	grpc.Health = grpcListenerHealth()
	grpcEndpoint, err := grpc.Proto()
	if err != nil {
		return s.Wool.Wrapf(err, "cannot create the gRPC endpoint")
	}

	grpcEndpoint.ApiDetails = resources.ToGrpcAPI(grpcAPI)

	connect := s.endpoint(standards.CONNECT)
	connect.Health = &resources.Health{
		Readiness: &resources.Probe{Kind: resources.ProbeKindHTTP, Path: hop.ReadinessPath, Statuses: []string{"200"}},
		Startup:   &resources.Probe{Kind: resources.ProbeKindTransport, Period: "2s", FailureThreshold: 30},
		Liveness:  &resources.Probe{Kind: resources.ProbeKindTransport},
	}
	// Proto, not NewAPI: a Connect endpoint's details are HTTP-shaped, and
	// NewAPI names an endpoint after its details' kind, which would declare it
	// api: http.
	connectEndpoint, err := connect.Proto()
	if err != nil {
		return s.Wool.Wrapf(err, "cannot create the Connect endpoint")
	}

	s.Connect.GRPCEndpoint, s.Connect.ConnectEndpoint = grpcEndpoint, connectEndpoint
	s.Endpoints = []*basev1.Endpoint{grpcEndpoint, connectEndpoint}
	return nil
}

// endpoint is the scaffold's endpoint of api, public when the service was
// created with "Expose API as public": since core v0.14.0 a public endpoint
// states both axes, visibility (reach) and exposure (addressing).
func (s *Builder) endpoint(api string) *resources.Endpoint {
	endpoint := s.Base.BaseEndpoint(api)
	if s.Connect.Settings.PublicEndpoint {
		endpoint.Visibility = resources.VisibilityPublic
		endpoint.Exposure = resources.ExposurePublic
	}
	return endpoint
}

func (s *Builder) settingsFromAnswers() error {
	var err error
	if s.Connect.Settings.HotReload, err = communicate.Confirm(s.answers, HotReload); err != nil {
		return err
	}
	s.Connect.Settings.PublicEndpoint, err = communicate.Confirm(s.answers, PublicEndpoint)
	return err
}

func (s *Builder) settingsFromDefaults() error {
	options := s.Options()
	var err error
	if s.Connect.Settings.HotReload, err = communicate.GetDefaultConfirm(options, HotReload); err != nil {
		return err
	}
	s.Connect.Settings.PublicEndpoint, err = communicate.GetDefaultConfirm(options, PublicEndpoint)
	return err
}

func (s *Builder) Communicate(stream builderv1.Builder_CommunicateServer) error {
	asker := communicate.NewQuestionAsker(stream)
	answers, err := asker.RunSequence(s.Options())
	if err != nil {
		return err
	}
	s.answers = answers
	return nil
}

// all: so the scaffold's __init__.py files are embedded: go:embed skips names
// beginning with "_" or "." without it.
//
//go:embed all:templates/factory
var factoryFS embed.FS

//go:embed templates/builder
var builderFS embed.FS

//go:embed templates/deployment
var deploymentFS embed.FS
