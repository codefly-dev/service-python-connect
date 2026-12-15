package main

import (
	"context"

	runtimev1 "github.com/codefly-dev/core/generated/go/codefly/services/runtime/v1"
	"github.com/codefly-dev/core/resources"
	"github.com/codefly-dev/core/wool"

	"github.com/codefly-dev/service-python/pkg/startedartifact"
)

// What a native start ran — core's runtime-started-artifact/v1. What is named,
// what is left out and why are service-python's pkg/startedartifact; this file
// is the Runtime's two uses of it: asking uv at the launch, and reporting the
// closure on every StartResponse.

// launchedInterpreter is the interpreter the process being launched will run,
// or "" when the agent cannot name it.
//
// It is asked at the launch, with that launch's own environment, because the
// answer is a property of the launch and not of the agent's install. uv
// resolves the project environment through $UV_PROJECT_ENVIRONMENT, and that
// variable reaches the app from the StartRequest's overrides and from the
// service's configuration — neither of which exists when Init builds the
// runner environment. Probing in Init would answer for the agent's own
// environment instead, and a `--set UV_PROJECT_ENVIRONMENT=...` would then
// have this agent name an interpreter nothing ran, in an artifact the consumer
// accepts: absolute, a regular file, and wrong.
//
// A probe that fails leaves the interpreter unnamed and the start successful —
// the service is up either way, and a start that cannot say what it runs
// reports no artifact rather than refusing to run.
func (s *Runtime) launchedInterpreter(ctx context.Context, startEnvs []*resources.EnvironmentVariable) string {
	if s.runnerEnvironment == nil || s.Base.Runtime.IsContainerRuntime() {
		return ""
	}
	interpreter, err := startedartifact.ProbeInterpreter(ctx, s.runnerEnvironment, s.Service.SourceLocation, startEnvs)
	if err != nil {
		// Error, not Warn: the only thing the user is otherwise shown is the
		// consumer refusing because "the agent must implement
		// runtime-started-artifact/v1" — which this agent does, so the real
		// cause has to reach the same log the refusal is read in.
		s.Wool.Error("cannot name the interpreter this start runs, so it reports no started artifact", wool.ErrField(err))
		return ""
	}
	return interpreter
}

// startedArtifact is what the running process is, or nil when the agent cannot
// name it.
//
// The interpreter comes from the launch that produced the live process; the
// sources are read now. They are gathered differently on purpose: the
// interpreter is fixed by the launch's environment, which a Start that keeps
// the process does not change, while the source closure is a set of NAMES the
// consumer digests from disk at delivery — so naming the files that exist is
// what lets a build be digested at all, and a name kept from a launch whose
// file has since been deleted would fail the delivery of a service that is
// running. The window this leaves is real and is documented rather than
// papered over: between an edit and the restart that picks it up, the digest
// the consumer takes describes the tree rather than the process's loaded
// image. Only a restart closes it. For a `*.py` edit `--reload` performs one;
// for anything else — the very prompt-and-schema class the closure argues
// hardest for naming — neither Hypercorn's reloader nor this agent's watcher
// fires, so the window stays open until a restart happens for some other
// reason.
//
// Nil is a deliberate answer, not a failure to report: the contract has an
// agent that cannot name the file it ran report no artifact, so that a consumer
// refuses by naming the agent instead of approving a build nobody confirmed.
// The start itself still succeeds — the service is up, and describing it is a
// separate question from running it.
func (s *Runtime) startedArtifact() *runtimev1.StartedArtifact {
	if s.Base.Runtime.IsContainerRuntime() {
		// A container start's paths name files in the image; the run approves
		// that image's digest, not a closure on this host.
		return nil
	}
	if s.interpreter == "" {
		// The launch could not name it, or nothing has been launched. Either
		// way this agent does not know what it is running, which is reported
		// as nothing.
		return nil
	}
	sources, err := startedartifact.Sources(s.Location, s.Service.SourceLocation)
	if err != nil {
		// Error for the same reason as the interpreter above: the consumer's
		// refusal names the wrong cause, and this is the path a uv workspace
		// layout actually takes.
		s.Wool.Error("cannot name the sources this start ran, so it reports no started artifact", wool.ErrField(err))
		return nil
	}
	return &runtimev1.StartedArtifact{Executable: s.interpreter, Sources: sources}
}
