# Working in codefly-dev/service-python-connect

This repo is one codefly agent binary, **python-connect**: proto-first Python
services on [ConnectRPC for Python](https://connectrpc.com/docs/python/getting-started/).
`proto/api.proto` is the contract; `codefly sync` generates the messages, the
service base class the author subclasses, its ASGI application and a typed
client; one Hypercorn process serves that application on the service's `grpc`
and `connect` endpoints, each answering Connect, gRPC-Web and native gRPC.

It composes `github.com/codefly-dev/service-python` and owns only what this
runtime is: Hypercorn supervision, the Connect scaffold, and Sync's generation.

It does **not** own:

- **Generic Python behaviour** — uv, Code/Tooling, and the shared uv-project
  packages: `pkg/uvproject` (build context, uv workspace, locked git sources,
  `uv sync`), `pkg/hop` (the agent-owned ASGI entry and the stack gate),
  `pkg/probes`, `pkg/nixflake`, `pkg/startedartifact`, `pkg/launch`. Those are
  service-python's, shared with python-fastapi. A defect there is fixed there.
- **Proto generation** — buf and every plugin run inside core's proto
  companion (`core/companions/proto`). The scaffold's `proto/buf.gen.yaml` names
  only the companion's local plugins (`protoc-gen-codefly-python`,
  `protoc-gen-connectrpc`). Never run a buf of your own, never point the
  scaffold at a remote plugin: a missing generator is added to the companion.
- **The resource, network and configuration model** — `codefly-dev/core`.

## How to behave

Fleet standard — [handbook#68](https://github.com/obin-ai/handbook/issues/68).

- **Never hardcode what the system resolves.** Ports come from the network
  mappings (`Init`) and, in a container, from `standards.Port`.
- **Every listener verifies the hop's admission.** Hypercorn serves
  `codefly_hop_entry.py` (`hop.go`), which wraps `src.main:app` in the
  service's `src.hop.HopAdmission`. Its policy is the zero `hop.Policy`: a
  service without the stack is refused on Init, Start, Build and Deploy, with
  no migration window — this agent has no installed base.
- **The scaffold's HopAdmission is protocol-aware.** It verifies the bare
  procedure (`/api.v1.EchoService/Echo`, what the hop signs for Connect,
  gRPC-Web and gRPC) and refuses in the caller's protocol: `grpc-status: 16` in
  trailers for gRPC, trailers-only for gRPC-Web, an end-stream error for
  Connect streaming, HTTP 401 with the Connect error body otherwise.
- **Cross-origin browser access is off by default.** The scaffold's `Server`
  answers a preflight and adds CORS headers only for the exact origins the
  author lists (`cors_origins` in `src/main.py`); a wildcard is refused.
- **Create leaves a service as Sync leaves it.** Create generates the stubs,
  and they are committed with the proto (never git-ignored): `src/main.py`
  imports them, and `codefly agent ci` tests a snapshot of the new service's
  source. Sync refuses a proto companion older than the first that ships the
  Connect generator, by name.
- **Pin generator and runtime together.** The companion pins
  `protoc-gen-connectrpc`; the scaffold pins `connectrpc` to the same version.
  Generated code has changed between minor versions.
- **Say what you did not verify**, and keep it findable: an item to test later
  is an issue with a `verify:<trigger>` label (`on-deploy`, `on-browser`,
  `on-generate`, `on-release`, `on-mesh`) and a row in
  [`docs/unverified.md`](docs/unverified.md). Close the issue and delete the
  row when the trigger proves it.

## Build and test

```bash
go build ./... && go vet ./... && go mod tidy -diff
go test -short ./...    # scaffold, recipe, argv (Docker: Create generates the stubs)
go test ./...           # + the end-to-end, image and container tests (uv + Docker)
go test -race ./...
```

`TestAScaffoldedServiceServesEveryProtocolBehindTheHop` is the one that
matters: Create, Sync through the proto companion, Init with a real uv, the
scaffold's own pytest, Start with Hypercorn on both ports, then Connect (both
ports) and grpc-go calls, stamped by the authority library's `hoptest` fixture
and unstamped. `container_test.go` builds the emitted recipe with a real docker
and starts a service in the container runtime; `deployment_test.go` renders the
kustomize templates through core's conformance. The Docker ones skip without uv or Docker — a green `-short` run proves
little. Run Go tests with a throwaway `HOME`/`TMPDIR`.

## Where things live

| Path | Owns |
| --- | --- |
| `main.go` | settings, the two endpoints, advertisement, composition |
| `runtime.go` | Init/Start/Stop/Destroy, Hypercorn supervision, the lock order (`initMu -> runnerCreateMu -> runnerMu`) |
| `builder.go` | Create, Sync (companion generation into `code/src/gen`), Build, Deploy |
| `hop.go` | this agent's hop entry (Hypercorn) and policy |
| `startedartifact.go` | what a native start ran (`runtime-started-artifact/v1`) |
| `templates/factory` | the scaffold — rendered once, then the author's |
| `templates/builder`, `templates/deployment` | the image recipe and kustomize |

## Workflow

- Branch and PR; never commit to `main`. Conventional Commits for the title.
- `agent.codefly.yaml` carries the agent version; releases are tag-driven
  (`.github/workflows/releaser.yml`).
- There is no `CLAUDE.md`; if one is added, it is a one-line `@AGENTS.md` pointer.

## Upstream first

Reuse public backend APIs, generated clients, module UI kits and host primitives.
Fix shared gaps in the lowest layer that owns the behavior. Test there and
verify through a consumer. Keep domain policy local and explain any duplication.
Module playgrounds compose real services through Codefly and reuse
`PlaygroundShell` and `PlaygroundPanelHeader` from `@codefly-dev/ui/playground`.
Verify the signed-in edge flow and label simulations separately.
