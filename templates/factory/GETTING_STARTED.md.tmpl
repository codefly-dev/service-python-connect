## Welcome to your Connect service!

`proto/api.proto` is the contract. `codefly sync` generates, into
`code/src/gen/` (commit it with the proto), the messages, the service base class, its ASGI application
and a typed client, through the codefly proto companion (never a local `buf`).
You implement each RPC in `code/src/service.py` and register each service in
`code/src/main.py`.

Dependency management uses [uv](https://docs.astral.sh/uv/):

- `uv sync` — install/refresh the venv from `pyproject.toml` + `uv.lock`
- `uv add <package>` — add a runtime dependency
- `uv run pytest` — run the tests (after `codefly sync`)

`codefly run service <name>` syncs, generates and serves it for you, with
Hypercorn on both endpoints: gRPC callers dial the `grpc` endpoint, browsers
and Connect clients reach the `connect` endpoint, and each answers every
protocol.

## Every call is admitted by the authority's hop

`codefly_hop_entry.py` is what Hypercorn serves: it wraps the whole application
in `src.hop.HopAdmission`, so every procedure is verified against the admission
the hop signed for it before your code runs, and refused as `unauthenticated`
in the caller's protocol otherwise. Read who a call is for from
`src.hop.CALLER.get()`, never from a header. `/health` and `/ready` are the
only paths served unauthenticated. That entry is codefly's file, rewritten on
every start; `src/hop.py` is yours, but editing it can stop the verification.

## Browsers

A page on another origin may call the service only when its exact origin is
listed in `cors_origins` in `code/src/main.py`. None is listed by default.

Your service refuses to start until the composition delivers
`authority/endpoint`, `CODEFLY__MODULE` and, outside a local run,
`hop/replay-connection`.
