"""Every call this service serves is admitted by the authority's hop.

The hop in front of this service checked the caller's Work Context for this
module live, signed an admission for exactly that call, and forwarded the
context it checked. This service re-checks no permission the hop decided, and
believes nothing it has not authenticated: the authority's verifier
(``codefly_hop.Verifier``) checks the admission against a hop admission key the
authority publishes in ``Keys`` — read through ``authority/endpoint``, never
configured — for exactly the procedure the call reached and this module's
audience, reserves its single-use nonce, then authenticates the forwarded Work
Context under the authority's published keys. Anything else is refused, naming
why, in the caller's own protocol. Who the call is for is then read from the
verified identity alone (``CALLER``), never from a header.

The wrap is applied by ``codefly_hop_entry.py`` — the module hypercorn serves,
written by the codefly agent and rewritten on every start — which wraps
``src.main:app`` in ``HopAdmission``, so no line in ``src/main.py`` installs
the admission and no edit there removes it. One wrap covers every protocol the
listener speaks — Connect, gRPC-Web and gRPC — because all three reach the same
ASGI application by the procedure's path. ``/health`` and ``/ready`` and a
browser's CORS preflight are the only things served unauthenticated, because
none of them is a caller. The process refuses to start without the verifier's
inputs (``build``) — the same refusal the hop makes.

**What this file cannot promise.** It is yours: rendered once and never
rewritten. The entry reads the open set and the preflight test out of it before
any module of yours is imported, and holds the wrapper function it calls, so
rebinding those after the fact changes nothing. The rest of this module is
still reachable from your own code — ``_refuse``, ``Admission.admit``, this
class's other attributes — so an edit here, or a line in ``src/main.py`` that
reaches in here, can still stop the verification. Nothing in the agent detects
that. Closing it means this class and its policy living in the pinned
``codefly_hop`` distribution instead of in your tree, which is
codefly-dev/authority's to ship; until it does, treat the paragraph above as
"the agent installs it for you", not as "you cannot take it out".



What Codefly delivers, and nothing else:

- ``authority/endpoint``: the authority interface's gRPC face, where the
  published keys are read. Dialled under the authority library's transport rule
  (TLS; plaintext only to loopback on a local run, or to an in-cluster Service
  under ``internal-transport/mesh-protected``).
- ``CODEFLY__MODULE``: the audience the authority knows this module by, which
  every admission and every Work Context must be addressed to.
- ``hop/replay-connection``: the Postgres this service reserves each
  admission's single-use nonce in, shared by every replica
  (``codefly_hop.replaypg``). A developer run (``CODEFLY__ENVIRONMENT=local``)
  reserves in this process instead. That is the only thing a local run relaxes,
  and only because the verifier itself relaxes it there.
"""

from __future__ import annotations

import asyncio
import contextvars
import json
import logging
import os
import struct
import threading
import time
from contextlib import AsyncExitStack
from urllib.parse import quote

from authority_client import host
from authority_client._gen.host.authority.v1 import authority_pb2_grpc
from codefly_hop import Expired, Reason, Replayed, Unauthenticated, Verifier
from codefly_sdk import codefly

_log = logging.getLogger(__name__)

# Where the composition says the authority answers, and whether a mutually
# authenticated mesh carries every in-cluster hop — the only way a plaintext
# endpoint is dialled off a local run.
AUTHORITY, ENDPOINT_KEY = "authority", "endpoint"
INTERNAL_TRANSPORT, MESH_PROTECTED_KEY = "internal-transport", "mesh-protected"
# Where each admission's single-use nonce is reserved, shared by every replica.
HOP, REPLAY_CONNECTION_KEY = "hop", "replay-connection"
# The resource identity Codefly injects: the audience the authority knows this
# module by.
MODULE_ENV = "CODEFLY__MODULE"
ENVIRONMENT_ENV, LOCAL_ENVIRONMENT = "CODEFLY__ENVIRONMENT", "local"

# The DEFAULT open set: the only paths served without an admission, because a
# probe is not a caller. ``codefly_hop_entry.py`` reads this once, before this
# service's own modules are imported, and the wrap it builds tests every request
# against its own copy — so adding a path here changes what a NEW process opens,
# and rebinding it later changes nothing. Adding a path publishes it to anyone
# who can reach the listener.
OPEN_PATHS = ("/health", "/ready")
# The headers a browser's CORS preflight carries, and the other thing that is
# not a caller: the browser sends it before the call it is asking about, it
# carries no Work Context — the hop signs no admission for one — and it is
# answered with headers alone by the app's own CORS layer, which claims it
# before any route sees it. An app that removes that layer answers a preflight
# from its router instead (405 for every route the scaffold ships), so a route
# that serves OPTIONS itself is the one place a preflight reaches a handler.
# Two header NAMES are all a server can see, so a non-browser caller can
# present them: this is an open shape, not an authenticated one.
PREFLIGHT_HEADERS = ("origin", "access-control-request-method")
# Who the call being served is for, as the verifier read it from the
# authenticated Work Context. A handler reads it here (``CALLER.get()``) — never
# from a header. It is set by the wrap after the admission verified, for the
# duration of the call, and read by nothing in the admission path: an earlier
# version of the FastAPI wrap skipped verification when the identity was
# already set, which let an application seed it from its own lifespan and serve
# every request unadmitted.
CALLER = contextvars.ContextVar("codefly_caller", default=None)


# How often reservations aged past their retention are removed from the shared
# store. The consumer schedules this; nothing else does.
COLLECT_EVERY_S = 60.0
# How many times the reservation table's creation is attempted, and how long to
# wait between attempts, when replicas start together (``_reservations_exist``).
MIGRATION_ATTEMPTS, MIGRATION_RETRY_S = 3, 0.2


def is_local() -> bool:
    """Whether this is the run named exactly ``local``, as the authority library
    reads it. Not ``codefly.is_local()``, which reads ``CODEFLY_ENVIRONMENT``
    (codefly-dev/sdk-python#8) and so calls a deployed run local."""
    return os.environ.get(ENVIRONMENT_ENV) == LOCAL_ENVIRONMENT


class LocalReservations:
    """Admission reservations held in this process, for a developer run only.

    It declares no ``shared``, so the verifier refuses it outside the run named
    exactly ``local`` (``replay_store_not_shared``): a captured admission would
    otherwise replay once per replica, and a restart would forget every
    reservation. That refusal is the verifier's own — this class does not decide
    where it is acceptable.
    """

    def __init__(self) -> None:
        # nonce -> the instant past which the reservation no longer has to be
        # remembered, which is what the verifier hands reserve_async.
        self._held: dict[str, float] = {}
        self._lock = threading.Lock()

    async def reserve_async(self, nonce: str, retain_until: int) -> None:
        with self._lock:
            now = time.time()
            # Nothing is kept past its retention. A reservation only has to
            # outlive the admission it belongs to — after that the admission is
            # refused as expired before its nonce is ever looked up — so holding
            # every nonce the process ever saw would grow the dict for as long
            # as the developer run lasts, with nothing to evict it.
            self._held = {
                held: until for held, until in self._held.items() if until > now
            }
            if nonce in self._held:
                raise Replayed()
            if retain_until <= now:
                raise Expired()
            self._held[nonce] = retain_until

    async def finish_async(self, nonce: str) -> None:
        # Nothing: the reservation stands until its retention passes. Finishing
        # the call must not make its single-use admission usable again, which is
        # why the nonce is not dropped here.
        return None

    async def consume_async(self, nonce: str, retain_until: int) -> None:
        await self.reserve_async(nonce, retain_until)
        await self.finish_async(nonce)


class Admission:
    """The one verification point every listener in this process admits with.

    The verifier is built at startup (``build``) and bound here. A listener that
    reaches for it before then refuses the call rather than serving it: there is
    no state of this process in which a call is served unverified.
    """

    def __init__(self) -> None:
        self._verifier: Verifier | None = None

    def bind(self, verifier: Verifier) -> None:
        self._verifier = verifier

    def release(self) -> None:
        """Forget the bound verifier; every call is then refused. Shutdown and
        tests use it — nothing serving does."""
        self._verifier = None

    @property
    def verifier(self) -> Verifier:
        if self._verifier is None:
            raise Unauthenticated(Reason.CONFIGURATION)
        return self._verifier

    def ready(self) -> bool:
        """Whether this replica holds trusted keys, as readiness asks it. Never
        ``keys_error``: a brief authority outage must not take a replica out of
        rotation while the keys it holds are still trusted."""
        return self._verifier is not None and self._verifier.ready()

    def admit(self, headers, method: str):
        """Hold the call's single-use admission while its handler runs.

        ``method`` is what the hop signed for: the full procedure
        (``/api.v1.EchoService/Echo``) for a Connect, gRPC-Web or gRPC call.
        """
        return self.verifier.admit_async(headers, method)


# The process's one admission. Every protocol the listener speaks is admitted
# with it.
ADMISSION = Admission()


async def build(admission: Admission = ADMISSION):
    """Build the verifier from what Codefly delivered and bind it.

    Raises before anything listens when an input is missing: a listener that
    cannot verify an admission must not serve. Returns what to close when the
    process stops; a failure part-way through closes what it already opened
    rather than leaving a pool or a channel behind.
    """
    endpoint = codefly.configuration(name=AUTHORITY, key=ENDPOINT_KEY)
    if not endpoint:
        raise RuntimeError(
            f"{AUTHORITY}/{ENDPOINT_KEY} is required: every call this service serves is "
            "admitted against the authority's published keys, which are read there"
        )
    audience = os.environ.get(MODULE_ENV)
    if not audience:
        raise RuntimeError(
            f"{MODULE_ENV} is required: it is the audience the authority knows this module "
            "by, which every admission and every Work Context must be addressed to"
        )
    async with AsyncExitStack() as closing:
        replay = await _replay_store(closing)
        # Refused by name on an endpoint the verifier's trust root may not be
        # read over in clear.
        channel = host.dial(
            endpoint,
            local=is_local(),
            mesh=codefly.configuration(name=INTERNAL_TRANSPORT, key=MESH_PROTECTED_KEY),
        )
        closing.callback(channel.close)
        # The keys are read on the verifier's own thread, each read bounded by
        # the library: it never fails to construct on an authority that is not
        # serving yet, and refuses every call, naming why, until they read.
        verifier = await asyncio.to_thread(
            Verifier,
            authority_pb2_grpc.AuthorityServiceStub(channel),
            audience=audience,
            replay=replay,
        )
        if not verifier.ready():
            # Not fatal: the authority may publish its hop's key after this
            # service starts, and the verifier reads again. Until then every
            # call is refused as keys_unavailable, which this line explains.
            #
            # Asked of ready(), not of keys_error: the first read can still be
            # in flight, and then no key is held and no error has been recorded
            # either — the state the warning exists for, and the one a
            # keys_error check is silent about.
            _log.warning(
                "no call can be admitted yet: the authority's keys are not held: %s",
                verifier.keys_error or "the first read has not completed",
            )

        admission.bind(verifier)
        closing.callback(admission.release)
        # Nothing failed, so the teardown is handed to the caller, which runs it
        # at shutdown: the verifier is let go first, then the channel, then the
        # store.
        return closing.pop_all().aclose


async def _replay_store(closing: AsyncExitStack):
    """The store each admission's single-use nonce is reserved in, with its
    closing pushed onto ``closing``."""
    if is_local():
        return LocalReservations()
    connection = codefly.secret(name=HOP, key=REPLAY_CONNECTION_KEY)
    if not connection:
        raise RuntimeError(
            f"{HOP}/{REPLAY_CONNECTION_KEY} is required outside a local run: an admission is "
            "single-use, so its nonce is reserved in a durable store every replica shares"
        )
    import asyncpg
    from codefly_hop import replaypg

    pool = await asyncpg.create_pool(connection)
    closing.push_async_callback(pool.close)
    await _reservations_exist(pool)
    store = replaypg.Store(pool)

    collector = asyncio.create_task(_collect(store))
    closing.callback(collector.cancel)
    return store


async def _reservations_exist(pool) -> None:
    """Make sure the store has the library's reservation table.

    The consumer owns the schema; the table and nonce namespace are the
    library's, shared with every other service reserving in this store. The
    connection therefore needs ``CREATE`` on that schema the first time any
    replica of any such service starts — grant it, or run ``replaypg.MIGRATION``
    once as a composition step, and this call finds nothing left to do.

    ``CREATE TABLE IF NOT EXISTS`` is not concurrency-safe: replicas starting
    together can all pass its existence check, and the losers raise a
    duplicate-key error on a catalog index rather than finding the table there.
    A retry is a loser reading the table a winner has now created — but
    ``IF NOT EXISTS`` does not see an uncommitted catalog row, so with several
    replicas in flight a retry can lose to the next one. Hence a few attempts,
    with a short wait between them, rather than one; past them the process
    refuses to start and the restart finds the table committed.
    """
    import asyncpg
    from codefly_hop import replaypg

    racing = (
        asyncpg.UniqueViolationError,
        asyncpg.DuplicateTableError,
        asyncpg.DuplicateObjectError,
    )
    for remaining in reversed(range(MIGRATION_ATTEMPTS)):
        try:
            await pool.execute(replaypg.MIGRATION)
            return
        except racing as lost:
            if not remaining:
                raise
            _log.info(
                "another replica is creating the admission reservations: %s", lost
            )
            await asyncio.sleep(MIGRATION_RETRY_S)


async def _collect(store) -> None:
    while True:
        await asyncio.sleep(COLLECT_EVERY_S)
        try:
            await store.collect()
        except Exception as failure:  # noqa: BLE001 - an outage refuses calls on its own
            _log.warning("hop admission reservations were not collected: %s", failure)


class HopAdmission:
    """ASGI middleware admitting every call the application serves, in every
    protocol the listener speaks.

    Pure ASGI, around the whole application: it runs before the Connect
    application routes a call, so a procedure this service does not serve is
    refused rather than answered — an unstamped caller is never told which
    procedures exist — and a service an author adds is admitted without having
    to opt in. Connect, gRPC-Web and gRPC all name the procedure as the request
    path, which is exactly what the hop signed for, so one check covers all
    three. The admission's single-use reservation is held until the response has
    been sent, and ``CALLER`` holds who the call is for while it is served.

    ``codefly_hop_entry.py`` applies it — the agent's module, around the whole
    of ``src.main:app`` — so nothing in ``src/main.py`` has to install it. The
    policy it enforces is handed in at construction and held on the instance,
    never re-read from this module, so the open set a request is tested against
    is the one the entry read before this service's modules were imported.
    """

    def __init__(
        self,
        app,
        admission: Admission = ADMISSION,
        *,
        open_paths=None,
        preflight_headers=None,
    ) -> None:
        self.app, self.admission = app, admission
        self.open_paths = frozenset(OPEN_PATHS if open_paths is None else open_paths)
        self.preflight_headers = tuple(
            PREFLIGHT_HEADERS if preflight_headers is None else preflight_headers
        )

    async def __call__(self, scope, receive, send) -> None:
        kind = scope.get("type")
        if kind not in ("http", "websocket"):
            await self.app(scope, receive, send)  # a lifespan message is not a call
            return
        path = scope.get("path", "")
        if kind == "http" and path in self.open_paths:
            await self.app(scope, receive, send)
            return
        headers = [
            (name.decode("latin-1"), value.decode("latin-1"))
            for name, value in scope.get("headers", ())
        ]
        if (
            kind == "http"
            and scope.get("method") == "OPTIONS"
            and self._is_preflight(headers)
        ):
            await self.app(scope, receive, send)
            return
        # Every call is verified, against the procedure it reached. There is no
        # state of the scope, and nothing an application can put on it, that
        # skips this.
        try:
            async with self.admission.admit(headers, path) as identity:
                token = CALLER.set(identity)
                try:
                    await self.app(scope, receive, send)
                finally:
                    CALLER.reset(token)
        except Unauthenticated as refusal:
            await _refuse(scope, send, refusal, headers)

    def _is_preflight(self, headers) -> bool:
        """Whether these headers are a browser's CORS preflight. Both names are
        required: a browser sends both on every preflight, and an OPTIONS
        carrying neither is an ordinary call that needs the hop's admission."""
        carried = {name.lower() for name, _ in headers}
        return all(header in carried for header in self.preflight_headers)


# gRPC's status for a caller the server could not authenticate, and Connect's
# name for it.
GRPC_UNAUTHENTICATED, CONNECT_UNAUTHENTICATED = 16, "unauthenticated"
# A Connect streaming body ends with one message flagged end-of-stream.
_END_STREAM = 0x02


async def _refuse(scope, send, refusal: Unauthenticated, headers=()) -> None:
    """What a refused caller is told, in its own protocol: the verifier's fixed
    code and text, which name no proof, token, digest, nonce or claim.

    The protocol is read off the request's content type, as the Connect
    application reads it, so each client library surfaces the refusal as its
    own ``unauthenticated`` error rather than as a transport failure:

    - gRPC: status 16 in the response trailers (``grpc-status``,
      ``grpc-message``), as gRPC requires — a gRPC client reads a status nowhere
      else;
    - gRPC-Web: the same status as a trailers-only response, in the headers;
    - Connect streaming: an end-of-stream message carrying the error;
    - Connect unary, and anything else: HTTP 401 with the Connect error body.

    The refusal is produced OUTSIDE the application, because the wrap is around
    the whole of it, so it carries the CORS response headers itself: without
    them a browser cannot read the status at all.
    """
    message = f"{refusal.code}: {refusal.text}"
    if scope.get("type") == "websocket":
        await send({"type": "websocket.close", "code": 1008, "reason": refusal.code})
        return
    content_type = _header(headers, "content-type").split(";")[0].strip().lower()
    cors = _cors(headers)

    if content_type.startswith("application/grpc-web"):
        status = [
            (b"grpc-status", str(GRPC_UNAUTHENTICATED).encode()),
            (b"grpc-message", quote(message, safe=" ").encode()),
        ]
        await _respond(send, 200, content_type, b"", status + cors)
        return

    if content_type.startswith("application/grpc"):
        status = [
            (b"grpc-status", str(GRPC_UNAUTHENTICATED).encode()),
            (b"grpc-message", quote(message, safe=" ").encode()),
        ]
        if "http.response.trailers" in scope.get("extensions", {}):
            await send(
                {
                    "type": "http.response.start",
                    "status": 200,
                    "headers": [(b"content-type", content_type.encode())] + cors,
                    "trailers": True,
                }
            )
            await send({"type": "http.response.body", "body": b"", "more_body": False})
            await send(
                {
                    "type": "http.response.trailers",
                    "headers": status,
                    "more_trailers": False,
                }
            )
        else:
            # A server that cannot send trailers: a trailers-only response.
            await _respond(send, 200, content_type, b"", status + cors)
        return

    error = {"code": CONNECT_UNAUTHENTICATED, "message": message}
    if content_type.startswith("application/connect+"):
        end = json.dumps({"error": error}).encode()
        body = struct.pack(">BI", _END_STREAM, len(end)) + end
        await _respond(send, 200, content_type, body, cors)
        return

    await _respond(send, 401, "application/json", json.dumps(error).encode(), cors)


async def _respond(send, status: int, content_type: str, body: bytes, extra) -> None:
    response = [
        (b"content-type", content_type.encode("latin-1")),
        (b"content-length", str(len(body)).encode()),
    ]
    response.extend(extra)
    await send({"type": "http.response.start", "status": status, "headers": response})
    await send({"type": "http.response.body", "body": body})


def _header(headers, name: str) -> str:
    for key, value in headers:
        if key.lower() == name:
            return value
    return ""


def _cors(headers):
    """The CORS response headers a cross-origin refusal carries. Echoing the
    caller's own Origin publishes nothing: the body is the fixed refusal."""
    origin = _header(headers, "origin")
    if not origin:
        return []
    return [
        (b"access-control-allow-origin", origin.encode("latin-1")),
        (b"access-control-allow-credentials", b"true"),
        (b"access-control-expose-headers", b"grpc-status, grpc-message"),
        (b"vary", b"Origin"),
    ]
