"""The ASGI application this service is: its Connect services, its probes and
its lifespan, on one listener.

``Server`` routes each call to the Connect application serving its procedure —
``/<package>.<Service>/<Method>``, the path Connect, gRPC-Web and gRPC all use
— and answers the two probes itself. It builds the hop's verifier before the
first call can arrive (``hop.build``) and closes it last.

Browsers: a page on another origin may call this service only when that origin
is listed in ``cors_origins``. The default is none, so a cross-origin call is
refused by the browser; list the exact origins of your front ends in
``src/main.py``. A listed origin's preflight is answered here, and its responses
carry the headers a Connect or gRPC-Web client in a browser needs to read.

It is not where the hop's admission is applied: ``codefly_hop_entry.py``, the
module hypercorn serves, wraps this application in ``src.hop.HopAdmission``,
so every procedure, including one you add here, is admitted without opting in.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Awaitable, Callable, Sequence

from src import hop

_log = logging.getLogger(__name__)

# What a browser client may send and read across origins: Connect's and
# gRPC-Web's own headers, beside whatever the preflight asks for.
CORS_METHODS = b"POST, GET"
CORS_EXPOSED = (
    b"grpc-status, grpc-message, grpc-status-details-bin, "
    b"connect-content-encoding, content-encoding"
)
# How long a browser may reuse a preflight answer.
CORS_MAX_AGE_S = 7200

# A hook run at startup or shutdown, in the order given.
Hook = Callable[[], Awaitable[None]]


class Server:
    """Serves ``services``, each a generated ``…ASGIApplication``.

    ``startup`` hooks run after the verifier is built, ``shutdown`` hooks before
    it is closed, so no hook runs while a call could be served unverified.

    ``cors_origins`` are the exact origins (``https://app.example.com``) whose
    pages may call this service from a browser. None by default.
    """

    def __init__(
        self,
        services: Sequence,
        *,
        startup: Sequence[Hook] = (),
        shutdown: Sequence[Hook] = (),
        cors_origins: Sequence[str] = (),
    ) -> None:
        if not services:
            raise ValueError("a server serves at least one Connect service")
        self._routes = {service.path: service for service in services}
        if len(self._routes) != len(services):
            raise ValueError("two services are served at the same path")
        # A procedure no service serves is answered by the first one, which
        # replies in the caller's protocol that the procedure does not exist.
        self._fallback = services[0]
        self._startup, self._shutdown = tuple(startup), tuple(shutdown)
        self._close_admission = None
        if "*" in cors_origins:
            raise ValueError(
                "cors_origins lists exact origins: a wildcard would let any page "
                "call this service with its user's Work Context"
            )
        self._cors_origins = frozenset(cors_origins)

    async def __call__(self, scope, receive, send) -> None:
        kind = scope["type"]
        if kind == "lifespan":
            await self._lifespan(receive, send)
            return
        path = scope.get("path", "")
        if kind == "http" and path in hop.OPEN_PATHS:
            await _probe(path, send)
            return
        if kind == "http":
            origin = _header(scope, b"origin")
            if origin:
                allowed = origin.decode("latin-1") in self._cors_origins
                if scope.get("method") == "OPTIONS" and _header(
                    scope, b"access-control-request-method"
                ):
                    await _preflight(scope, send, origin if allowed else None)
                    return
                if allowed:
                    send = _with_cors(send, origin)
        service, _, _ = path[1:].partition("/")
        await self._routes.get(f"/{service}", self._fallback)(scope, receive, send)

    async def _lifespan(self, receive, send) -> None:
        while True:
            message = await receive()
            if message["type"] == "lifespan.startup":
                try:
                    # First, so nothing this process serves starts before the
                    # verifier exists. It raises, and the process refuses to
                    # start, when an input is missing.
                    self._close_admission = await hop.build()
                    for hook in self._startup:
                        await hook()
                except Exception as failure:  # noqa: BLE001 - reported to the server
                    _log.exception("startup failed")
                    await send(
                        {"type": "lifespan.startup.failed", "message": str(failure)}
                    )
                    return
                await send({"type": "lifespan.startup.complete"})
            elif message["type"] == "lifespan.shutdown":
                try:
                    for hook in self._shutdown:
                        await hook()
                finally:
                    # Last, so a call still being served keeps its verifier.
                    if self._close_admission is not None:
                        await self._close_admission()
                await send({"type": "lifespan.shutdown.complete"})
                return


async def _probe(path: str, send) -> None:
    """``/health``: this process is up. ``/ready``: this replica holds trusted
    authority keys, so it can admit the calls sent to it; one that cannot
    withdraws from rotation rather than refusing every call it is given. Neither
    answer carries anything that is not already public."""
    status, body = 200, {"status": "serving"}
    if path == "/ready":
        if hop.ADMISSION.ready():
            body = {"ready": True}
        else:
            status, body = 503, {"ready": False, "reason": "keys_unavailable"}
    payload = json.dumps(body).encode()
    await send(
        {
            "type": "http.response.start",
            "status": status,
            "headers": [
                (b"content-type", b"application/json"),
                (b"content-length", str(len(payload)).encode()),
            ],
        }
    )
    await send({"type": "http.response.body", "body": payload})


def _header(scope, name: bytes) -> bytes:
    for key, value in scope.get("headers", ()):
        if key.lower() == name:
            return value
    return b""


async def _preflight(scope, send, origin: bytes | None) -> None:
    """A browser's CORS preflight: answered with headers alone for a listed
    origin, refused for any other. It carries no Work Context, and no service
    ever sees it."""
    if origin is None:
        await send(
            {
                "type": "http.response.start",
                "status": 403,
                "headers": [(b"vary", b"Origin")],
            }
        )
        await send({"type": "http.response.body", "body": b""})
        return
    headers = [
        (b"access-control-allow-origin", origin),
        (b"access-control-allow-methods", CORS_METHODS),
        (b"access-control-max-age", str(CORS_MAX_AGE_S).encode()),
        (b"vary", b"Origin"),
    ]
    requested = _header(scope, b"access-control-request-headers")
    if requested:
        headers.append((b"access-control-allow-headers", requested))
    await send({"type": "http.response.start", "status": 204, "headers": headers})
    await send({"type": "http.response.body", "body": b""})


def _with_cors(send, origin: bytes):
    """``send``, adding to the response the headers that let a listed origin's
    page read it."""

    async def sending(message) -> None:
        if message["type"] == "http.response.start":
            message = dict(message)
            message["headers"] = [
                *message.get("headers", ()),
                (b"access-control-allow-origin", origin),
                (b"access-control-expose-headers", CORS_EXPOSED),
                (b"vary", b"Origin"),
            ]
        await send(message)

    return sending
