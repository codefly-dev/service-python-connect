# service-python-connect

The Codefly agent for proto-first Python services on
[ConnectRPC for Python](https://github.com/connectrpc/connect-python).

- **Schema first.** `proto/api.proto` is the contract. `codefly sync` generates
  the messages, the service base class you subclass, its ASGI application and
  a typed client — through Codefly's proto companion, pinned, never a local buf.
- **One process, every protocol.** Hypercorn serves the application on the
  service's `grpc` and `connect` endpoints; each answers Connect and gRPC-Web
  (HTTP/1.1, HTTP/2) and native gRPC (HTTP/2 cleartext), so Go services call it
  with connect-go or grpc-go, browsers with connect-web, and `curl` with JSON.
- **Admitted by the hop.** Every call is verified against the procedure the
  authority's hop signed for it, and refused as `unauthenticated` in the
  caller's own protocol otherwise.

```python
# code/src/service.py
from src.gen.api_connect import EchoService
from src.gen.api_pb2 import EchoRequest, EchoResponse
from src.hop import CALLER


class Echo(EchoService):
    async def echo(self, request: EchoRequest, ctx) -> EchoResponse:
        return EchoResponse(message=request.message, owner=CALLER.get().owner)
```

See [AGENTS.md](AGENTS.md) for how the agent is built and tested.
