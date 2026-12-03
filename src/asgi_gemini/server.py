"""An ASGI server for the Gemini protocol, built on Jetforce.

Implements the "Gemini ASGI Message Format" described in spec.gmi. Jetforce
provides the TLS setup (including self-signed client certificates), request
line parsing, the request timeout and access logging. This module replaces
Jetforce's WSGI-like application interface with ASGI.
"""

from __future__ import annotations

from asgi_gemini._reactor import install_asyncio_reactor

_loop = install_asyncio_reactor()

import asyncio  # noqa: E402
import signal  # noqa: E402
import traceback  # noqa: E402
import typing  # noqa: E402
import urllib.parse  # noqa: E402

from cryptography.hazmat.primitives.serialization import Encoding  # noqa: E402
from jetforce.protocol import GeminiProtocol  # noqa: E402
from jetforce.server import GeminiServer  # noqa: E402
from twisted.internet import reactor  # noqa: E402
from twisted.internet.defer import Deferred  # noqa: E402
from twisted.internet.interfaces import IPushProducer  # noqa: E402
from twisted.internet.protocol import connectionDone  # noqa: E402
from twisted.python.failure import Failure  # noqa: E402
from zope.interface import implementer  # noqa: E402

ASGI_VERSION = {"version": "3.0", "spec_version": "1.0"}
MAX_META_BYTES = 1024

Scope = dict[str, typing.Any]
Message = dict[str, typing.Any]
Receive = typing.Callable[[], typing.Awaitable[Message]]
Send = typing.Callable[[Message], typing.Awaitable[None]]
ASGIApp = typing.Callable[[Scope, Receive, Send], typing.Awaitable[None]]


class ClientDisconnected(OSError):
    """Raised from send() when the client went away before the response ended."""


class _State:
    START = "start"  # waiting for gemini.response.start
    BODY = "body"  # 2x response started, waiting for body messages
    COMPLETE = "complete"  # response finished; no more sends allowed


@implementer(IPushProducer)
class _FlowControl:
    """Lets send() wait while the transport's write buffer is full."""

    def __init__(self) -> None:
        self._writable = asyncio.Event()
        self._writable.set()

    def pauseProducing(self) -> None:
        self._writable.clear()

    def resumeProducing(self) -> None:
        self._writable.set()

    def stopProducing(self) -> None:
        self._writable.set()

    async def drain(self) -> None:
        await self._writable.wait()


class ASGIGeminiProtocol(GeminiProtocol):
    """Handles one Gemini request by calling an ASGI application."""

    server: ASGIGeminiServer

    def __init__(self, server: ASGIGeminiServer, app: ASGIApp):
        super().__init__(server, app)  # type: ignore[arg-type]
        self.asgi_app = app
        self.task: asyncio.Task | None = None
        self._state = _State.START
        self._client_gone = False
        self._disconnected = asyncio.Event()
        self._flow = _FlowControl()

    # -- Twisted callbacks -------------------------------------------------

    def connectionMade(self) -> None:
        super().connectionMade()
        self.transport.registerProducer(self._flow, True)

    def connectionLost(self, reason: Failure = connectionDone) -> None:
        # Unlike Jetforce, don't cancel the application: per the spec it
        # learns about the disconnect from receive() or from send() raising.
        self.setTimeout(None)
        if self._state != _State.COMPLETE:
            self._client_gone = True
        self._flow.stopProducing()
        self._disconnected.set()

    def lineReceived(self, line: bytes) -> None:  # type: ignore[override]
        self.setTimeout(None)
        if self.task is not None:
            return  # Gemini requests are a single line; ignore anything else
        self.request = line
        self.task = self.server.loop.create_task(self._handle_request())

    def finish_connection(self) -> None:
        # A streaming producer can hold up loseConnection; release it first.
        try:
            self.transport.unregisterProducer()
        except Exception:
            pass
        super().finish_connection()

    # -- Request handling --------------------------------------------------

    async def _handle_request(self) -> None:
        try:
            self.parse_header()
            scope = self.build_scope()
        except Exception:
            self.server.log_message(traceback.format_exc())
            self._write_status_line(59, "Malformed request")
            self._complete()
            self.log_request()
            return

        try:
            await self.asgi_app(scope, self.receive, self.send)
        except Exception:
            self.server.log_message(traceback.format_exc())
            self._app_failed()
        except asyncio.CancelledError:
            self._app_failed()
            raise
        else:
            if self._state == _State.START:
                self.server.log_message(
                    "ASGI application returned without sending a response"
                )
                self._app_failed()
            elif self._state == _State.BODY:
                self.server.log_message(
                    "ASGI application returned without completing the response"
                )
        finally:
            self._complete()
            self.log_request()

    def _app_failed(self) -> None:
        # Before the response starts we can still tell the client; after a
        # 2x start, Gemini has no way to signal an error, so just close.
        if self._state == _State.START and not self._client_gone:
            self._write_status_line(42, "Internal server error")

    def build_scope(self) -> Scope:
        parts = urllib.parse.urlsplit(self.url)
        if not parts.scheme or not parts.netloc:
            raise ValueError(f"Request URL is not absolute: {self.url!r}")
        if parts.username is not None or parts.password is not None:
            raise ValueError("Request URL must not contain userinfo")
        if "#" in self.url:
            raise ValueError("Request URL must not contain a fragment")

        return {
            "type": "gemini",
            "asgi": dict(ASGI_VERSION),
            "url": self.url,
            "scheme": parts.scheme,
            "netloc": parts.netloc,
            "path": urllib.parse.unquote(parts.path),
            "raw_path": parts.path.encode("utf-8"),
            "query": parts.query,
            "root_path": self.server.root_path,
            "client": _address(self.transport.getPeer()),
            "server": _address(self.transport.getHost()),
            "server_name": self._server_name(),
            "client_cert": self._client_cert(),
            "state": dict(self.server.lifespan.state),
        }

    def _server_name(self) -> str | None:
        try:
            name = self.transport.getHandle().get_servername()
        except AttributeError:
            return None  # not a TLS transport
        return name.decode("ascii", "replace") if name else None

    def _client_cert(self) -> bytes | None:
        try:
            cert = self.transport.getPeerCertificate()
        except AttributeError:
            return None  # not a TLS transport
        if cert is None:
            return None
        return cert.to_cryptography().public_bytes(Encoding.DER)

    # -- ASGI callables ----------------------------------------------------

    async def receive(self) -> Message:
        await self._disconnected.wait()
        return {"type": "gemini.disconnect"}

    async def send(self, message: Message) -> None:
        message_type = message.get("type")

        if self._state == _State.COMPLETE and not self._client_gone:
            raise RuntimeError(
                f"Cannot send {message_type!r}: the response is already complete"
            )
        if self._client_gone:
            raise ClientDisconnected("Client disconnected")

        if message_type == "gemini.response.start":
            if self._state != _State.START:
                raise RuntimeError("The response has already started")
            status, meta = _validate_start(message)
            self._write_status_line(status, meta)
            if 20 <= status <= 29:
                self._state = _State.BODY
            else:
                self._complete()
            await self._flow.drain()

        elif message_type == "gemini.response.body":
            if self._state != _State.BODY:
                raise RuntimeError(
                    "gemini.response.body is only valid after a 2x "
                    "gemini.response.start"
                )
            body = message.get("body", b"")
            if not isinstance(body, (bytes, bytearray, memoryview)):
                raise TypeError(f"body must be bytes, not {type(body).__name__}")
            if body:
                self.response_size += len(body)
                self.transport.write(bytes(body))
            if not message.get("more_body", False):
                self._complete()
            await self._flow.drain()

        else:
            raise ValueError(f"Unknown message type: {message_type!r}")

    # -- Helpers -----------------------------------------------------------

    def _write_status_line(self, status: int, meta: str) -> None:
        self.status = status
        self.meta = meta
        data = f"{status} {meta}\r\n".encode()
        self.response_size += len(data)
        self.transport.write(data)

    def _complete(self) -> None:
        if self._state == _State.COMPLETE:
            return
        self._state = _State.COMPLETE
        self.finish_connection()


def _validate_start(message: Message) -> tuple[int, str]:
    status = message.get("status")
    if type(status) is not int or not 10 <= status <= 69:
        raise ValueError(f"status must be an int from 10 to 69, got {status!r}")
    meta = message.get("meta")
    if not isinstance(meta, str):
        raise TypeError(f"meta must be a str, not {type(meta).__name__}")
    if "\r" in meta or "\n" in meta:
        raise ValueError("meta must not contain CR or LF characters")
    if len(meta.encode("utf-8")) > MAX_META_BYTES:
        raise ValueError(f"meta must not exceed {MAX_META_BYTES} bytes in UTF-8")
    return status, meta


def _address(addr: typing.Any) -> list[typing.Any] | None:
    if hasattr(addr, "host") and hasattr(addr, "port"):
        return [addr.host, addr.port]
    if hasattr(addr, "name"):  # UNIX socket
        name = addr.name
        if isinstance(name, bytes):
            name = name.decode("utf-8", "replace")
        return [name, None]
    return None


class LifespanError(RuntimeError):
    pass


class Lifespan:
    """Runs the ASGI lifespan protocol for one application.

    mode is "auto" (use lifespan if the app supports it), "on" (fail if it
    does not) or "off" (never send lifespan events).
    """

    def __init__(self, app: ASGIApp, mode: str, log: typing.Callable[[str], None]):
        if mode not in ("auto", "on", "off"):
            raise ValueError(f"lifespan must be 'auto', 'on' or 'off', not {mode!r}")
        self.app = app
        self.mode = mode
        self.log = log
        self.state: dict[str, typing.Any] = {}
        self._queue: asyncio.Queue[Message] = asyncio.Queue()
        self._events: dict[str, asyncio.Future[Message]] = {}
        self._task: asyncio.Task | None = None
        self._supported = mode != "off"

    async def startup(self) -> None:
        if not self._supported:
            return
        loop = asyncio.get_running_loop()
        self._events = {
            "startup": loop.create_future(),
            "shutdown": loop.create_future(),
        }
        scope = {"type": "lifespan", "asgi": dict(ASGI_VERSION), "state": self.state}
        self._task = loop.create_task(self._run(scope))
        await self._queue.put({"type": "lifespan.startup"})
        result = await self._events["startup"]
        if result["type"] == "unsupported":
            return
        if result["type"] == "lifespan.startup.failed":
            raise LifespanError(f"Startup failed: {result.get('message', '')}")

    async def shutdown(self) -> None:
        if not self._supported or self._task is None:
            return
        await self._queue.put({"type": "lifespan.shutdown"})
        result = await self._events["shutdown"]
        if result["type"] == "lifespan.shutdown.failed":
            self.log(f"Lifespan shutdown failed: {result.get('message', '')}")

    async def _run(self, scope: Scope) -> None:
        try:
            await self.app(scope, self._queue.get, self._send)
        except Exception:
            if self._events["startup"].done():
                self.log(traceback.format_exc())
            else:
                self._startup_not_completed(traceback.format_exc())
        else:
            if not self._events["startup"].done():
                self._startup_not_completed(
                    "ASGI application returned without completing lifespan startup"
                )
        finally:
            for name in self._events:
                self._resolve(name, {"type": f"lifespan.{name}.failed"})

    def _startup_not_completed(self, detail: str) -> None:
        """The app raised or returned before finishing lifespan startup."""
        if self.mode == "on":
            self.log(detail)
            self._resolve(
                "startup",
                {
                    "type": "lifespan.startup.failed",
                    "message": "the application does not support lifespan",
                },
            )
        else:
            self.log("ASGI lifespan not supported by the application")
            self._supported = False
            self._resolve("startup", {"type": "unsupported"})

    async def _send(self, message: Message) -> None:
        kind = message["type"]
        if kind.startswith("lifespan.startup."):
            self._resolve("startup", message)
        elif kind.startswith("lifespan.shutdown."):
            self._resolve("shutdown", message)
        else:
            raise ValueError(f"Unknown lifespan message type: {kind!r}")

    def _resolve(self, name: str, message: Message) -> None:
        future = self._events.get(name)
        if future is not None and not future.done():
            future.set_result(message)


class ASGIGeminiServer(GeminiServer):
    """A Jetforce Gemini server that serves an ASGI application."""

    protocol_class = ASGIGeminiProtocol  # type: ignore[assignment]

    def __init__(
        self,
        app: ASGIApp,
        *,
        root_path: str = "",
        lifespan: str = "auto",
        **kwargs: typing.Any,
    ):
        kwargs.setdefault("reactor", reactor)
        super().__init__(app, **kwargs)  # type: ignore[arg-type]
        self.loop = _loop
        self.root_path = root_path
        self.lifespan = Lifespan(app, lifespan, self.log_message)
        self._stopping = False

    def buildProtocol(self, addr: typing.Any) -> ASGIGeminiProtocol:
        return ASGIGeminiProtocol(self, self.app)  # type: ignore[arg-type]

    async def _startup(self) -> None:
        try:
            await self.lifespan.startup()
        except LifespanError as e:
            self.log_message(str(e))
            self.reactor.stop()
            return
        self.initialize()

    def run(self, install_signal_handlers: bool = True) -> None:
        """Start the server and block until the reactor stops.

        Pass install_signal_handlers=False to run outside the main thread
        (e.g. under Django's auto-reloader). Python only allows signal
        handlers in the main thread, so the caller then has to stop the server
        itself, with reactor.callFromThread(reactor.stop) or by exiting.
        """
        self.log_message(f"Server hostname is {self.hostname}")
        if self.use_tls:
            self.log_message(f"TLS certificate file: {self.certfile}")
        else:
            self.log_message("TLS is disabled")

        def start() -> Deferred:
            return Deferred.fromFuture(self.loop.create_task(self._startup()))

        def stop() -> Deferred:
            return Deferred.fromFuture(self.loop.create_task(self.lifespan.shutdown()))

        self.reactor.callWhenRunning(start)
        self.reactor.addSystemEventTrigger("before", "shutdown", stop)

        # Twisted's own signal handling on the asyncio reactor calls stop()
        # twice on SIGTERM and logs ReactorNotRunning, so handle signals here.
        twisted_handlers = False
        if install_signal_handlers:
            try:
                for sig in (signal.SIGINT, signal.SIGTERM):
                    self.loop.add_signal_handler(sig, self._stop_once)
            except (NotImplementedError, RuntimeError):
                twisted_handlers = True  # e.g. Windows: use Twisted's handlers
        self.reactor.run(installSignalHandlers=twisted_handlers)

    def _stop_once(self) -> None:
        if self.reactor.running and not self._stopping:
            self._stopping = True
            self.log_message("Shutting down")
            self.reactor.stop()


def run(
    app: ASGIApp, *, install_signal_handlers: bool = True, **kwargs: typing.Any
) -> None:
    """Serve an ASGI application over Gemini until interrupted.

    Keyword arguments are passed to ASGIGeminiServer: host, port, hostname,
    certfile, keyfile, cafile, capath, proxy_protocol, use_tls, root_path and
    lifespan. Pass install_signal_handlers=False when calling from a thread
    other than the main one; see ASGIGeminiServer.run.
    """
    ASGIGeminiServer(app, **kwargs).run(install_signal_handlers=install_signal_handlers)
