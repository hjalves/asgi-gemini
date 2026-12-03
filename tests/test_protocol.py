"""Unit tests for the send/receive state machine, using a fake transport."""

import asyncio
import types

import pytest
from twisted.internet.error import ConnectionDone
from twisted.internet.testing import StringTransport
from twisted.python.failure import Failure

from asgi_gemini.server import (
    ASGIGeminiProtocol,
    ClientDisconnected,
    Lifespan,
    LifespanError,
)


class FakeServer:
    root_path = ""

    def __init__(self, loop):
        self.loop = loop
        self.lifespan = types.SimpleNamespace(state={"key": "value"})
        self.logs = []

    def log_message(self, message):
        self.logs.append(message)

    def log_access(self, message):
        pass


async def serve(app, request=b"gemini://example.com/x"):
    """Run one request through the protocol and return (protocol, transport)."""
    server = FakeServer(asyncio.get_running_loop())
    protocol = ASGIGeminiProtocol(server, app)
    transport = StringTransport()
    protocol.makeConnection(transport)
    protocol.dataReceived(request + b"\r\n")
    await protocol.task
    return protocol, transport


def start(status, meta):
    return {"type": "gemini.response.start", "status": status, "meta": meta}


def body(data=b"", more=False):
    return {"type": "gemini.response.body", "body": data, "more_body": more}


async def test_success_response_is_written_and_closed():
    async def app(scope, receive, send):
        await send(start(20, "text/gemini"))
        await send(body(b"hello ", more=True))
        await send(body(b"world"))

    _, transport = await serve(app)
    assert transport.value() == b"20 text/gemini\r\nhello world"
    assert transport.disconnecting


async def test_non_success_start_completes_response():
    errors = []

    async def app(scope, receive, send):
        await send(start(10, "Name?"))
        try:
            await send(body(b"oops"))
        except RuntimeError as e:
            errors.append(e)

    _, transport = await serve(app)
    assert transport.value() == b"10 Name?\r\n"
    assert transport.disconnecting
    assert len(errors) == 1


async def test_send_after_complete_raises():
    errors = []

    async def app(scope, receive, send):
        await send(start(20, "text/plain"))
        await send(body(b"done"))
        for message in (body(b"more"), start(20, "text/plain")):
            try:
                await send(message)
            except RuntimeError as e:
                errors.append(e)

    await serve(app)
    assert len(errors) == 2


async def test_body_before_start_raises_and_becomes_42():
    async def app(scope, receive, send):
        await send(body(b"x"))

    _, transport = await serve(app)
    assert transport.value().startswith(b"42 ")


@pytest.mark.parametrize(
    "status, meta",
    [
        (9, "x"),
        (70, "x"),
        (True, "x"),
        ("20", "x"),
        (20, "a\nb"),
        (20, "a\rb"),
        (20, "é" * 513),  # 1026 bytes in UTF-8
        (20, None),
    ],
)
async def test_invalid_start_raises_and_sends_nothing(status, meta):
    errors = []

    async def app(scope, receive, send):
        try:
            await send(start(status, meta))
        except (ValueError, TypeError) as e:
            errors.append(e)
        await send(start(40, "fallback"))

    _, transport = await serve(app)
    assert errors
    assert transport.value() == b"40 fallback\r\n"


async def test_meta_of_exactly_1024_bytes_is_allowed():
    meta = "a" * 1024

    async def app(scope, receive, send):
        await send(start(30, meta))

    _, transport = await serve(app)
    assert transport.value() == f"30 {meta}\r\n".encode()


async def test_app_exception_before_start_sends_42():
    async def app(scope, receive, send):
        raise RuntimeError("boom")

    protocol, transport = await serve(app)
    assert transport.value() == b"42 Internal server error\r\n"
    assert any("boom" in log for log in protocol.server.logs)


async def test_app_exception_after_success_start_just_closes():
    async def app(scope, receive, send):
        await send(start(20, "text/plain"))
        await send(body(b"partial", more=True))
        raise RuntimeError("boom")

    _, transport = await serve(app)
    assert transport.value() == b"20 text/plain\r\npartial"
    assert transport.disconnecting


async def test_app_returning_without_response_sends_42():
    async def app(scope, receive, send):
        pass

    _, transport = await serve(app)
    assert transport.value() == b"42 Internal server error\r\n"


async def test_client_disconnect_makes_send_raise_and_receive_return():
    events = {}

    async def app(scope, receive, send):
        await send(start(20, "text/plain"))
        events["message"] = await receive()
        try:
            await send(body(b"late", more=True))
        except ClientDisconnected as e:
            events["error"] = e

    server = FakeServer(asyncio.get_running_loop())
    protocol = ASGIGeminiProtocol(server, app)
    protocol.makeConnection(StringTransport())
    protocol.dataReceived(b"gemini://example.com/\r\n")
    await asyncio.sleep(0)
    protocol.connectionLost(Failure(ConnectionDone()))
    await protocol.task

    assert events["message"] == {"type": "gemini.disconnect"}
    assert isinstance(events["error"], OSError)


async def test_scope_contents():
    seen = {}

    async def app(scope, receive, send):
        seen.update(scope)
        await send(start(51, "Not found"))

    await serve(app, b"gemini://example.com:1965/caf%C3%A9/a%20b?x%20y=1")
    assert seen["type"] == "gemini"
    assert seen["asgi"] == {"version": "3.0", "spec_version": "1.0"}
    assert seen["url"] == "gemini://example.com:1965/caf%C3%A9/a%20b?x%20y=1"
    assert seen["scheme"] == "gemini"
    assert seen["netloc"] == "example.com:1965"
    assert seen["path"] == "/café/a b"
    assert seen["raw_path"] == b"/caf%C3%A9/a%20b"
    assert seen["query"] == "x%20y=1"
    assert seen["root_path"] == ""
    assert seen["client"] == ["192.168.1.1", 54321]
    assert seen["server"] == ["10.0.0.1", 12345]
    assert seen["server_name"] is None
    assert seen["client_cert"] is None
    assert seen["state"] == {"key": "value"}


async def test_scope_state_is_a_copy():
    async def app(scope, receive, send):
        scope["state"]["key"] = "changed"
        await send(start(51, "Not found"))

    protocol, _ = await serve(app)
    assert protocol.server.lifespan.state == {"key": "value"}


@pytest.mark.parametrize(
    "request_line",
    [
        b"/relative/path",
        b"gemini://user@example.com/",
        b"gemini://example.com/#fragment",
        b"gemini://example.com/" + b"a" * 1024,
        b"gemini://example.com/\xff",
    ],
)
async def test_malformed_requests_get_59(request_line):
    called = []

    async def app(scope, receive, send):
        called.append(scope)

    _, transport = await serve(app, request_line)
    assert transport.value() == b"59 Malformed request\r\n"
    assert not called


async def test_lifespan_startup_and_shutdown_share_state():
    log = []

    async def app(scope, receive, send):
        assert scope["type"] == "lifespan"
        while True:
            message = await receive()
            log.append(message["type"])
            if message["type"] == "lifespan.startup":
                scope["state"]["db"] = "connected"
                await send({"type": "lifespan.startup.complete"})
            else:
                await send({"type": "lifespan.shutdown.complete"})
                return

    lifespan = Lifespan(app, "auto", print)
    await lifespan.startup()
    assert lifespan.state == {"db": "connected"}
    await lifespan.shutdown()
    assert log == ["lifespan.startup", "lifespan.shutdown"]


async def test_lifespan_auto_tolerates_unsupported_app():
    async def app(scope, receive, send):
        raise ValueError("only gemini supported")

    lifespan = Lifespan(app, "auto", lambda m: None)
    await lifespan.startup()
    await lifespan.shutdown()


async def test_lifespan_on_requires_support():
    async def app(scope, receive, send):
        raise ValueError("only gemini supported")

    lifespan = Lifespan(app, "on", lambda m: None)
    with pytest.raises(LifespanError):
        await lifespan.startup()


async def test_lifespan_startup_failed():
    async def app(scope, receive, send):
        await receive()
        await send({"type": "lifespan.startup.failed", "message": "no db"})

    lifespan = Lifespan(app, "auto", lambda m: None)
    with pytest.raises(LifespanError, match="no db"):
        await lifespan.startup()


async def test_lifespan_auto_tolerates_app_returning_early():
    async def app(scope, receive, send):
        if scope["type"] == "lifespan":
            return

    lifespan = Lifespan(app, "auto", lambda m: None)
    await lifespan.startup()
    await lifespan.shutdown()


async def test_lifespan_on_rejects_app_returning_early():
    async def app(scope, receive, send):
        return

    lifespan = Lifespan(app, "on", lambda m: None)
    with pytest.raises(LifespanError, match="does not support lifespan"):
        await lifespan.startup()
