"""ASGI applications used by the integration tests."""

import hashlib
import json


async def app(scope, receive, send):
    if scope["type"] == "lifespan":
        while True:
            message = await receive()
            if message["type"] == "lifespan.startup":
                scope["state"]["greeting"] = "hi from lifespan"
                await send({"type": "lifespan.startup.complete"})
            else:
                await send({"type": "lifespan.shutdown.complete"})
                return

    path = scope["path"]

    if path == "/scope":
        data = dict(scope)
        data["raw_path"] = data["raw_path"].decode()
        cert = data.pop("client_cert")
        data["client_cert_sha256"] = cert and hashlib.sha256(cert).hexdigest()
        await send({"type": "gemini.response.start", "status": 20, "meta": "application/json"})
        await send({"type": "gemini.response.body", "body": json.dumps(data).encode()})

    elif path == "/stream":
        await send({"type": "gemini.response.start", "status": 20, "meta": "text/plain"})
        for chunk in (b"one ", b"two ", b"three"):
            await send({"type": "gemini.response.body", "body": chunk, "more_body": True})
        await send({"type": "gemini.response.body", "more_body": False})

    elif path == "/big":
        await send({"type": "gemini.response.start", "status": 20, "meta": "application/octet-stream"})
        chunk = b"x" * 65536
        for _ in range(160):  # 10 MiB, enough to fill the socket buffers
            await send({"type": "gemini.response.body", "body": chunk, "more_body": True})
        await send({"type": "gemini.response.body", "body": b"END"})

    elif path == "/input":
        await send({"type": "gemini.response.start", "status": 10, "meta": "Your name?"})

    elif path == "/bad-meta":
        await send({"type": "gemini.response.start", "status": 20, "meta": "text/plain\r\nX"})

    elif path == "/crash":
        raise RuntimeError("boom")

    elif path == "/nothing":
        return

    else:
        await send({"type": "gemini.response.start", "status": 51, "meta": "Not found"})
