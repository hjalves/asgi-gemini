"""A small Gemini ASGI application.

Run it with:  uv run asgi-gemini examples.hello:app
Then visit:   gemini://localhost/
"""

import asyncio
import hashlib
import urllib.parse


async def app(scope, receive, send):
    if scope["type"] == "lifespan":
        await lifespan(scope, receive, send)
        return

    path = scope["path"][len(scope["root_path"]) :] or "/"

    if path == "/":
        await respond(send, 20, "text/gemini; charset=utf-8", INDEX)

    elif path == "/greet":
        if not scope["query"]:
            await respond(send, 10, "What is your name?")
        else:
            name = urllib.parse.unquote(scope["query"])
            await respond(send, 20, "text/gemini", f"# Hello, {name}!\n")

    elif path == "/whoami":
        cert = scope["client_cert"]
        if cert is None:
            await respond(send, 60, "Please present a client certificate")
        else:
            fingerprint = hashlib.sha256(cert).hexdigest()
            await respond(send, 20, "text/gemini", f"Your fingerprint: {fingerprint}\n")

    elif path == "/count":
        # Stream the body slowly, stopping if the client goes away.
        await send({"type": "gemini.response.start", "status": 20, "meta": "text/plain"})
        for i in range(1, 6):
            await send({"type": "gemini.response.body", "body": f"{i}\n".encode(), "more_body": True})
            await asyncio.sleep(0.5)
        await send({"type": "gemini.response.body", "body": b"done\n"})

    elif path == "/uptime":
        started = scope["state"]["started"]
        elapsed = asyncio.get_running_loop().time() - started
        await respond(send, 20, "text/plain", f"Up for {elapsed:.1f} seconds\n")

    else:
        await respond(send, 51, "Not found")


async def respond(send, status, meta, body=None):
    await send({"type": "gemini.response.start", "status": status, "meta": meta})
    if 20 <= status <= 29:
        await send({"type": "gemini.response.body", "body": (body or "").encode()})


async def lifespan(scope, receive, send):
    while True:
        message = await receive()
        if message["type"] == "lifespan.startup":
            scope["state"]["started"] = asyncio.get_running_loop().time()
            await send({"type": "lifespan.startup.complete"})
        elif message["type"] == "lifespan.shutdown":
            await send({"type": "lifespan.shutdown.complete"})
            return


INDEX = """\
# Gemini ASGI demo

=> /greet Say hello (input prompt)
=> /whoami Show your client certificate fingerprint
=> /count Streamed response
=> /uptime Uptime (lifespan state)
"""
