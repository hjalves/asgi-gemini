"""Run the server in a non-main thread, as Django's auto-reloader does."""

import sys
import threading
import time


async def app(scope, receive, send):
    if scope["type"] == "lifespan":
        return
    await send({"type": "gemini.response.start", "status": 20, "meta": "text/plain"})
    await send({"type": "gemini.response.body", "body": b"from a thread"})


def serve():
    from asgi_gemini import run

    run(app, port=int(sys.argv[1]), install_signal_handlers=False)


if __name__ == "__main__":
    threading.Thread(target=serve, daemon=True).start()
    time.sleep(60)
