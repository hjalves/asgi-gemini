# asgi-gemini

An ASGI server for the [Gemini protocol](https://geminiprotocol.net/), built on
[Jetforce](https://github.com/michael-lazar/jetforce). It implements the message
format described in [spec.gmi](spec.gmi).

## Usage

```sh
uv run asgi-gemini examples.hello:app
```

Then open `gemini://localhost/` in a Gemini client. Without `--tls-certfile`,
Jetforce generates a self-signed certificate for `--hostname`.

Options: `--host`, `--port`, `--hostname`, `--tls-certfile`, `--tls-keyfile`,
`--tls-cafile`, `--tls-capath`, `--root-path`, `--lifespan auto|on|off`,
`--proxy-protocol`.

From Python:

```python
from asgi_gemini import run
run(app, port=1965, hostname="example.com", certfile="cert.pem", keyfile="key.pem")
```

## Notes

- Twisted runs on its asyncio reactor so ASGI apps can use asyncio. Import
  `asgi_gemini` before `jetforce` or `twisted.internet.reactor`, or the
  default reactor gets installed first and startup fails with an error.
- Self-signed client certificates are accepted; the DER bytes are in
  `scope["client_cert"]`. Deciding whether to trust them is up to the app.
- To run the server outside the main thread (for example under Django's
  auto-reloader), call `run(app, install_signal_handlers=False)`; Python only
  allows signal handlers in the main thread.
- A client disconnect does not cancel the app: `receive()` returns
  `gemini.disconnect` and `send()` raises `asgi_gemini.ClientDisconnected`
  (an `OSError`).

## Tests

```sh
uv run pytest
```
