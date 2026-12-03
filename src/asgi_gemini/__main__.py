"""Command line entry point: asgi-gemini module:app [options]."""

from __future__ import annotations

import argparse
import importlib
import os
import sys

from asgi_gemini.server import run


def import_app(target: str):
    module_name, _, attr = target.partition(":")
    if not module_name or not attr:
        raise SystemExit(f"App must be given as 'module:attribute', not {target!r}")
    sys.path.insert(0, os.getcwd())
    module = importlib.import_module(module_name)
    app = module
    for part in attr.split("."):
        app = getattr(app, part)
    return app


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        prog="asgi-gemini", description="Serve an ASGI application over Gemini."
    )
    parser.add_argument("app", help="ASGI application, as module:attribute")
    parser.add_argument("--host", default="127.0.0.1", help="address to bind")
    parser.add_argument("--port", type=int, default=1965, help="port to bind")
    parser.add_argument(
        "--hostname", default="localhost", help="server hostname (for ad-hoc certs)"
    )
    parser.add_argument("--tls-certfile", help="server TLS certificate file")
    parser.add_argument("--tls-keyfile", help="server TLS private key file")
    parser.add_argument("--tls-cafile", help="CA file for verifying client certs")
    parser.add_argument("--tls-capath", help="CA directory for verifying client certs")
    parser.add_argument("--root-path", default="", help="root path the app is mounted at")
    parser.add_argument(
        "--lifespan", choices=["auto", "on", "off"], default="auto",
        help="ASGI lifespan support (default: auto)",
    )
    parser.add_argument(
        "--proxy-protocol", action="store_true", help="accept HAProxy PROXY headers"
    )
    args = parser.parse_args(argv)

    run(
        import_app(args.app),
        host=args.host,
        port=args.port,
        hostname=args.hostname,
        certfile=args.tls_certfile,
        keyfile=args.tls_keyfile,
        cafile=args.tls_cafile,
        capath=args.tls_capath,
        root_path=args.root_path,
        lifespan=args.lifespan,
        proxy_protocol=args.proxy_protocol,
    )


if __name__ == "__main__":
    main()
