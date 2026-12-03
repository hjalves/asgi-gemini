"""Install Twisted's asyncio reactor before anything imports the default one.

Jetforce imports ``twisted.internet.reactor`` at module import time, which
installs Twisted's platform default reactor. ASGI applications are asyncio
coroutines, so we need Twisted to run on top of an asyncio event loop instead.
This module must be imported before ``jetforce``.
"""

from __future__ import annotations

import asyncio
import sys


def install_asyncio_reactor() -> asyncio.AbstractEventLoop:
    """Install the asyncio reactor if needed and return its event loop."""
    if "twisted.internet.reactor" not in sys.modules:
        from twisted.internet import asyncioreactor

        asyncioreactor.install(asyncio.new_event_loop())

    from twisted.internet import reactor
    from twisted.internet.asyncioreactor import AsyncioSelectorReactor

    if not isinstance(reactor, AsyncioSelectorReactor):
        raise RuntimeError(
            "asgi_gemini needs Twisted's asyncio reactor, but another reactor "
            f"({type(reactor).__name__}) is already installed. Import "
            "asgi_gemini before jetforce or twisted.internet.reactor."
        )
    return reactor._asyncioEventloop  # type: ignore[attr-defined]
