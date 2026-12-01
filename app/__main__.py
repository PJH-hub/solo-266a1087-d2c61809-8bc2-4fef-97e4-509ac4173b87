"""Entry point for ``python -m app``.

Runs the FastAPI control plane and, in the same event loop, the UDP forwarding
engine. A single process is enough because the forwarder is asyncio-native.
"""

from __future__ import annotations

import logging

import uvicorn

from .config import settings_from_env
from .main import create_app


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    settings = settings_from_env()
    app = create_app(settings)
    # The UDP engine uses loop.sock_sendto and datagram endpoints driven by
    # the selector machinery; uvloop does not implement those, so pin the
    # standard-library asyncio event loop.
    uvicorn.run(
        app, host="0.0.0.0", port=8080, log_level="info", loop="asyncio"
    )


if __name__ == "__main__":
    main()
