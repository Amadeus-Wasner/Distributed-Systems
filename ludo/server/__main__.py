"""Start a server: python -m ludo.server [options] (spec §10)."""

from __future__ import annotations

import asyncio
import sys

from ludo.config import parse_args
from ludo.log import setup_logging
from ludo.server.node import Node


def main(argv: list[str] | None = None) -> None:
    config = parse_args(argv)
    setup_logging()
    try:
        asyncio.run(Node(config).run())
    except KeyboardInterrupt:
        sys.exit(0)


if __name__ == "__main__":
    main()
