#!/usr/bin/env python3
"""Feed test datagrams into the forwarder's ingest ports.

Examples::

    # 100 packets, 10 ms apart, into program 1
    python scripts/feed.py --program 1 --count 100 --gap 0.01

    # one packet with explicit bytes
    python scripts/feed.py --program 2 --data "hello"

The payload of every packet is ``f"{prefix}{seq:08d}"`` unless ``--data`` is
given, which makes ordering and loss easy to inspect on the terminal side.
"""

from __future__ import annotations

import argparse
import socket
import time


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--program", choices=["1", "2"], default="1")
    parser.add_argument("--port", type=int, default=None)
    parser.add_argument("--count", type=int, default=10)
    parser.add_argument("--gap", type=float, default=0.02)
    parser.add_argument("--prefix", default=None)
    parser.add_argument("--data", default=None)
    args = parser.parse_args()

    port = args.port
    if port is None:
        port = 50001 if args.program == "1" else 50002

    target = (args.host, port)
    prefix = args.prefix or f"p{args.program}-"
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        for sequence in range(args.count):
            if args.data is not None:
                payload = args.data.encode()
            else:
                payload = f"{prefix}{sequence:08d}".encode()
            sock.sendto(payload, target)
            print(f"-> {target} {payload!r}")
            if args.gap and sequence + 1 < args.count:
                time.sleep(args.gap)
    finally:
        sock.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
