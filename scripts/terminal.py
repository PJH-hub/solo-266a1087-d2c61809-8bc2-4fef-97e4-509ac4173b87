#!/usr/bin/env python3
"""Simulate a terminal: register over HTTP, then print every UDP packet.

Example::

    python scripts/terminal.py --id t1 --port 41001 --program 1 \
        --api http://127.0.0.1:8080

The terminal binds a local UDP port, registers it together with the minimum
send interval, and prints packets as ``seq  payload`` lines. Program changes
can be requested while it runs by pressing Enter (toggles programs 1 <-> 2).

Gateway-redial rebinding: press ``r`` + Enter. The terminal asks the API for a
one-time code and sends it back over UDP from THIS receiving socket to the
service registration port. The packet's source IP/port then becomes the new
delivery address. After a rebind, incoming program packets are shown with the
source port the service is streaming from.
"""

from __future__ import annotations

import argparse
import json
import socket
import sys
import threading
import urllib.request


def post_json(url: str, payload: dict) -> dict:
    request = urllib.request.Request(
        url,
        data=json.dumps(payload).encode(),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(request, timeout=5) as response:
        return json.loads(response.read())


def put_json(url: str, payload: dict) -> dict:
    request = urllib.request.Request(
        url,
        data=json.dumps(payload).encode(),
        headers={"Content-Type": "application/json"},
        method="PUT",
    )
    with urllib.request.urlopen(request, timeout=5) as response:
        return json.loads(response.read())


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--id", required=True)
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--program", default="1", choices=["1", "2"])
    parser.add_argument(
        "--interval", type=float, default=0.005, help="minimum seconds between sends"
    )
    parser.add_argument("--api", default="http://127.0.0.1:8080")
    parser.add_argument("--host", default=None, help="host advertised to the API")
    parser.add_argument(
        "--registration-host",
        default="127.0.0.1",
        help="host the rebinding code is sent to over UDP",
    )
    args = parser.parse_args()

    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind(("0.0.0.0", args.port))
    sock.settimeout(1.0)

    body = {
        "id": args.id,
        "port": args.port,
        "interval": args.interval,
        "program": args.program,
    }
    if args.host:
        body["host"] = args.host
    print(post_json(f"{args.api}/terminals", body))
    print(
        "listening on udp/%d; Enter switches program, 'r'+Enter rebinds this "
        "socket" % args.port
    )

    current = args.program

    def control_loop() -> None:
        nonlocal current
        for line in sys.stdin:
            command = line.strip().lower()
            if command == "r":
                try:
                    issued = post_json(
                        f"{args.api}/terminals/{args.id}/codes", {}
                    )
                except Exception as exc:  # noqa: BLE001 - demo script
                    print(f"rebind failed to fetch code: {exc}")
                    continue
                target = (
                    args.registration_host,
                    issued["registration_port"],
                )
                sock.sendto(issued["code"].encode(), target)
                print(
                    f"sent one-time code {issued['code'][:8]}... to "
                    f"{target[0]}:{target[1]} from {sock.getsockname()}"
                )
            else:
                current = "2" if current == "1" else "1"
                print(
                    put_json(
                        f"{args.api}/terminals/{args.id}/program",
                        {"program": current},
                    )
                )

    threading.Thread(target=control_loop, daemon=True).start()

    sequence = 0
    try:
        while True:
            try:
                data, addr = sock.recvfrom(65535)
            except socket.timeout:
                continue
            sequence += 1
            preview = data[:24]
            print(f"{sequence:06d}  from {addr[0]}:{addr[1]}  {preview!r}")
    except KeyboardInterrupt:
        return 0
    finally:
        sock.close()


if __name__ == "__main__":
    raise SystemExit(main())

