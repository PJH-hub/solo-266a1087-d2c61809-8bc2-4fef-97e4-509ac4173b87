#!/usr/bin/env python3
"""End-to-end demo of gateway-redial rebinding over the real service.

Everything uses only the Python standard library. Run the service first,
either with ``docker compose up`` or with ``python -m app``::

    python scripts/rebind_demo.py --api http://127.0.0.1:8080

The script acts as one terminal and walks through:

1. register a terminal on UDP socket A (the "old" external address);
2. confirm program packets arrive on socket A;
3. POST /terminals/{id}/codes to fetch a one-time rebinding code;
4. simulate a gateway redial: open UDP socket B and send the code from it to
   the service registration port -- the packet source becomes the new address;
5. confirm subsequent program packets arrive on socket B, from the
   registration port, while socket A receives nothing;
6. prove the code is one-time: replaying it changes nothing;
7. fetch a second code, let the first one be superseded, and show the stale
   ("late") code is rejected.

Exit code is non-zero if any invariant does not hold.
"""

from __future__ import annotations

import argparse
import json
import socket
import sys
import time
import urllib.error
import urllib.request


def http_json(method: str, url: str, payload: dict | None = None) -> tuple[int, dict]:
    data = None if payload is None else json.dumps(payload).encode()
    request = urllib.request.Request(
        url,
        data=data,
        headers={"Content-Type": "application/json"},
        method=method,
    )
    try:
        with urllib.request.urlopen(request, timeout=5) as response:
            body = response.read()
            return response.status, json.loads(body) if body else {}
    except urllib.error.HTTPError as exc:
        body = exc.read()
        return exc.code, json.loads(body) if body else {}


def make_udp_socket() -> socket.socket:
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    # A short timeout lets the demo poll instead of blocking forever.
    sock.settimeout(0.5)
    return sock


def recv_or_none(sock: socket.socket) -> tuple[bytes, tuple] | None:
    try:
        return sock.recvfrom(65535)
    except socket.timeout:
        return None


def wait_for_packet(
    sock: socket.socket, label: str, timeout: float = 5.0
) -> tuple[bytes, tuple]:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        packet = recv_or_none(sock)
        if packet is not None:
            data, addr = packet
            print(f"  [{label}] received {data!r} from {addr[0]}:{addr[1]}")
            return packet
    raise AssertionError(f"[{label}] no packet within {timeout}s")


def assert_silent(sock: socket.socket, label: str, window: float = 1.2) -> None:
    deadline = time.monotonic() + window
    while time.monotonic() < deadline:
        packet = recv_or_none(sock)
        if packet is not None:
            raise AssertionError(
                f"[{label}] unexpectedly received {packet[0]!r} from {packet[1]}"
            )
    print(f"  [{label}] silent for {window:.1f}s as expected")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--api", default="http://127.0.0.1:8080")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--id", default="demo-terminal")
    parser.add_argument("--program", default="1", choices=["1", "2"])
    parser.add_argument(
        "--interval", type=float, default=0.01, help="terminal send interval"
    )
    args = parser.parse_args()

    base = args.api.rstrip("/")
    failures: list[str] = []

    def check(name: str, condition: bool, detail: str = "") -> None:
        mark = "PASS" if condition else "FAIL"
        print(f"  [{mark}] {name}{(' - ' + detail) if detail else ''}")
        if not condition:
            failures.append(name)

    # Discover the ingest and registration ports from the service itself.
    status, health = http_json("GET", f"{base}/health")
    check("service healthy", status == 200, str(health))
    status, programs = http_json("GET", f"{base}/programs")
    check("programs listed", status == 200 and len(programs) == 2)
    ingest_port = next(
        item["port"] for item in programs if item["id"] == args.program
    )
    registration_port = health["registration_port"]
    print(
        f"ingest program {args.program}: udp/{ingest_port}, "
        f"registration: udp/{registration_port}"
    )

    # ---- Step 1: terminal's original socket (old external address) --------
    old_sock = make_udp_socket()
    old_sock.bind((args.host, 0))
    old_addr = old_sock.getsockname()
    new_sock = make_udp_socket()
    new_sock.bind((args.host, 0))
    new_addr = new_sock.getsockname()
    print(f"old terminal address: {old_addr}, new terminal address: {new_addr}")

    status, snapshot = http_json(
        "POST",
        f"{base}/terminals",
        {
            "id": args.id,
            "port": old_addr[1],
            "interval": args.interval,
            "program": args.program,
            "host": args.host,
        },
    )
    check("registered on old address", status == 201, snapshot.get("address", ""))

    feed = make_udp_socket()

    def feed_packet(payload: bytes) -> None:
        feed.sendto(payload, (args.host, ingest_port))

    # ---- Step 2: traffic reaches the old socket ----------------------------
    print("\n-- traffic before rebind --")
    feed_packet(b"before-rebind-0001")
    data, source = wait_for_packet(old_sock, "old socket")
    check("old socket gets program traffic", data == b"before-rebind-0001")
    assert_silent(new_sock, "new socket (not yet used)")

    # ---- Step 3: fetch a one-time code -------------------------------------
    print("\n-- issuing one-time code --")
    status, issued = http_json("POST", f"{base}/terminals/{args.id}/codes")
    check("code issued", status == 201, str(issued))
    code = issued["code"]
    ttl = issued["ttl"]
    check(
        "code targets the registration port",
        issued["registration_port"] == registration_port,
    )
    print(f"  code={code} ttl={ttl}s")

    status, snapshot = http_json("GET", f"{base}/terminals/{args.id}")
    check(
        "snapshot shows a pending code",
        snapshot.get("code_remaining") is not None
        and snapshot["code_remaining"] <= ttl,
    )

    # ---- Step 4 & 5: send code from the new socket, traffic must follow ----
    print("\n-- gateway redial: code sent from the new socket --")
    new_sock.sendto(code.encode(), (args.host, registration_port))

    deadline = time.monotonic() + 5.0
    rebounded = False
    while time.monotonic() < deadline:
        status, snapshot = http_json("GET", f"{base}/terminals/{args.id}")
        if snapshot.get("rebinds") == 1 and snapshot.get("address") == (
            f"{new_addr[0]}:{new_addr[1]}"
        ):
            rebounded = True
            break
        time.sleep(0.05)
    check("address swapped to the code packet source", rebounded, str(snapshot))
    check("pending code cleared after use", snapshot.get("code_remaining") is None)
    check("egress uses the registration socket", snapshot.get("egress") == "registration")

    print("\n-- traffic after rebind --")
    feed_packet(b"after-rebind-0002")
    data, source = wait_for_packet(new_sock, "new socket")
    check("new socket gets program traffic", data == b"after-rebind-0002")
    check(
        "stream is sourced from the registration port",
        source[1] == registration_port,
        f"source port {source[1]}",
    )
    assert_silent(old_sock, "old socket after rebind")

    # ---- Step 6: the spent code cannot be replayed -------------------------
    print("\n-- replaying the spent code --")
    third_sock = make_udp_socket()
    third_sock.bind((args.host, 0))
    third_sock.sendto(code.encode(), (args.host, registration_port))
    time.sleep(0.5)
    status, snapshot = http_json("GET", f"{base}/terminals/{args.id}")
    check(
        "replayed code does not rebind again",
        snapshot["rebinds"] == 1
        and snapshot["address"] == f"{new_addr[0]}:{new_addr[1]}",
    )

    # ---- Step 7: a newer code voids an unused one (late code rejected) -----
    print("\n-- superseding a code, then delivering the stale one late --")
    status, first = http_json("POST", f"{base}/terminals/{args.id}/codes")
    check("first code issued", status == 201)
    status, second = http_json("POST", f"{base}/terminals/{args.id}/codes")
    check("second code issued and supersedes the first", status == 201)
    check("codes differ", first["code"] != second["code"])

    # Stale first code arrives late from yet another socket: must be ignored.
    fourth_sock = make_udp_socket()
    fourth_sock.bind((args.host, 0))
    fourth_addr = fourth_sock.getsockname()
    fourth_sock.sendto(first["code"].encode(), (args.host, registration_port))
    time.sleep(0.5)
    status, snapshot = http_json("GET", f"{base}/terminals/{args.id}")
    check(
        "late superseded code is rejected",
        snapshot["rebinds"] == 1
        and snapshot["address"] == f"{new_addr[0]}:{new_addr[1]}",
    )

    # The fresh code still works and moves traffic to the fourth socket.
    fourth_sock.sendto(second["code"].encode(), (args.host, registration_port))
    deadline = time.monotonic() + 5.0
    moved = False
    while time.monotonic() < deadline:
        status, snapshot = http_json("GET", f"{base}/terminals/{args.id}")
        if snapshot.get("rebinds") == 2 and snapshot.get(
            "address"
        ) == f"{fourth_addr[0]}:{fourth_addr[1]}":
            moved = True
            break
        time.sleep(0.05)
    check("fresh code rebinds to the latest source", moved, str(snapshot))
    feed_packet(b"after-second-rebind-0003")
    data, _ = wait_for_packet(fourth_sock, "fourth socket")
    check("traffic follows the second rebind", data == b"after-second-rebind-0003")
    assert_silent(new_sock, "previous new socket after second rebind")

    # ---- Cleanup ------------------------------------------------------------
    status, _ = http_json("DELETE", f"{base}/terminals/{args.id}")
    check("terminal deleted", status == 204)
    for sock in (old_sock, new_sock, third_sock, fourth_sock, feed):
        sock.close()

    print()
    if failures:
        print(f"DEMO FAILED: {len(failures)} check(s) failed: {failures}")
        return 1
    print("DEMO PASSED: every rebinding invariant held")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
