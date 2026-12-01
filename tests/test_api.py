"""HTTP/ASGI tests against the real FastAPI app.

These tests need FastAPI installed (they are skipped otherwise) but no extra
test client: a tiny in-process ASGI harness drives the app, and real UDP
sockets verify the forwarding path end to end.
"""

from __future__ import annotations

import asyncio
import json
import socket
import unittest

try:  # pragma: no cover - exercised only when FastAPI is available
    import fastapi  # noqa: F401
except Exception:  # pragma: no cover
    HAVE_FASTAPI = False
else:  # pragma: no cover
    HAVE_FASTAPI = True

if HAVE_FASTAPI:  # pragma: no cover
    from app.config import Program, Settings
    from app.main import create_app


async def _request(app, method: str, path: str, body: dict | None = None):
    payload = b"" if body is None else json.dumps(body).encode()
    scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": method,
        "scheme": "http",
        "path": path,
        "raw_path": path.encode(),
        "query_string": b"",
        "root_path": "",
        "headers": [
            (b"host", b"testserver"),
            (b"content-type", b"application/json"),
            (b"content-length", str(len(payload)).encode()),
        ],
        "client": ("127.0.0.1", 55555),
        "server": ("testserver", 80),
    }
    pending = [{"type": "http.request", "body": payload, "more_body": False}]
    result = {"status": None, "body": b""}

    async def receive():
        if pending:
            return pending.pop(0)
        return {"type": "http.disconnect"}

    async def send(message):
        if message["type"] == "http.response.start":
            result["status"] = message["status"]
        elif message["type"] == "http.response.body":
            result["body"] += message.get("body", b"")

    await app(scope, receive, send)
    data = json.loads(result["body"]) if result["body"] else None
    return result["status"], data


class _Receiver(asyncio.DatagramProtocol):
    def __init__(self) -> None:
        self.queue: asyncio.Queue[bytes] = asyncio.Queue()

    def connection_made(self, transport) -> None:
        self.transport = transport

    def datagram_received(self, data: bytes, addr) -> None:
        self.queue.put_nowait(data)


@unittest.skipUnless(HAVE_FASTAPI, "fastapi is not installed")
class ApiTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        loop = asyncio.get_running_loop()
        self.receivers = []
        self.receiver_ports = []
        for _ in range(2):
            receiver = _Receiver()
            transport, _ = await loop.create_datagram_endpoint(
                lambda receiver=receiver: receiver,
                local_addr=("127.0.0.1", 0),
            )
            self.receivers.append(receiver)
            self.receiver_ports.append(
                transport.get_extra_info("socket").getsockname()[1]
            )
            self.addCleanup(transport.close)

        self.settings = Settings(
            programs=(Program("1", 0), Program("2", 0)),
            max_pending=5,
            listen_host="127.0.0.1",
            registration_port=0,
            code_ttl=30.0,
        )
        self.app = create_app(self.settings)
        self.lifespan = self.app.router.lifespan_context(self.app)
        await self.lifespan.__aenter__()
        self.addAsyncCleanup(self._exit_lifespan)
        self.ingest_ports = self.app.state.forwarder.bound_ports()

        self.udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.udp.setblocking(False)
        self.addCleanup(self.udp.close)

    async def _exit_lifespan(self) -> None:
        await self.lifespan.__aexit__(None, None, None)

    async def _send_ingest(self, program: str, payload: bytes) -> None:
        loop = asyncio.get_running_loop()
        await loop.sock_sendto(
            self.udp, payload, ("127.0.0.1", self.ingest_ports[program])
        )

    async def _register(self, terminal_id: str, port: int, program: str = "1"):
        return await _request(
            self.app,
            "POST",
            "/terminals",
            {
                "id": terminal_id,
                "port": port,
                "interval": 0,
                "program": program,
                "host": "127.0.0.1",
            },
        )

    async def test_health_and_programs(self) -> None:
        status, body = await _request(self.app, "GET", "/health")
        self.assertEqual(status, 200)
        self.assertEqual(body["max_pending"], 5)

        status, body = await _request(self.app, "GET", "/programs")
        self.assertEqual(status, 200)
        self.assertEqual(
            {item["id"]: item["port"] for item in body}, self.ingest_ports
        )

    async def test_register_list_switch_delete(self) -> None:
        status, body = await self._register("t1", self.receiver_ports[0], "1")
        self.assertEqual(status, 201, body)
        self.assertEqual(body["program"], "1")
        self.assertEqual(
            body["address"], f"127.0.0.1:{self.receiver_ports[0]}"
        )

        status, body = await _request(self.app, "GET", "/terminals")
        self.assertEqual(status, 200)
        self.assertEqual([item["id"] for item in body["terminals"]], ["t1"])

        status, body = await _request(
            self.app, "PUT", "/terminals/t1/program", {"program": "2"}
        )
        self.assertEqual(status, 200, body)
        self.assertEqual(body["program"], "2")

        status, body = await _request(
            self.app, "PUT", "/terminals/ghost/program", {"program": "2"}
        )
        self.assertEqual(status, 404)

        status, body = await _request(
            self.app, "PUT", "/terminals/t1/program", {"program": "9"}
        )
        self.assertEqual(status, 422)

        status, _ = await _request(self.app, "DELETE", "/terminals/t1")
        self.assertEqual(status, 204)
        status, _ = await _request(self.app, "DELETE", "/terminals/t1")
        self.assertEqual(status, 404)

    async def test_end_to_end_forward_and_switch_over_http(self) -> None:
        status, _ = await self._register("t1", self.receiver_ports[0], "1")
        self.assertEqual(status, 201)
        status, _ = await self._register("t2", self.receiver_ports[1], "2")
        self.assertEqual(status, 201)

        await self._send_ingest("1", b"\x00\x01hello")
        self.assertEqual(
            await asyncio.wait_for(self.receivers[0].queue.get(), 2.0),
            b"\x00\x01hello",
        )
        with self.assertRaises(asyncio.TimeoutError):
            await asyncio.wait_for(self.receivers[1].queue.get(), 0.1)

        status, _ = await _request(
            self.app, "PUT", "/terminals/t1/program", {"program": "2"}
        )
        self.assertEqual(status, 200)

        await self._send_ingest("1", b"old")
        await self._send_ingest("2", b"new")
        self.assertEqual(
            await asyncio.wait_for(self.receivers[0].queue.get(), 2.0), b"new"
        )
        self.assertEqual(
            await asyncio.wait_for(self.receivers[1].queue.get(), 2.0), b"new"
        )
        with self.assertRaises(asyncio.TimeoutError):
            await asyncio.wait_for(self.receivers[0].queue.get(), 0.1)

    async def test_register_requires_resolvable_host(self) -> None:
        status, body = await _request(
            self.app,
            "POST",
            "/terminals",
            {"id": "bad", "port": 1234, "interval": 0, "host": "no-such-host.invalid"},
        )
        self.assertEqual(status, 422, body)

    async def test_code_rebind_flow_over_http_and_udp(self) -> None:
        fwd = self.app.state.forwarder
        reg_port = fwd.bound_registration_port()
        self.assertNotEqual(reg_port, 0)

        # Health reports the registration port.
        status, body = await _request(self.app, "GET", "/health")
        self.assertEqual(status, 200)
        self.assertEqual(body["registration_port"], reg_port)

        # Issuing a code for an unknown terminal is a 404.
        status, _ = await _request(self.app, "POST", "/terminals/ghost/codes")
        self.assertEqual(status, 404)

        status, _ = await self._register("t1", self.receiver_ports[0], "1")
        self.assertEqual(status, 201)

        status, body = await _request(self.app, "POST", "/terminals/t1/codes")
        self.assertEqual(status, 201, body)
        code = body["code"]
        self.assertEqual(body["ttl"], 30.0)
        self.assertEqual(body["registration_port"], reg_port)
        self.assertEqual(len(code), 32)
        int(code, 16)  # hex text

        loop = asyncio.get_running_loop()
        # The terminal's post-redial socket: a fresh ephemeral port that sends
        # the code; its source address becomes the new delivery address.
        new_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        new_sock.setblocking(False)
        new_sock.bind(("127.0.0.1", 0))
        self.addCleanup(new_sock.close)
        new_port = new_sock.getsockname()[1]

        await loop.sock_sendto(
            new_sock, code.encode(), ("127.0.0.1", reg_port)
        )
        terminal = fwd.get("t1")

        async def rebound():
            return terminal.address == ("127.0.0.1", new_port)

        await asyncio.wait_for(_wait_until(rebound), timeout=2.0)

        status, body = await _request(self.app, "GET", "/terminals/t1")
        self.assertEqual(status, 200)
        self.assertEqual(body["address"], f"127.0.0.1:{new_port}")
        self.assertEqual(body["rebinds"], 1)
        self.assertIsNone(body["code_remaining"])
        self.assertEqual(body["egress"], "registration")

        # Traffic now flows to the new socket, whose source address was taken
        # from the code datagram.
        await self._send_ingest("1", b"post-rebind")
        loop = asyncio.get_running_loop()
        data, _ = await asyncio.wait_for(
            loop.sock_recvfrom(new_sock, 65535), timeout=2.0
        )
        self.assertEqual(data, b"post-rebind")
        # And nothing lands on the original registered receiver.
        with self.assertRaises(asyncio.TimeoutError):
            await asyncio.wait_for(self.receivers[0].queue.get(), 0.15)

        # Replaying the spent code cannot rebind again.
        third = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        third.setblocking(False)
        third.bind(("127.0.0.1", 0))
        self.addCleanup(third.close)
        await loop.sock_sendto(third, code.encode(), ("127.0.0.1", reg_port))
        await asyncio.sleep(0.1)
        self.assertEqual(terminal.rebinds, 1)
        self.assertEqual(terminal.address, ("127.0.0.1", new_port))

    async def test_issuing_new_code_voids_the_old_one(self) -> None:
        fwd = self.app.state.forwarder
        reg_port = fwd.bound_registration_port()
        await self._register("t1", self.receiver_ports[0], "1")
        loop = asyncio.get_running_loop()

        status, first = await _request(self.app, "POST", "/terminals/t1/codes")
        self.assertEqual(status, 201)
        status, second = await _request(self.app, "POST", "/terminals/t1/codes")
        self.assertEqual(status, 201)
        self.assertNotEqual(first["code"], second["code"])

        new_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        new_sock.setblocking(False)
        new_sock.bind(("127.0.0.1", 0))
        self.addCleanup(new_sock.close)
        new_port = new_sock.getsockname()[1]

        # The old code, even if delivered promptly, is superseded.
        await loop.sock_sendto(
            new_sock, first["code"].encode(), ("127.0.0.1", reg_port)
        )
        await asyncio.sleep(0.1)
        terminal = fwd.get("t1")
        self.assertEqual(terminal.rebinds, 0)
        self.assertEqual(terminal.address, ("127.0.0.1", self.receiver_ports[0]))

        # The fresh code still works (re-sent from the same new socket).
        await loop.sock_sendto(
            new_sock, second["code"].encode(), ("127.0.0.1", reg_port)
        )

        async def rebound():
            return terminal.rebinds == 1

        await asyncio.wait_for(_wait_until(rebound), timeout=2.0)
        self.assertEqual(terminal.address, ("127.0.0.1", new_port))


async def _wait_until(predicate, interval: float = 0.01):
    while True:
        if predicate():
            return
        await asyncio.sleep(interval)


if __name__ == "__main__":
    unittest.main()
