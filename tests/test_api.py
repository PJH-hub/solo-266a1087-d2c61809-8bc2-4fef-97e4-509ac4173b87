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


if __name__ == "__main__":
    unittest.main()
