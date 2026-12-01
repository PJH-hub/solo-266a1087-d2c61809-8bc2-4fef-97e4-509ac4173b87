"""Pure-asyncio tests for the forwarding core (no third-party packages).

Run with::

    python -m unittest discover -s tests -v
"""

from __future__ import annotations

import asyncio
import socket
import unittest

from app.config import Program, Settings, settings_from_env
from app.forwarder import Forwarder, parse_address


async def wait_for(predicate, timeout: float = 2.0, what: str = "condition"):
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while loop.time() < deadline:
        if predicate():
            return
        await asyncio.sleep(0.003)
    raise AssertionError(f"timed out waiting for {what}")


class Network:
    """Fake datagram network.

    ``send`` is injected into :class:`Forwarder`, so tests never touch real
    sockets unless they opt into the integration test.
    """

    def __init__(self) -> None:
        self.sent: list[tuple[tuple, bytes, float]] = []
        self.gates: dict[tuple, asyncio.Event] = {}
        self.awaiting = 0

    def block(self, address: str) -> asyncio.Event:
        gate = asyncio.Event()
        self.gates[_addr(address)] = gate
        return gate

    async def send(self, address: tuple, payload: bytes) -> None:
        gate = self.gates.get(address)
        if gate is not None:
            self.awaiting += 1
            try:
                await gate.wait()
            finally:
                self.awaiting -= 1
        self.sent.append((address, payload, asyncio.get_running_loop().time()))

    def payloads(self, address: str | None = None) -> list[bytes]:
        wanted = _addr(address) if address else None
        return [
            payload
            for addr, payload, _ in self.sent
            if wanted is None or addr == wanted
        ]


def _addr(text: str) -> tuple:
    host, port = parse_address(text)
    return (host, port)


def make_forwarder(net: Network, max_pending: int = 3) -> Forwarder:
    settings = Settings(
        programs=(Program("a", 0), Program("b", 0)),
        max_pending=max_pending,
    )
    return Forwarder(settings, send=net.send)


class FanoutTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.net = Network()
        self.fwd = make_forwarder(self.net, max_pending=10)
        self.addAsyncCleanup(self.fwd.close)

    async def test_program_packets_reach_only_subscribers_byte_for_byte(self) -> None:
        await self.fwd.register("t1", "127.0.0.1:9101", interval=0, program="a")
        await self.fwd.register("t2", "127.0.0.1:9102", interval=0, program="b")
        payload = bytes(range(256)) + b"\x00\xff"
        self.fwd.ingest("a", payload)
        await wait_for(lambda: len(self.net.sent) == 1, what="fanout")
        await asyncio.sleep(0.03)
        self.assertEqual(self.net.payloads("127.0.0.1:9101"), [payload])
        self.assertEqual(self.net.payloads("127.0.0.1:9102"), [])

    async def test_every_terminal_on_a_program_gets_every_packet(self) -> None:
        for index in range(3):
            await self.fwd.register(
                f"t{index}", f"127.0.0.1:{9110 + index}", interval=0, program="a"
            )
        self.fwd.ingest("a", b"one")
        self.fwd.ingest("a", b"two")
        await wait_for(lambda: len(self.net.sent) == 6, what="all fanout")
        for index in range(3):
            self.assertEqual(
                self.net.payloads(f"127.0.0.1:{9110 + index}"), [b"one", b"two"]
            )

    async def test_unknown_program_packets_are_ignored(self) -> None:
        await self.fwd.register("t1", "127.0.0.1:9120", interval=0, program="a")
        self.fwd.ingest("zzz", b"nope")
        await asyncio.sleep(0.05)
        self.assertEqual(self.net.sent, [])


class BoundedBacklogTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.net = Network()
        self.fwd = make_forwarder(self.net, max_pending=3)
        self.addAsyncCleanup(self.fwd.close)

    async def test_keeps_newest_n_and_sends_in_arrival_order(self) -> None:
        gate = self.net.block("127.0.0.1:9201")
        terminal = await self.fwd.register(
            "t", "127.0.0.1:9201", interval=0.02, program="a"
        )
        self.fwd.ingest("a", b"p1")
        # The first packet is popped from the backlog and is now in flight.
        await wait_for(
            lambda: self.net.awaiting == 1 and not terminal.pending,
            what="first send in flight",
        )
        for number in range(2, 7):
            self.fwd.ingest("a", f"p{number}".encode())
        self.assertEqual(
            [payload for _, payload in terminal.pending],
            [b"p4", b"p5", b"p6"],
        )
        self.assertEqual(terminal.dropped_overflow, 2)

        gate.set()
        await wait_for(lambda: len(self.net.sent) >= 4, what="drain")
        self.assertEqual(self.net.payloads(), [b"p1", b"p4", b"p5", b"p6"])

    async def test_slow_terminal_does_not_delay_others(self) -> None:
        slow_gate = self.net.block("127.0.0.1:9211")
        slow = await self.fwd.register(
            "slow", "127.0.0.1:9211", interval=0, program="a"
        )
        fast = await self.fwd.register(
            "fast", "127.0.0.1:9212", interval=0, program="a"
        )
        # The first packet to the blocked terminal is stuck in flight.
        self.fwd.ingest("a", b"x0")
        await wait_for(
            lambda: self.net.awaiting == 1 and fast.sent == 1,
            what="slow send blocked, fast send done",
        )

        # A burst larger than N while the slow terminal is stuck.
        for number in range(1, 9):
            self.fwd.ingest("a", f"x{number}".encode())

        # The fast terminal is unaffected and receives the newest N of the
        # burst, in arrival order, while the slow one is still blocked.
        await wait_for(lambda: fast.sent == 4, what="fast terminal")
        self.assertEqual(
            self.net.payloads("127.0.0.1:9212"), [b"x0", b"x6", b"x7", b"x8"]
        )
        self.assertEqual(slow.sent, 0)
        self.assertEqual(
            [payload for _, payload in slow.pending], [b"x6", b"x7", b"x8"]
        )
        self.assertEqual(slow.dropped_overflow, 5)
        self.assertEqual(fast.dropped_overflow, 5)

        slow_gate.set()
        await wait_for(lambda: slow.sent == 4, what="slow drain")
        self.assertEqual(
            self.net.payloads("127.0.0.1:9211"), [b"x0", b"x6", b"x7", b"x8"]
        )

    async def test_interval_paces_sends(self) -> None:
        terminal = await self.fwd.register(
            "t", "127.0.0.1:9221", interval=0.05, program="a"
        )
        for number in range(3):
            self.fwd.ingest("a", f"q{number}".encode())
        await wait_for(lambda: terminal.sent == 3, what="paced drain")
        times = [stamp for _, _, stamp in self.net.sent]
        gaps = [later - earlier for earlier, later in zip(times, times[1:])]
        self.assertTrue(gaps, "expected several sends")
        for gap in gaps:
            self.assertGreaterEqual(gap, 0.04)


class SwitchTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.net = Network()
        self.fwd = make_forwarder(self.net, max_pending=10)
        self.addAsyncCleanup(self.fwd.close)

    async def test_switch_drops_backlog_without_waiting_for_it(self) -> None:
        terminal = await self.fwd.register(
            "t", "127.0.0.1:9301", interval=0.2, program="a"
        )
        self.fwd.ingest("a", b"delivered-before-switch")
        await wait_for(lambda: terminal.sent == 1, what="initial delivery")
        # While the sender is pacing, a backlog builds up.
        for number in range(5):
            self.fwd.ingest("a", f"old{number}".encode())
        self.assertEqual(len(terminal.pending), 5)

        loop = asyncio.get_running_loop()
        started = loop.time()
        await asyncio.wait_for(self.fwd.switch_program("t", "b"), timeout=0.1)
        self.assertLess(loop.time() - started, 0.05)
        self.assertEqual(terminal.program, "b")
        self.assertEqual(len(terminal.pending), 0)

        # Old-program traffic is no longer queued for this terminal.
        self.fwd.ingest("a", b"stale")
        self.assertEqual(len(terminal.pending), 0)

        self.fwd.ingest("b", b"fresh")
        await wait_for(
            lambda: b"fresh" in self.net.payloads("127.0.0.1:9301"),
            timeout=1.0,
            what="post-switch delivery",
        )
        payloads = self.net.payloads("127.0.0.1:9301")
        self.assertEqual(payloads, [b"delivered-before-switch", b"fresh"])

    async def test_switch_waits_only_for_one_inflight_datagram(self) -> None:
        gate = self.net.block("127.0.0.1:9311")
        terminal = await self.fwd.register(
            "t", "127.0.0.1:9311", interval=0, program="a"
        )
        self.fwd.ingest("a", b"inflight")
        await wait_for(lambda: self.net.awaiting == 1, what="in-flight send")

        switch = asyncio.create_task(self.fwd.switch_program("t", "b"))
        await asyncio.sleep(0.02)
        self.assertFalse(
            switch.done(),
            "switch must wait for the in-flight datagram so no old-program "
            "packet can reach the wire after it returns",
        )
        gate.set()
        await asyncio.wait_for(switch, timeout=0.5)
        self.assertEqual(terminal.program, "b")

        self.fwd.ingest("a", b"stale")
        self.fwd.ingest("b", b"fresh")
        await wait_for(lambda: terminal.sent == 2, what="fresh delivery")
        self.assertEqual(
            self.net.payloads("127.0.0.1:9311"), [b"inflight", b"fresh"]
        )

    async def test_switch_to_same_program_clears_backlog(self) -> None:
        terminal = await self.fwd.register(
            "t", "127.0.0.1:9321", interval=0.2, program="a"
        )
        self.fwd.ingest("a", b"first")
        await wait_for(lambda: terminal.sent == 1, what="initial delivery")
        self.fwd.ingest("a", b"queued")
        self.assertEqual(len(terminal.pending), 1)
        await self.fwd.switch_program("t", "a")
        self.assertEqual(len(terminal.pending), 0)

    async def test_unknown_terminal_and_program_raise(self) -> None:
        with self.assertRaises(KeyError):
            await self.fwd.switch_program("missing", "a")
        await self.fwd.register("t", "127.0.0.1:9331", interval=0, program="a")
        with self.assertRaises(ValueError):
            await self.fwd.switch_program("t", "nope")


class RegistrationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.net = Network()
        self.fwd = make_forwarder(self.net, max_pending=10)
        self.addAsyncCleanup(self.fwd.close)

    async def test_validation(self) -> None:
        with self.assertRaises(ValueError):
            await self.fwd.register("", "127.0.0.1:9401", interval=0)
        with self.assertRaises(ValueError):
            await self.fwd.register("t", "127.0.0.1:9401", interval=-1)
        with self.assertRaises(ValueError):
            await self.fwd.register("t", "127.0.0.1:9401", interval=0, program="x")
        with self.assertRaises(ValueError):
            await self.fwd.register("t", "not-an-address", interval=0)
        with self.assertRaises(ValueError):
            await self.fwd.register("t", "127.0.0.1:99999", interval=0)

    async def test_reregister_same_program_keeps_backlog(self) -> None:
        terminal = await self.fwd.register(
            "t", "127.0.0.1:9411", interval=0.2, program="a"
        )
        self.fwd.ingest("a", b"first")
        await wait_for(lambda: terminal.sent == 1, what="initial delivery")
        self.fwd.ingest("a", b"second")
        self.assertEqual(len(terminal.pending), 1)

        await self.fwd.register(
            "t", "127.0.0.1:9412", interval=0.01, program="a"
        )
        self.assertEqual(terminal.address, ("127.0.0.1", 9412))
        self.assertEqual([payload for _, payload in terminal.pending], [b"second"])
        await wait_for(lambda: terminal.sent == 2, what="redelivery to new address")
        self.assertEqual(self.net.payloads("127.0.0.1:9412"), [b"second"])

    async def test_reregister_other_program_acts_like_switch(self) -> None:
        terminal = await self.fwd.register(
            "t", "127.0.0.1:9421", interval=0.2, program="a"
        )
        self.fwd.ingest("a", b"first")
        await wait_for(lambda: terminal.sent == 1, what="initial delivery")
        self.fwd.ingest("a", b"queued")
        await self.fwd.register(
            "t", "127.0.0.1:9422", interval=0, program="b"
        )
        self.assertEqual(terminal.program, "b")
        self.assertEqual(len(terminal.pending), 0)
        self.fwd.ingest("a", b"stale")
        await asyncio.sleep(0.05)
        self.assertEqual(
            self.net.payloads("127.0.0.1:9421"),
            [b"first"],
        )

    async def test_unregister_stops_delivery(self) -> None:
        terminal = await self.fwd.register(
            "t", "127.0.0.1:9431", interval=0, program="a"
        )
        self.fwd.ingest("a", b"before")
        await wait_for(lambda: terminal.sent == 1, what="delivery")
        self.assertTrue(await self.fwd.unregister("t"))
        self.assertFalse(await self.fwd.unregister("t"))
        self.fwd.ingest("a", b"after")
        await asyncio.sleep(0.05)
        self.assertEqual(self.net.payloads(), [b"before"])

    async def test_snapshot(self) -> None:
        terminal = await self.fwd.register(
            "t", "127.0.0.1:9441", interval=0.5, program="b"
        )
        snapshot = self.fwd.snapshot(terminal)
        self.assertEqual(snapshot["program"], "b")
        self.assertEqual(snapshot["address"], "127.0.0.1:9441")
        self.assertEqual(snapshot["interval"], 0.5)


class _Receiver(asyncio.DatagramProtocol):
    def __init__(self) -> None:
        self.queue: asyncio.Queue[bytes] = asyncio.Queue()
        self.transport = None

    def connection_made(self, transport) -> None:
        self.transport = transport

    def datagram_received(self, data: bytes, addr) -> None:
        self.queue.put_nowait(data)


class EndToEndUdpTests(unittest.IsolatedAsyncioTestCase):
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

        settings = Settings(
            programs=(Program("a", 0), Program("b", 0)),
            max_pending=5,
            listen_host="127.0.0.1",
        )
        self.fwd = Forwarder(settings)
        self.addAsyncCleanup(self.fwd.close)
        await self.fwd.start()
        self.ingest_ports = self.fwd.bound_ports()
        self.sender = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sender.setblocking(False)
        self.addCleanup(self.sender.close)

    async def _send_to_ingest(self, program: str, payload: bytes) -> None:
        loop = asyncio.get_running_loop()
        await loop.sock_sendto(
            self.sender, payload, ("127.0.0.1", self.ingest_ports[program])
        )

    async def test_real_sockets_forward_and_switch(self) -> None:
        self.assertNotEqual(self.ingest_ports["a"], 0)
        self.assertNotEqual(self.ingest_ports["b"], 0)
        await self.fwd.register(
            "t1",
            f"127.0.0.1:{self.receiver_ports[0]}",
            interval=0,
            program="a",
        )
        await self.fwd.register(
            "t2",
            f"127.0.0.1:{self.receiver_ports[1]}",
            interval=0,
            program="b",
        )

        payload = b"\x01program-a\x00\xfe"
        await self._send_to_ingest("a", payload)
        received = await asyncio.wait_for(self.receivers[0].queue.get(), 2.0)
        self.assertEqual(received, payload)
        with self.assertRaises(asyncio.TimeoutError):
            await asyncio.wait_for(self.receivers[1].queue.get(), 0.1)

        await self.fwd.switch_program("t1", "b")
        await self._send_to_ingest("a", b"old-program")
        await self._send_to_ingest("b", b"new-program")
        self.assertEqual(
            await asyncio.wait_for(self.receivers[0].queue.get(), 2.0),
            b"new-program",
        )
        self.assertEqual(
            await asyncio.wait_for(self.receivers[1].queue.get(), 2.0),
            b"new-program",
        )
        with self.assertRaises(asyncio.TimeoutError):
            await asyncio.wait_for(self.receivers[0].queue.get(), 0.1)


class ConfigTests(unittest.TestCase):
    def test_defaults(self) -> None:
        settings = settings_from_env({})
        self.assertEqual(settings.max_pending, 100)
        self.assertEqual([program.id for program in settings.programs], ["1", "2"])
        self.assertEqual(
            [program.port for program in settings.programs], [50001, 50002]
        )

    def test_env_overrides(self) -> None:
        settings = settings_from_env(
            {
                "PROGRAM_1_PORT": "6001",
                "PROGRAM_2_PORT": "6002",
                "MAX_PENDING": "7",
                "LISTEN_HOST": "127.0.0.1",
            }
        )
        self.assertEqual(settings.max_pending, 7)
        self.assertEqual(
            [program.port for program in settings.programs], [6001, 6002]
        )
        self.assertEqual(settings.listen_host, "127.0.0.1")

    def test_invalid(self) -> None:
        with self.assertRaises(ValueError):
            settings_from_env({"MAX_PENDING": "0"})
        with self.assertRaises(ValueError):
            settings_from_env({"MAX_PENDING": "many"})
        with self.assertRaises(ValueError):
            Settings(programs=(Program("a", 5001), Program("b", 5001)))
        with self.assertRaises(ValueError):
            Settings(programs=(Program("a", 5001),))

    def test_parse_address(self) -> None:
        self.assertEqual(parse_address("127.0.0.1:9000"), ("127.0.0.1", 9000))
        self.assertEqual(parse_address("[::1]:9000"), ("::1", 9000))
        for bad in ("127.0.0.1", ":9000", "host:", "host:x", "host:0"):
            with self.assertRaises(ValueError, msg=bad):
                parse_address(bad)


if __name__ == "__main__":
    unittest.main()
