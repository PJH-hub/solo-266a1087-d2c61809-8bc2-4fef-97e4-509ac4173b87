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


def make_code_forwarder(net: Network, ttl: float = 30.0) -> Forwarder:
    settings = Settings(
        programs=(Program("a", 0), Program("b", 0)),
        max_pending=10,
        registration_port=0,
        code_ttl=ttl,
    )
    return Forwarder(settings, send=net.send)


class RebindTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.net = Network()
        self.fwd = make_code_forwarder(self.net)
        self.addAsyncCleanup(self.fwd.close)
        self.old = ("127.0.0.1", 9501)
        self.new = ("127.0.0.1", 9502)

    async def _rebind(self, terminal_id: str = "t", address=None) -> Terminal:
        address = self.new if address is None else address
        code, ttl = await self.fwd.issue_code(terminal_id)
        self.assertEqual(ttl, 30.0)
        self.fwd.handle_code_datagram(code.encode(), address)
        terminal = self.fwd.get(terminal_id)
        await wait_for(
            lambda: terminal.address == address and terminal.rebinds == 1,
            what="rebind applied",
        )
        return terminal

    async def test_issue_code_requires_registered_terminal(self) -> None:
        with self.assertRaises(KeyError):
            await self.fwd.issue_code("ghost")

    async def test_code_rebind_swaps_address_and_clears_pending_code(self) -> None:
        terminal = await self.fwd.register("t", "127.0.0.1:9501", interval=0)
        code, _ = await self.fwd.issue_code("t")
        self.assertIsNotNone(terminal.pending_code)
        self.fwd.handle_code_datagram(code.encode(), self.new)
        await wait_for(lambda: terminal.address == self.new, what="new address")
        self.assertEqual(terminal.rebinds, 1)
        self.assertIsNone(terminal.pending_code)
        self.assertTrue(terminal.use_registration_socket)
        self.fwd.ingest("a", b"after")
        await wait_for(
            lambda: b"after" in self.net.payloads("127.0.0.1:9502"),
            what="delivery to new address",
        )
        self.assertEqual(self.net.payloads("127.0.0.1:9501"), [])

    async def test_backlog_keeps_order_and_interval_after_rebind(self) -> None:
        # Freeze every sender task so the whole burst stays in the backlog,
        # including across the sender-task replacement done by the rebind.
        gate = asyncio.Event()
        self.fwd.set_sender_gate(gate)
        terminal = await self.fwd.register(
            "t", "127.0.0.1:9501", interval=0.05, program="a"
        )
        for number in range(1, 6):
            self.fwd.ingest("a", f"p{number}".encode())
        await wait_for(
            lambda: len(terminal.pending) == 5 and terminal.sent == 0,
            what="backlog built with senders frozen",
        )
        backlog_before = [payload for _, payload in terminal.pending]
        self.assertEqual(backlog_before, [b"p1", b"p2", b"p3", b"p4", b"p5"])

        await self._rebind()
        # The whole backlog survives the rebind unchanged, in arrival order.
        self.assertEqual(
            [payload for _, payload in terminal.pending], backlog_before
        )

        gate.set()
        self.fwd.set_sender_gate(None)
        terminal.wake.set()
        await wait_for(lambda: terminal.sent == 5, what="backlog drained")
        self.assertEqual(
            self.net.payloads("127.0.0.1:9502"),
            [b"p1", b"p2", b"p3", b"p4", b"p5"],
        )
        # The old address never received a single packet.
        self.assertEqual(self.net.payloads("127.0.0.1:9501"), [])
        times = [
            stamp
            for addr, _, stamp in self.net.sent
            if addr == self.new
        ]
        gaps = [b_ - a_ for a_, b_ in zip(times, times[1:])]
        self.assertTrue(gaps)
        for gap in gaps:
            self.assertGreaterEqual(gap, 0.04)

    async def test_rebind_does_not_wait_for_inflight_datagram(self) -> None:
        gate = self.net.block("127.0.0.1:9501")
        terminal = await self.fwd.register("t", "127.0.0.1:9501", interval=0)
        self.fwd.ingest("a", b"inflight")
        await wait_for(lambda: self.net.awaiting == 1, what="in-flight send")

        code, _ = await self.fwd.issue_code("t")
        loop = asyncio.get_running_loop()
        started = loop.time()
        self.fwd.handle_code_datagram(code.encode(), self.new)
        await wait_for(lambda: terminal.rebinds == 1, what="rebind while sending")
        self.assertLess(loop.time() - started, 0.1)
        self.assertEqual(terminal.address, self.new)

        # Gate still closed: the in-flight send to the OLD address is abandoned.
        await asyncio.sleep(0.05)
        self.assertEqual(self.net.payloads("127.0.0.1:9501"), [])
        gate.set()

        self.fwd.ingest("a", b"fresh")
        await wait_for(
            lambda: b"fresh" in self.net.payloads("127.0.0.1:9502"),
            what="fresh delivery to new address",
        )
        self.assertEqual(self.net.payloads("127.0.0.1:9501"), [])

    async def test_no_program_packet_reaches_old_address_after_rebind(self) -> None:
        terminal = await self.fwd.register("t", "127.0.0.1:9501", interval=0.02)
        for number in range(5):
            self.fwd.ingest("a", f"q{number}".encode())
        await self._rebind()
        for number in range(5, 10):
            self.fwd.ingest("a", f"q{number}".encode())
        await wait_for(lambda: terminal.sent == 10, what="all delivered")
        # Only packets already fully sent before the rebind may have gone to
        # the old address; everything queued at or after it goes to the new one.
        old_payloads = self.net.payloads("127.0.0.1:9501")
        self.assertTrue(all(p.startswith(b"q") for p in old_payloads))
        self.assertNotIn(b"q9", old_payloads)
        new_payloads = self.net.payloads("127.0.0.1:9502")
        self.assertEqual(new_payloads, sorted(new_payloads))
        self.assertEqual(len(set(new_payloads)), len(new_payloads))

    async def test_reissuing_code_cancels_the_old_one(self) -> None:
        terminal = await self.fwd.register("t", "127.0.0.1:9501", interval=0)
        first, _ = await self.fwd.issue_code("t")
        second, _ = await self.fwd.issue_code("t")
        self.assertNotEqual(first, second)
        # Late arrival of the superseded code must not change the address.
        self.fwd.handle_code_datagram(first.encode(), self.new)
        await asyncio.sleep(0.05)
        self.assertEqual(terminal.address, self.old)
        self.assertEqual(terminal.rebinds, 0)
        self.fwd.handle_code_datagram(second.encode(), self.new)
        await wait_for(lambda: terminal.address == self.new, what="second code wins")

    async def test_repeated_used_code_cannot_rebind_again(self) -> None:
        terminal = await self.fwd.register("t", "127.0.0.1:9501", interval=0)
        code, _ = await self.fwd.issue_code("t")
        self.fwd.handle_code_datagram(code.encode(), self.new)
        await wait_for(lambda: terminal.rebinds == 1, what="first rebind")
        third = ("127.0.0.1", 9503)
        # Replay from yet another address: the one-time code is spent.
        self.fwd.handle_code_datagram(code.encode(), third)
        await asyncio.sleep(0.05)
        self.assertEqual(terminal.address, self.new)
        self.assertEqual(terminal.rebinds, 1)

    async def test_unknown_and_malformed_datagrams_are_ignored(self) -> None:
        await self.fwd.register("t", "127.0.0.1:9501", interval=0)
        self.fwd.handle_code_datagram(b"deadbeef", self.new)
        self.fwd.handle_code_datagram(b"", self.new)
        self.fwd.handle_code_datagram("中文".encode("utf-8"), self.new)
        await asyncio.sleep(0.05)
        self.assertEqual(self.fwd.get("t").address, self.old)
        self.assertEqual(self.net.sent, [])

    async def test_manual_reregister_cancels_pending_code(self) -> None:
        terminal = await self.fwd.register("t", "127.0.0.1:9501", interval=0)
        code, _ = await self.fwd.issue_code("t")
        await self.fwd.register("t", "127.0.0.1:9511", interval=0)
        self.assertIsNone(terminal.pending_code)
        self.fwd.handle_code_datagram(code.encode(), self.new)
        await asyncio.sleep(0.05)
        self.assertEqual(terminal.address, ("127.0.0.1", 9511))
        self.assertEqual(terminal.rebinds, 0)

    async def test_unregister_cancels_pending_code(self) -> None:
        await self.fwd.register("t", "127.0.0.1:9501", interval=0)
        code, _ = await self.fwd.issue_code("t")
        self.assertTrue(await self.fwd.unregister("t"))
        # Datagram after unregister must hit no terminal.
        self.fwd.handle_code_datagram(code.encode(), self.new)
        await asyncio.sleep(0.05)
        self.assertNotIn("t", self.fwd.terminals_dict())

    async def test_stale_rebind_task_does_not_resurrect_terminal(self) -> None:
        terminal = await self.fwd.register("t", "127.0.0.1:9501", interval=0)
        old_task = terminal.task
        self.assertTrue(await self.fwd.unregister("t"))
        # A rebind task scheduled just before the unregister must no-op.
        await self.fwd._apply_rebind(terminal, self.new)
        self.assertNotIn("t", self.fwd.terminals_dict())
        self.assertTrue(terminal.task is None or terminal.task is old_task)
        # And no stray traffic appears.
        self.fwd.ingest("a", b"stray")
        await asyncio.sleep(0.05)
        self.assertEqual(self.net.sent, [])

    async def test_other_terminal_keeps_receiving_during_rebind(self) -> None:
        t1 = await self.fwd.register("t1", "127.0.0.1:9501", interval=0)
        t2 = await self.fwd.register("t2", "127.0.0.1:9601", interval=0)
        self.fwd.ingest("a", b"before")
        await wait_for(lambda: t1.sent == 1 and t2.sent == 1, what="both received")
        await self._rebind("t1")
        self.fwd.ingest("a", b"after")
        await wait_for(lambda: t2.sent == 2, what="t2 unaffected")
        self.assertEqual(
            self.net.payloads("127.0.0.1:9601"), [b"before", b"after"]
        )

    async def test_snapshot_reports_rebind_state(self) -> None:
        terminal = await self.fwd.register("t", "127.0.0.1:9501", interval=0)
        self.assertEqual(
            self.fwd.snapshot(terminal)["egress"], "default"
        )
        await self.fwd.issue_code("t")
        remaining = self.fwd.snapshot(terminal)["code_remaining"]
        self.assertIsNotNone(remaining)
        self.assertGreater(remaining, 20.0)
        await self._rebind()
        snap = self.fwd.snapshot(terminal)
        self.assertEqual(snap["rebinds"], 1)
        self.assertIsNone(snap["code_remaining"])
        self.assertEqual(snap["egress"], "registration")


class ExpiredCodeTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.net = Network()
        self.fwd = make_code_forwarder(self.net, ttl=0.1)
        # start() owns the periodic code sweeper (and binds real, OS-chosen
        # UDP sockets because every configured port is 0).
        await self.fwd.start()
        self.addAsyncCleanup(self.fwd.close)

    async def test_expired_code_is_rejected_and_swept(self) -> None:
        terminal = await self.fwd.register(
            "t", "127.0.0.1:9701", interval=0, program="a"
        )
        code, _ = await self.fwd.issue_code("t")
        await wait_for(
            lambda: terminal.pending_code is None,
            timeout=1.0,
            what="sweeper expiry",
        )
        # Even if the sweeper had not run, an expired code is rejected.
        self.fwd.handle_code_datagram(code.encode(), ("127.0.0.1", 9702))
        await asyncio.sleep(0.05)
        self.assertEqual(terminal.address, ("127.0.0.1", 9701))
        self.assertEqual(terminal.rebinds, 0)

    async def test_late_code_after_a_newer_rebind_is_ignored(self) -> None:
        terminal = await self.fwd.register(
            "t", "127.0.0.1:9701", interval=0, program="a"
        )
        first, _ = await self.fwd.issue_code("t")
        # Let the first code expire, then issue and redeem a fresh one.
        await wait_for(
            lambda: terminal.pending_code is None,
            timeout=1.0,
            what="first code expiry",
        )
        second, _ = await self.fwd.issue_code("t")
        self.fwd.handle_code_datagram(second.encode(), ("127.0.0.1", 9702))
        await wait_for(lambda: terminal.rebinds == 1, what="rebind")
        # The stale first code arrives late: must not move the address again.
        self.fwd.handle_code_datagram(first.encode(), ("127.0.0.1", 9703))
        await asyncio.sleep(0.05)
        self.assertEqual(terminal.address, ("127.0.0.1", 9702))
        self.assertEqual(terminal.rebinds, 1)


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


class EndToEndRebindUdpTests(unittest.IsolatedAsyncioTestCase):
    """Real sockets: code in -> source address becomes the new destination."""

    async def asyncSetUp(self) -> None:
        loop = asyncio.get_running_loop()
        self.loop = loop

        # Non-blocking receiving sockets; the same socket both receives the
        # broadcast and sends the rebinding code, exactly like a real terminal.
        self.receiver_socks = []
        for _ in range(2):
            sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            sock.setblocking(False)
            sock.bind(("127.0.0.1", 0))
            self.receiver_socks.append(sock)
            self.addCleanup(sock.close)
        self.receivers = self.receiver_socks

        settings = Settings(
            programs=(Program("a", 0), Program("b", 0)),
            max_pending=5,
            listen_host="127.0.0.1",
            registration_port=0,
        )
        self.fwd = Forwarder(settings)
        self.addAsyncCleanup(self.fwd.close)
        await self.fwd.start()
        self.ingest_ports = self.fwd.bound_ports()
        self.reg_port = self.fwd.bound_registration_port()
        self.assertNotEqual(self.reg_port, 0)

    async def _recv(self, sock: socket.socket, timeout: float = 2.0) -> tuple:
        async def attempt():
            while True:
                try:
                    return sock.recvfrom(65535)
                except BlockingIOError:
                    await asyncio.sleep(0.005)

        return await asyncio.wait_for(attempt(), timeout)

    async def _send_code_from(self, sock: socket.socket, code: str) -> None:
        """Send the code from the terminal's own broadcast socket."""

        await self.loop.sock_sendto(
            sock, code.encode(), ("127.0.0.1", self.reg_port)
        )

    async def test_rebind_over_real_udp_uses_registration_socket(self) -> None:
        old_sock, new_sock = self.receiver_socks
        old_addr = old_sock.getsockname()
        new_addr = new_sock.getsockname()

        await self.fwd.register(
            "t", f"127.0.0.1:{old_addr[1]}", interval=0, program="a"
        )
        sender = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sender.setblocking(False)
        self.addCleanup(sender.close)

        # Pre-rebind traffic arrives at the old socket.
        await self.loop.sock_sendto(
            sender, b"old-stream", ("127.0.0.1", self.ingest_ports["a"])
        )
        data, _ = await self._recv(old_sock)
        self.assertEqual(data, b"old-stream")

        # Issue a code and send it from the NEW receiving socket.
        code, ttl = await self.fwd.issue_code("t")
        self.assertEqual(ttl, 30.0)
        await self._send_code_from(new_sock, code)

        terminal = self.fwd.get("t")
        await wait_for(
            lambda: terminal.address == new_addr, what="rebind via real UDP"
        )

        # Post-rebind stream: arrives on the new socket, sent FROM the
        # registration socket (same source port as the code destination).
        await self.loop.sock_sendto(
            sender, b"new-stream", ("127.0.0.1", self.ingest_ports["a"])
        )
        data, source = await self._recv(new_sock)
        self.assertEqual(data, b"new-stream")
        self.assertEqual(source[1], self.reg_port)
        self.assertEqual(source[0], "127.0.0.1")

        # A replayed code from yet another address has no effect.
        third = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        third.setblocking(False)
        third.bind(("127.0.0.1", 0))
        self.addCleanup(third.close)
        await self._send_code_from(third, code)
        await asyncio.sleep(0.1)
        self.assertEqual(terminal.address, new_addr)
        self.assertEqual(terminal.rebinds, 1)

        # Nothing more lands on the old socket.
        with self.assertRaises(asyncio.TimeoutError):
            await self._recv(old_sock, timeout=0.2)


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
                "REGISTRATION_PORT": "6003",
                "CODE_TTL": "12.5",
                "MAX_PENDING": "7",
                "LISTEN_HOST": "127.0.0.1",
            }
        )
        self.assertEqual(settings.max_pending, 7)
        self.assertEqual(
            [program.port for program in settings.programs], [6001, 6002]
        )
        self.assertEqual(settings.listen_host, "127.0.0.1")
        self.assertEqual(settings.registration_port, 6003)
        self.assertEqual(settings.code_ttl, 12.5)

    def test_registration_defaults(self) -> None:
        settings = settings_from_env({})
        self.assertEqual(settings.registration_port, 50003)
        self.assertEqual(settings.code_ttl, 30.0)

    def test_invalid(self) -> None:
        with self.assertRaises(ValueError):
            settings_from_env({"MAX_PENDING": "0"})
        with self.assertRaises(ValueError):
            settings_from_env({"MAX_PENDING": "many"})
        with self.assertRaises(ValueError):
            settings_from_env({"CODE_TTL": "0"})
        with self.assertRaises(ValueError):
            settings_from_env({"CODE_TTL": "soon"})
        with self.assertRaises(ValueError):
            settings_from_env({"REGISTRATION_PORT": "70000"})
        with self.assertRaises(ValueError):
            Settings(programs=(Program("a", 5001), Program("b", 5001)))
        with self.assertRaises(ValueError):
            Settings(programs=(Program("a", 5001),))
        with self.assertRaises(ValueError):
            # Registration port must not collide with a program port.
            Settings(
                programs=(Program("a", 5001), Program("b", 5002)),
                registration_port=5001,
            )
        # Port 0 everywhere is allowed (tests rely on OS-chosen ports).
        Settings(
            programs=(Program("a", 0), Program("b", 0)), registration_port=0
        )

    def test_parse_address(self) -> None:
        self.assertEqual(parse_address("127.0.0.1:9000"), ("127.0.0.1", 9000))
        self.assertEqual(parse_address("[::1]:9000"), ("::1", 9000))
        for bad in ("127.0.0.1", ":9000", "host:", "host:x", "host:0"):
            with self.assertRaises(ValueError, msg=bad):
                parse_address(bad)


if __name__ == "__main__":
    unittest.main()
