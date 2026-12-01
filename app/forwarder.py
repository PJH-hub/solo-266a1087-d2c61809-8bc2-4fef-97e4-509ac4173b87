"""Forwarding engine: two UDP ingest sockets, per-terminal delivery.

Design notes
------------
* Each configured program owns one UDP socket bound on the local host. Every
  datagram received there is forwarded byte-for-byte (payload only) to every
  terminal currently subscribed to that program.
* Each terminal has its own bounded backlog of the newest N packets, its own
  pacing timer and its own sender task. A slow terminal therefore never blocks
  or delays any other terminal.
* The backlog is ordered by arrival; the sender drains it oldest-first. When a
  new datagram would exceed N, the oldest pending datagram is dropped, so the
  terminal keeps the *newest* N.
* Switching takes effect atomically. The state swap is performed while holding
  the terminal's ``send_lock``, which the sender also holds across the actual
  ``sendto``. After a switch returns:
    - the old backlog has been discarded, and
    - no datagram received under the previous program can still be on its way
      (an in-flight send completes before the swap is allowed to proceed), and
    - only datagrams received under the new program are delivered.
  The switch never waits for the backlog to drain; at most it waits for one
  in-flight datagram.

This module imports only the standard library so the core logic is testable
without any web framework installed.
"""

from __future__ import annotations

import asyncio
import logging
import socket
from collections import deque
from dataclasses import dataclass, field
from typing import Deque, Dict, Optional

from .config import Program, Settings

logger = logging.getLogger(__name__)

Datagram = bytes
SockAddr = tuple


@dataclass
class Terminal:
    """A single receiving terminal registered over HTTP."""

    id: str
    address: SockAddr
    interval: float
    program: str
    generation: int = 0
    pending: Deque[tuple[int, Datagram]] = field(default_factory=deque)
    wake: asyncio.Event = field(default_factory=asyncio.Event)
    send_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    task: Optional["asyncio.Task[None]"] = None
    sent: int = 0
    dropped_overflow: int = 0
    dropped_stale: int = 0
    failures: int = 0


def parse_address(address: str) -> tuple[str, int]:
    """Parse ``host:port`` (IPv6 in brackets) into a ``(host, port)`` tuple."""

    text = address.strip()
    if text.startswith("["):
        host, _, rest = text[1:].partition("]")
        if not rest.startswith(":") or not rest[1:]:
            raise ValueError(f"invalid address: {address!r}")
        port_text = rest[1:]
    else:
        host, sep, port_text = text.rpartition(":")
        if not sep:
            raise ValueError(f"invalid address: {address!r}")
    if not host:
        raise ValueError(f"invalid address: {address!r}")
    if not port_text.isdigit():
        raise ValueError(f"invalid port in address: {address!r}")
    port = int(port_text)
    if not 1 <= port <= 65535:
        raise ValueError(f"port out of range in address: {address!r}")
    return host, port


async def resolve_address(address: tuple[str, int]) -> SockAddr:
    """Resolve ``(host, port)`` to an IPv4 UDP socket address.

    Terminals are plain UDP unicast receivers, so IPv4 is sufficient and keeps
    a single sender socket valid for every terminal.
    """

    loop = asyncio.get_running_loop()
    try:
        infos = await loop.getaddrinfo(
            address[0],
            address[1],
            family=socket.AF_INET,
            type=socket.SOCK_DGRAM,
            proto=socket.IPPROTO_UDP,
        )
    except socket.gaierror as exc:
        raise ValueError(f"cannot resolve {address[0]}: {exc}") from exc
    for info in infos:
        sockaddr = info[4]
        if isinstance(sockaddr, tuple) and len(sockaddr) >= 2:
            return sockaddr
    raise ValueError(f"cannot resolve {address[0]}")


class Forwarder:
    """Owns the ingest sockets, the terminal registry and all sender tasks."""

    def __init__(self, settings: Settings, *, send=None) -> None:
        self.settings = settings
        self.max_pending = settings.max_pending
        self._programs: Dict[str, Program] = {
            program.id: program for program in settings.programs
        }
        self._subscribers: Dict[str, set[str]] = {
            program_id: set() for program_id in self._programs
        }
        self._terminals: Dict[str, Terminal] = {}
        self._transports: list[asyncio.DatagramTransport] = []
        self._protocols: list["_IngestProtocol"] = []
        self._sender_sock: Optional[socket.socket] = None
        self._send = send  # test hook: async (sockaddr, payload) -> None
        self._closed = False

    @property
    def programs(self) -> Dict[str, Program]:
        return dict(self._programs)

    # ------------------------------------------------------------------ ingest
    async def start(self) -> None:
        """Bind every program socket and start ingesting."""

        if self._transports:
            return
        loop = asyncio.get_running_loop()
        if self._sender_sock is None:
            self._sender_sock = _make_sender_socket()
        for program in self.settings.programs:
            sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            try:
                # A deep receive buffer absorbs ingest bursts without kernel
                # drops; the per-terminal bound still limits application state.
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1 << 20)
            except OSError:  # pragma: no cover - platform dependent
                pass
            sock.setblocking(False)
            sock.bind((self.settings.listen_host, program.port))
            protocol = _IngestProtocol(self, program.id)
            transport, _ = await loop.create_datagram_endpoint(
                lambda protocol=protocol: protocol, sock=sock
            )
            self._transports.append(transport)
            self._protocols.append(protocol)
            logger.info(
                "program %s listening on udp/%s",
                program.id,
                sock.getsockname()[1],
            )
        self._closed = False

    def bound_ports(self) -> Dict[str, int]:
        """Ports actually bound, useful when a configuration used port 0."""

        ports: Dict[str, int] = {}
        for program, protocol in zip(self.settings.programs, self._protocols):
            sock = protocol.transport.get_extra_info("socket")
            ports[program.id] = sock.getsockname()[1]
        return ports

    def ingest(self, program_id: str, payload: Datagram) -> None:
        """Fan one datagram out to every terminal subscribed to ``program_id``.

        Synchronous on purpose: it never yields to the event loop, so the
        subscription check and the enqueue are atomic with respect to
        :meth:`switch_program` (which performs its swap without awaiting).
        """

        if self._closed:
            return
        subscribers = self._subscribers.get(program_id)
        if not subscribers:
            return
        for terminal_id in list(subscribers):
            terminal = self._terminals.get(terminal_id)
            if terminal is None or terminal.program != program_id:
                continue
            pending = terminal.pending
            pending.append((terminal.generation, payload))
            # Keep only the newest N by arrival order.
            while len(pending) > self.max_pending:
                pending.popleft()
                terminal.dropped_overflow += 1
            terminal.wake.set()

    # --------------------------------------------------------------- terminals
    async def register(
        self,
        terminal_id: str,
        address: str,
        *,
        interval: float,
        program: Optional[str] = None,
    ) -> Terminal:
        """Create a terminal, or update an existing one with the same id.

        Re-registering with the same program keeps the backlog and just updates
        the endpoint/interval. Changing the program behaves like
        :meth:`switch_program` (backlog discarded, generation bumped).
        """

        if not terminal_id:
            raise ValueError("terminal id must not be empty")
        if interval < 0:
            raise ValueError("interval must be >= 0")
        chosen = program if program is not None else next(iter(self._programs))
        if chosen not in self._programs:
            raise ValueError(f"unknown program: {chosen!r}")
        host, port = parse_address(address)
        sockaddr = await resolve_address((host, port))

        terminal = self._terminals.get(terminal_id)
        if terminal is None:
            terminal = Terminal(
                id=terminal_id,
                address=sockaddr,
                interval=interval,
                program=chosen,
            )
            self._terminals[terminal_id] = terminal
            self._subscribers[chosen].add(terminal_id)
            terminal.task = asyncio.get_running_loop().create_task(
                self._sender_loop(terminal), name=f"terminal-{terminal_id}"
            )
            logger.info(
                "registered terminal %s -> %s on program %s",
                terminal_id,
                address,
                chosen,
            )
            return terminal

        async with terminal.send_lock:
            if terminal.program != chosen:
                self._subscribers[terminal.program].discard(terminal_id)
                terminal.pending.clear()
                terminal.generation += 1
                terminal.program = chosen
                self._subscribers[chosen].add(terminal_id)
            terminal.address = sockaddr
            terminal.interval = interval
        logger.info(
            "updated terminal %s -> %s on program %s", terminal_id, address, chosen
        )
        return terminal

    async def switch_program(self, terminal_id: str, program_id: str) -> Terminal:
        """Atomically switch a terminal to another program.

        Never waits for the backlog: the old backlog is dropped, and at most an
        already in-flight datagram is allowed to finish before the swap. Once
        this coroutine returns, every datagram subsequently sent to the
        terminal was received from the new program after the switch took
        effect.
        """

        terminal = self._terminal_or_raise(terminal_id)
        if program_id not in self._programs:
            raise ValueError(f"unknown program: {program_id!r}")

        async with terminal.send_lock:
            old_program = terminal.program
            if old_program != program_id:
                self._subscribers[old_program].discard(terminal_id)
                self._subscribers[program_id].add(terminal_id)
                terminal.program = program_id
            # Drop everything received before this point, including a backlog
            # from the same program: the caller asked for a clean slate, and
            # the guarantee then holds unconditionally.
            terminal.pending.clear()
            terminal.generation += 1
        logger.info("terminal %s switched to program %s", terminal_id, program_id)
        return terminal

    async def unregister(self, terminal_id: str) -> bool:
        terminal = self._terminals.pop(terminal_id, None)
        if terminal is None:
            return False
        # Do this synchronously so no further datagram is queued for it.
        self._subscribers[terminal.program].discard(terminal_id)
        terminal.program = ""
        terminal.pending.clear()
        terminal.generation += 1
        task = terminal.task
        terminal.task = None
        if task is not None:
            # Cancel before taking the send lock: a sender blocked inside a
            # send must not keep unregister waiting.
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
        logger.info("unregistered terminal %s", terminal_id)
        return True

    def terminals(self) -> list[dict]:
        return [self.snapshot(terminal) for terminal in self._terminals.values()]

    def get(self, terminal_id: str) -> Terminal:
        return self._terminal_or_raise(terminal_id)

    def snapshot(self, terminal: Terminal) -> dict:
        host, port = terminal.address[0], terminal.address[1]
        address = f"[{host}]:{port}" if ":" in host else f"{host}:{port}"
        return {
            "id": terminal.id,
            "address": address,
            "interval": terminal.interval,
            "program": terminal.program,
            "pending": len(terminal.pending),
            "sent": terminal.sent,
            "dropped_overflow": terminal.dropped_overflow,
            "dropped_stale": terminal.dropped_stale,
            "failures": terminal.failures,
        }

    def _terminal_or_raise(self, terminal_id: str) -> Terminal:
        try:
            return self._terminals[terminal_id]
        except KeyError:
            raise KeyError(terminal_id) from None

    # ------------------------------------------------------------------ sender
    async def _sender_loop(self, terminal: Terminal) -> None:
        try:
            while True:
                if not terminal.pending:
                    terminal.wake.clear()
                    if not terminal.pending:
                        await terminal.wake.wait()
                    continue

                attempted = False
                async with terminal.send_lock:
                    if not terminal.pending:
                        continue
                    generation = terminal.generation
                    item_generation, payload = terminal.pending.popleft()
                    if item_generation != generation:
                        terminal.dropped_stale += 1
                    else:
                        attempted = True
                        try:
                            await self._deliver(terminal, payload)
                        except asyncio.CancelledError:
                            raise
                        except Exception as exc:  # a bad endpoint must not kill the task
                            terminal.failures += 1
                            logger.warning(
                                "send to terminal %s failed: %s", terminal.id, exc
                            )
                        else:
                            terminal.sent += 1
                        if terminal.generation != generation:
                            # A switch happened while the datagram was in
                            # flight. Keep only the new generation's backlog.
                            terminal.pending = deque(
                                item
                                for item in terminal.pending
                                if item[0] == terminal.generation
                            )
                if attempted and terminal.interval > 0:
                    await asyncio.sleep(terminal.interval)
                else:
                    # Yield so one busy terminal cannot monopolise the loop
                    # when the configured interval is zero.
                    await asyncio.sleep(0)
        except asyncio.CancelledError:
            pass

    async def _deliver(self, terminal: Terminal, payload: Datagram) -> None:
        if self._send is not None:
            await self._send(terminal.address, payload)
            return
        loop = asyncio.get_running_loop()
        if self._sender_sock is None:
            self._sender_sock = _make_sender_socket()
        await loop.sock_sendto(self._sender_sock, payload, terminal.address)

    async def close(self) -> None:
        self._closed = True
        tasks = []
        for terminal in list(self._terminals.values()):
            if terminal.task is not None:
                terminal.task.cancel()
                tasks.append(terminal.task)
                terminal.task = None
        for transport in self._transports:
            transport.close()
        self._transports.clear()
        self._protocols.clear()
        self._terminals.clear()
        self._subscribers = {program_id: set() for program_id in self._programs}
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        if self._sender_sock is not None:
            self._sender_sock.close()
            self._sender_sock = None


def _make_sender_socket() -> socket.socket:
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.setblocking(False)
    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 1 << 20)
    except OSError:  # pragma: no cover - platform dependent
        pass
    return sock


class _IngestProtocol(asyncio.DatagramProtocol):
    def __init__(self, forwarder: Forwarder, program_id: str) -> None:
        self.forwarder = forwarder
        self.program_id = program_id
        self.transport: Optional[asyncio.DatagramTransport] = None

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        self.transport = transport  # type: ignore[assignment]

    def datagram_received(self, data: bytes, addr) -> None:
        self.forwarder.ingest(self.program_id, data)

    def error_received(self, exc: Exception) -> None:  # pragma: no cover
        logger.warning("ingest socket error on program %s: %s", self.program_id, exc)
