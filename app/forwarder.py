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
* Gateway-redial rebinding (see :meth:`Forwarder.issue_code` /
  :meth:`Forwarder.handle_code_datagram`) follows different rules by requirement:
    - a terminal first fetches a one-time code over HTTP and sends it, within
      the TTL, from the UDP socket that receives its broadcast, to the service
      registration port;
    - the datagram's source IP/port becomes the terminal's new address;
    - the swap never waits for the backlog or for an in-flight send: the sender
      task is cancelled (the datagram it was sending may be abandoned) and a
      replacement sender immediately drains the *same* backlog, still in arrival
      order and at the same interval, to the new address;
    - after the swap the service never submits another program datagram to the
      old address (post-rebind sends use the registration socket itself, so the
      traffic keeps a stable source port through the terminal's NAT);
    - issuing another code, a manual re-register, or unregistering invalidates
      any code that has not taken effect; late or repeated codes are rejected.

This module imports only the standard library so the core logic is testable
without any web framework installed.
"""

from __future__ import annotations

import asyncio
import logging
import secrets
import socket
from collections import deque
from dataclasses import dataclass, field
from typing import Deque, Dict, Optional

from .config import Program, Settings

logger = logging.getLogger(__name__)

Datagram = bytes
SockAddr = tuple

#: Pending one-time rebinding code: (code text, monotonic deadline).
PendingCode = tuple[str, float]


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
    #: One-time code awaiting a UDP confirmation, with its monotonic deadline.
    pending_code: Optional[PendingCode] = None
    #: Number of code-driven address rebinds that have taken effect.
    rebinds: int = 0
    #: Once rebound, program traffic leaves from the registration socket.
    use_registration_socket: bool = False
    #: Serialises code issue/rebind/manual update/unregister for one terminal.
    manage_lock: asyncio.Lock = field(default_factory=asyncio.Lock)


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
        # The registration socket receives one-time codes and, after a rebind,
        # also sources that terminal's program traffic.
        self._registration_transport: Optional[asyncio.DatagramTransport] = None
        self._registration_protocol: Optional["_RegistrationProtocol"] = None
        self._registration_sock: Optional[socket.socket] = None
        self._sweep_task: Optional["asyncio.Task[None]"] = None
        self._rebind_tasks: set["asyncio.Task[None]"] = set()
        self._send = send  # test hook: async (sockaddr, payload) -> None
        # Test hook: while this event exists and is cleared, sender tasks idle
        # before touching the backlog, making rebind state deterministic.
        self._sender_gate: Optional[asyncio.Event] = None
        self._closed = False

    def set_sender_gate(self, event: Optional[asyncio.Event]) -> None:
        """Install (or remove) the test-only sender gate."""

        self._sender_gate = event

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

        reg_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        reg_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        reg_sock.setblocking(False)
        reg_sock.bind((self.settings.listen_host, self.settings.registration_port))
        reg_protocol = _RegistrationProtocol(self)
        reg_transport, _ = await loop.create_datagram_endpoint(
            lambda: reg_protocol, sock=reg_sock
        )
        self._registration_sock = reg_sock
        self._registration_transport = reg_transport
        self._registration_protocol = reg_protocol
        if self._sweep_task is None:
            self._sweep_task = loop.create_task(
                self._sweep_expired_codes(), name="code-sweeper"
            )
        logger.info(
            "registration codes listening on udp/%s", reg_sock.getsockname()[1]
        )
        self._closed = False

    def bound_ports(self) -> Dict[str, int]:
        """Ports actually bound, useful when a configuration used port 0."""

        ports: Dict[str, int] = {}
        for program, protocol in zip(self.settings.programs, self._protocols):
            sock = protocol.transport.get_extra_info("socket")
            ports[program.id] = sock.getsockname()[1]
        return ports

    def bound_registration_port(self) -> int:
        """Registration UDP port actually bound (configured one if not started)."""

        if self._registration_sock is None:
            return self.settings.registration_port
        return self._registration_sock.getsockname()[1]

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

        async with terminal.manage_lock:
            async with terminal.send_lock:
                if terminal.program != chosen:
                    self._subscribers[terminal.program].discard(terminal_id)
                    terminal.pending.clear()
                    terminal.generation += 1
                    terminal.program = chosen
                    self._subscribers[chosen].add(terminal_id)
                terminal.address = sockaddr
                terminal.interval = interval
                # A manual address edit supersedes any code that has not yet
                # been confirmed over UDP; traffic uses the regular sender
                # socket again.
                terminal.pending_code = None
                terminal.use_registration_socket = False
        logger.info(
            "updated terminal %s -> %s on program %s", terminal_id, address, chosen
        )
        return terminal

    # ------------------------------------------------------------- rebind codes
    async def issue_code(self, terminal_id: str) -> tuple[str, float]:
        """Issue a one-time rebinding code to a registered terminal.

        The terminal must send the code back, within ``settings.code_ttl``
        seconds, from the UDP socket that receives its broadcast to the
        registration port. Issuing a new code cancels the previous one.
        Returns ``(code, ttl_seconds)``.
        """

        terminal = self._terminal_or_raise(terminal_id)
        async with terminal.manage_lock:
            code = secrets.token_hex(16)
            deadline = asyncio.get_running_loop().time() + self.settings.code_ttl
            terminal.pending_code = (code, deadline)
        logger.info("issued rebinding code for terminal %s", terminal_id)
        return code, self.settings.code_ttl

    def handle_code_datagram(self, payload: Datagram, addr: SockAddr) -> None:
        """Process one datagram arriving on the registration port.

        Synchronous on purpose: it only mutates registry state and creates a
        task, so the ordering of incoming codes cannot interleave. Invalid,
        unknown, expired, already-used or superseded codes are ignored.
        """

        if self._closed:
            return
        try:
            code = payload.decode("ascii").strip()
        except UnicodeDecodeError:
            logger.info("registration port: non-ASCII datagram ignored from %s", addr)
            return
        if not code:
            return
        now = asyncio.get_running_loop().time()
        for terminal in self._terminals.values():
            pending = terminal.pending_code
            if pending is None or pending[0] != code:
                continue
            if now > pending[1]:
                terminal.pending_code = None
                logger.info(
                    "terminal %s sent an expired rebinding code; ignored",
                    terminal.id,
                )
                return
            # One-time: remove the code before doing anything else, so a
            # repeated datagram with the same code can never change the
            # address again.
            terminal.pending_code = None
            task = asyncio.get_running_loop().create_task(
                self._apply_rebind(terminal, addr),
                name=f"rebind-{terminal.id}",
            )
            self._rebind_tasks.add(task)
            task.add_done_callback(self._rebind_tasks.discard)
            return
        logger.info("registration port: unknown code %r ignored", code[:8])

    async def _apply_rebind(self, terminal: Terminal, new_address: SockAddr) -> None:
        """Swap the terminal's address without waiting for its backlog.

        The in-flight sender (if any) is cancelled, so the datagram it was
        sending may be abandoned. The backlog is deliberately preserved: a
        replacement sender drains it to the new address in the same arrival
        order and at the same interval. Once this coroutine returns, no program
        datagram can still be sent to the old address.
        """

        async with terminal.manage_lock:
            # The terminal may have been unregistered (or a manual
            # re-register replaced it) between datagram reception and this
            # task getting scheduled; never resurrect a stale terminal.
            if self._terminals.get(terminal.id) is not terminal:
                logger.info(
                    "rebind for terminal %s dropped: terminal no longer current",
                    terminal.id,
                )
                return
            old_task = terminal.task
            old_address = terminal.address
            # State swap happens before the old task is awaited: any sender
            # wake-up that races with us observes the new address, and the
            # cancelled task never performs another sendto.
            terminal.address = new_address
            terminal.use_registration_socket = True
            terminal.rebinds += 1
            terminal.task = asyncio.get_running_loop().create_task(
                self._sender_loop(terminal), name=f"terminal-{terminal.id}"
            )
            if old_task is not None:
                old_task.cancel()
                try:
                    await old_task
                except asyncio.CancelledError:
                    pass
            terminal.wake.set()
        logger.info(
            "terminal %s rebound %s -> %s",
            terminal.id,
            old_address,
            new_address,
        )

    async def _sweep_expired_codes(self) -> None:
        """Drop pending codes whose TTL elapsed without a UDP confirmation."""

        try:
            while True:
                # Bound below only to avoid a busy loop when TTL is tiny in
                # tests; production TTL is 30 s and the sweep runs every 7.5 s.
                await asyncio.sleep(max(0.01, self.settings.code_ttl / 4))
                now = asyncio.get_running_loop().time()
                for terminal in self._terminals.values():
                    pending = terminal.pending_code
                    if pending is not None and now > pending[1]:
                        terminal.pending_code = None
                        logger.info(
                            "rebinding code for terminal %s expired", terminal.id
                        )
        except asyncio.CancelledError:
            pass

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
        async with terminal.manage_lock:
            # Do this synchronously so no further datagram is queued for it.
            self._subscribers[terminal.program].discard(terminal_id)
            terminal.program = ""
            terminal.pending.clear()
            terminal.generation += 1
            # Any code that had not taken effect is now void.
            terminal.pending_code = None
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

    def terminals_dict(self) -> Dict[str, Terminal]:
        """Live terminal objects keyed by id (used by tests and internal tools)."""

        return dict(self._terminals)

    def get(self, terminal_id: str) -> Terminal:
        return self._terminal_or_raise(terminal_id)

    def snapshot(self, terminal: Terminal) -> dict:
        host, port = terminal.address[0], terminal.address[1]
        address = f"[{host}]:{port}" if ":" in host else f"{host}:{port}"
        now = asyncio.get_running_loop().time()
        pending = terminal.pending_code
        code_remaining = max(0.0, pending[1] - now) if pending is not None else None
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
            "rebinds": terminal.rebinds,
            "code_remaining": code_remaining,
            "egress": "registration" if terminal.use_registration_socket else "default",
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

                gate = self._sender_gate
                if gate is not None and not gate.is_set():
                    await gate.wait()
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
                                "send to terminal %s (%s) failed: %r",
                                terminal.id,
                                terminal.address,
                                exc,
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
        if terminal.use_registration_socket:
            # Send from the registration socket itself: its stable local port
            # is what the terminal's gateway observed when the code arrived, so
            # the NAT mapping lets the reply stream through.
            sock = self._registration_sock
        else:
            if self._sender_sock is None:
                self._sender_sock = _make_sender_socket()
            sock = self._sender_sock
        await loop.sock_sendto(sock, payload, terminal.address)

    async def close(self) -> None:
        self._closed = True
        tasks = []
        for terminal in list(self._terminals.values()):
            if terminal.task is not None:
                terminal.task.cancel()
                tasks.append(terminal.task)
                terminal.task = None
        if self._sweep_task is not None:
            self._sweep_task.cancel()
            tasks.append(self._sweep_task)
            self._sweep_task = None
        for rebind_task in list(self._rebind_tasks):
            rebind_task.cancel()
            tasks.append(rebind_task)
        self._rebind_tasks.clear()
        for transport in self._transports:
            transport.close()
        self._transports.clear()
        self._protocols.clear()
        if self._registration_transport is not None:
            self._registration_transport.close()
            self._registration_transport = None
            self._registration_protocol = None
            self._registration_sock = None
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


class _RegistrationProtocol(asyncio.DatagramProtocol):
    """Receives one-time rebinding codes; never answers on its own."""

    def __init__(self, forwarder: Forwarder) -> None:
        self.forwarder = forwarder
        self.transport: Optional[asyncio.DatagramTransport] = None

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        self.transport = transport  # type: ignore[assignment]

    def datagram_received(self, data: bytes, addr) -> None:
        self.forwarder.handle_code_datagram(data, addr)

    def error_received(self, exc: Exception) -> None:  # pragma: no cover
        logger.warning("registration socket error: %s", exc)
