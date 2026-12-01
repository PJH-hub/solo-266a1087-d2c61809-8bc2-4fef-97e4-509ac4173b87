"""Runtime configuration for the program forwarding service.

Only the Python standard library is used here so that the forwarding core can
be configured and tested without FastAPI installed.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Mapping


@dataclass(frozen=True)
class Program:
    """One broadcast program and the local UDP port it is received on."""

    id: str
    port: int


@dataclass(frozen=True)
class Settings:
    """Immutable service configuration.

    ``programs`` must describe the two programs served by the instance.
    ``max_pending`` is the per-terminal bound N: only the newest N packets that
    have not been sent yet are kept for a terminal.
    """

    programs: tuple[Program, ...]
    max_pending: int = 100
    listen_host: str = "0.0.0.0"

    def __post_init__(self) -> None:
        if len(self.programs) != 2:
            raise ValueError("exactly two programs must be configured")
        if self.max_pending < 1:
            raise ValueError("max_pending must be at least 1")
        ids = [program.id for program in self.programs]
        ports = [program.port for program in self.programs]
        if len(set(ids)) != len(ids):
            raise ValueError("program ids must be unique")
        # Port 0 means "let the OS choose" and is used by tests. Real
        # configurations must use two distinct, valid UDP ports.
        if any(port < 0 or port > 65535 for port in ports):
            raise ValueError("program ports must be between 1 and 65535")
        if all(port != 0 for port in ports) and len(set(ports)) != len(ports):
            raise ValueError("program ports must be distinct")

    def program(self, program_id: str) -> Program | None:
        for program in self.programs:
            if program.id == program_id:
                return program
        return None


def _read_int(env: Mapping[str, str], name: str, default: int) -> int:
    raw = env.get(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        return int(raw)
    except ValueError as exc:
        raise ValueError(f"{name} must be an integer, got {raw!r}") from exc


def settings_from_env(env: Mapping[str, str] | None = None) -> Settings:
    """Build settings from environment variables.

    +------------------+---------------------------+---------+
    | Variable         | Meaning                   | Default |
    +==================+===========================+=========+
    | PROGRAM_1_PORT   | UDP port for program 1    | 50001   |
    | PROGRAM_2_PORT   | UDP port for program 2    | 50002   |
    | MAX_PENDING      | per-terminal queue bound  | 100     |
    | LISTEN_HOST      | UDP bind address          | 0.0.0.0 |
    +------------------+---------------------------+---------+
    """

    values = os.environ if env is None else env
    return Settings(
        programs=(
            Program("1", _read_int(values, "PROGRAM_1_PORT", 50001)),
            Program("2", _read_int(values, "PROGRAM_2_PORT", 50002)),
        ),
        max_pending=_read_int(values, "MAX_PENDING", 100),
        listen_host=values.get("LISTEN_HOST", "0.0.0.0"),
    )
