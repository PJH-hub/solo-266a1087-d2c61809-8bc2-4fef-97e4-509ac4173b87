"""FastAPI control plane for the program forwarding service.

The HTTP layer only registers/updates terminals and is a thin wrapper around
:class:`app.forwarder.Forwarder`; all datagrams are forwarded by the UDP engine.
"""

from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from typing import Optional

from fastapi import FastAPI, HTTPException, Request, status
from pydantic import BaseModel, Field

from .config import Settings, settings_from_env
from .forwarder import Forwarder

logger = logging.getLogger(__name__)


class TerminalRegistration(BaseModel):
    """Register (or update) a terminal.

    ``port`` is the terminal's local UDP port; ``host`` defaults to the address
    the HTTP request came from, which is what a terminal behind NAT needs.
    """

    id: str = Field(..., min_length=1, max_length=128)
    port: int = Field(..., ge=1, le=65535)
    interval: float = Field(
        ..., ge=0, description="minimum seconds between datagrams to this terminal"
    )
    program: Optional[str] = Field(
        default=None, description="program id; defaults to the first program"
    )
    host: Optional[str] = Field(
        default=None, description="override the UDP destination host"
    )


class ProgramSwitch(BaseModel):
    program: str = Field(..., min_length=1)


class CodeIssued(BaseModel):
    code: str
    ttl: float = Field(
        ..., description="seconds within which the code must be sent over UDP"
    )
    registration_port: int
    registration_host: str


class ProgramInfo(BaseModel):
    id: str
    port: int


class TerminalInfo(BaseModel):
    id: str
    address: str
    interval: float
    program: str
    pending: int
    sent: int
    dropped_overflow: int
    dropped_stale: int
    failures: int
    rebinds: int
    code_remaining: Optional[float]
    egress: str


class TerminalsInfo(BaseModel):
    terminals: list[TerminalInfo]
    max_pending: int


def create_app(settings: Optional[Settings] = None) -> FastAPI:
    resolved = settings if settings is not None else settings_from_env()
    forwarder = Forwarder(resolved)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        await forwarder.start()
        app.state.forwarder = forwarder
        try:
            yield
        finally:
            await forwarder.close()

    app = FastAPI(
        title="Program Forwarder",
        description="Forwards two UDP program streams to registered terminals.",
        version="1.0.0",
        lifespan=lifespan,
    )
    app.state.forwarder = forwarder
    app.state.settings = resolved

    def _snapshot(terminal) -> TerminalInfo:
        return TerminalInfo(**forwarder.snapshot(terminal))

    @app.get("/health")
    async def health() -> dict:
        return {
            "status": "ok",
            "max_pending": resolved.max_pending,
            "registration_port": forwarder.bound_registration_port(),
        }

    @app.get("/programs", response_model=list[ProgramInfo])
    async def programs() -> list[ProgramInfo]:
        # Report the ports actually bound (they equal the configured ones in
        # real deployments and differ only when a test configured port 0).
        try:
            bound = forwarder.bound_ports()
        except Exception:  # not started yet
            bound = {}
        return [
            ProgramInfo(id=program.id, port=bound.get(program.id, program.port))
            for program in resolved.programs
        ]

    @app.post(
        "/terminals",
        response_model=TerminalInfo,
        status_code=status.HTTP_201_CREATED,
    )
    async def register_terminal(
        body: TerminalRegistration, request: Request
    ) -> TerminalInfo:
        host = body.host or (request.client.host if request.client else None)
        if not host:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="cannot determine terminal host; send 'host' explicitly",
            )
        try:
            terminal = await forwarder.register(
                body.id,
                f"{host}:{body.port}" if ":" not in host else f"[{host}]:{body.port}",
                interval=body.interval,
                program=body.program,
            )
        except ValueError as exc:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY, detail=str(exc)
            ) from exc
        return _snapshot(terminal)

    @app.get("/terminals", response_model=TerminalsInfo)
    async def list_terminals() -> TerminalsInfo:
        return TerminalsInfo(
            terminals=[TerminalInfo(**item) for item in forwarder.terminals()],
            max_pending=resolved.max_pending,
        )

    @app.get("/terminals/{terminal_id}", response_model=TerminalInfo)
    async def get_terminal(terminal_id: str) -> TerminalInfo:
        try:
            terminal = forwarder.get(terminal_id)
        except KeyError:
            raise HTTPException(status_code=404, detail="unknown terminal") from None
        return _snapshot(terminal)

    @app.put("/terminals/{terminal_id}/program", response_model=TerminalInfo)
    async def switch_terminal(
        terminal_id: str, body: ProgramSwitch
    ) -> TerminalInfo:
        try:
            terminal = await forwarder.switch_program(terminal_id, body.program)
        except KeyError:
            raise HTTPException(status_code=404, detail="unknown terminal") from None
        except ValueError as exc:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY, detail=str(exc)
            ) from exc
        return _snapshot(terminal)

    @app.delete("/terminals/{terminal_id}", status_code=status.HTTP_204_NO_CONTENT)
    async def delete_terminal(terminal_id: str) -> None:
        removed = await forwarder.unregister(terminal_id)
        if not removed:
            raise HTTPException(status_code=404, detail="unknown terminal")

    @app.post(
        "/terminals/{terminal_id}/codes",
        response_model=CodeIssued,
        status_code=status.HTTP_201_CREATED,
    )
    async def issue_code(terminal_id: str) -> CodeIssued:
        """Mint a one-time rebinding code for a registered terminal.

        The terminal sends the code over UDP, from the same socket that
        receives the broadcast, to the service registration port within
        ``ttl`` seconds. The datagram's source IP/port becomes the terminal's
        new delivery address. A newer code, a manual re-register or a delete
        voids any code that has not taken effect.
        """

        try:
            code, ttl = await forwarder.issue_code(terminal_id)
        except KeyError:
            raise HTTPException(status_code=404, detail="unknown terminal") from None
        return CodeIssued(
            code=code,
            ttl=ttl,
            registration_port=forwarder.bound_registration_port(),
            registration_host=resolved.listen_host,
        )

    return app


app = create_app()
