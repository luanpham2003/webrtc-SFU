"""Signaling: generic WebSocket event client + dispatch-server helpers.

Both the SFU (port 8080) and the dispatch server (port 8090) speak JSON
messages with an "event" field over WebSocket. `Signal` is the shared
transport; `DispatchClient` adds login/floor conveniences.
"""
from __future__ import annotations

import asyncio
import json
import os
from typing import Any, Awaitable, Callable

import websockets


class Signal:
    """One WebSocket connection delivering JSON events to callbacks."""

    def __init__(
        self,
        url: str,
        on_event: Callable[[dict], Awaitable[None]] | None = None,
        on_closed: Callable[[], None] | None = None,
    ) -> None:
        self.url = url
        self.on_event = on_event
        self.on_closed = on_closed
        self.ws: Any = None
        self._reader: asyncio.Task | None = None

    async def connect(self) -> None:
        self.ws = await websockets.connect(self.url, max_size=None)
        self._reader = asyncio.create_task(self._read_loop())

    async def close(self) -> None:
        if self._reader:
            self._reader.cancel()
        if self.ws:
            await self.ws.close()

    @property
    def connected(self) -> bool:
        ws = self.ws
        if ws is None:
            return False
        try:
            from websockets.protocol import State
            return ws.state == State.OPEN
        except Exception:  # legacy versions: truthy .open attribute
            return bool(getattr(ws, "open", False))

    async def send(self, **msg: Any) -> None:
        if not self.connected:
            raise ConnectionError("not connected")
        await self.ws.send(json.dumps(msg))

    async def _read_loop(self) -> None:
        try:
            async for raw in self.ws:
                try:
                    msg = json.loads(raw)
                except ValueError:
                    continue
                if self.on_event:
                    await self.on_event(msg)
        except (websockets.ConnectionClosed, OSError, asyncio.CancelledError):
            pass
        finally:
            if self.on_closed:
                self.on_closed()


class DispatchClient(Signal):
    """Auth + floor-control client for cmd/dispatch-server."""

    TOKEN_DIR = os.path.expanduser("~")

    def _token_path(self, username):
        safe = "".join(c if c.isalnum() or c in "-_" else "_" for c in username)
        return os.path.join(self.TOKEN_DIR, f".dispatch_token_{safe}")

    def __init__(self, url: str) -> None:
        super().__init__(url)
        self.username: str | None = None
        self.role: str | None = None
        self.token: str | None = None
        self._waiters: list[tuple[tuple[str, ...], asyncio.Future]] = []

    # ---- low-level wait helper -------------------------------------------
    async def _wait_for(self, *events: str, timeout: float = 5.0) -> dict:
        fut: asyncio.Future = asyncio.get_running_loop().create_future()
        entry = (events, fut)
        self._waiters.append(entry)
        try:
            return await asyncio.wait_for(fut, timeout)
        finally:
            if entry in self._waiters:
                self._waiters.remove(entry)

    # ---- transport --------------------------------------------------------
    async def connect(self) -> None:
        original = self.on_event
        outer = self

        async def route(msg: dict) -> None:
            evt = msg.get("event")
            if isinstance(evt, str):
                done = []
                for events, fut in outer._waiters:
                    if evt in events and not fut.done():
                        fut.set_result(msg)
                        done.append((events, fut))
            if original:
                await original(msg)

        self.on_event_route = route  # keep referenced
        self.on_event = route
        await super().connect()

    # ---- auth -------------------------------------------------------------
    async def login(self, username: str, password: str) -> dict:
        """Login by password; falls back to a saved token, then saves the new one."""
        # try saved token first for convenience
        token = None
        try:
            with open(self._token_path(username), "r", encoding="utf-8") as fh:
                token = fh.read().strip() or None
        except OSError:
            pass

        if token:
            await self.send(event="login", token=token)
            resp = await self._wait_for("login-ok", "login-failed", timeout=6.0)
            if resp.get("event") == "login-failed":
                token = None  # expired; fall through to password

        if not token:
            await self.send(event="login", username=username, password=password)
            resp = await self._wait_for("login-ok", "login-failed", timeout=6.0)
            if resp.get("event") == "login-failed":
                raise PermissionError(resp.get("reason", "login failed"))

        self.username = resp["username"]
        self.role = resp.get("role")
        self.token = resp.get("token")
        if self.token:
            try:
                with open(self._token_path(username), "w", encoding="utf-8") as fh:
                    fh.write(self.token)
            except OSError:
                pass
        return resp

    # ---- floor control (server support lands in Phase 1 step 3) ----------
    async def floor_request(self, group: str) -> dict:
        await self.send(event="floor.request", group=group)
        return await self._wait_for(
            "floor.granted", "floor.denied", "error", timeout=1.2
        )

    async def floor_release(self, group: str) -> None:
        try:
            await self.send(event="floor.release", group=group)
        except Exception:
            pass
