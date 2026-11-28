"""Dispatch PTT console client.

Usage (on the Windows laptop):
    python -m client.ptt --user unit1 --password unit1-pass --group lobby

Commands once running:
    t<Enter>  toggle push-to-talk (floor request / release)
    q<Enter>  quit

Environment overrides: SFU_URL, DISPATCH_URL, DISPATCH_USER, DISPATCH_PASSWORD.
"""
from __future__ import annotations

import argparse
import asyncio
import os
import sys

import numpy as np
from aiortc import RTCPeerConnection, RTCSessionDescription

from .media import CHUNK, MicTrack, Mixer, PcmLoopTrack, decode_to_mono
from .signaling import DispatchClient, Signal


def log(msg: str) -> None:
    print(f"[ptt] {msg}", flush=True)


async def gather_ice(pc, timeout: float = 3.0) -> None:
    """Wait for ICE gathering to complete, bounded by `timeout`.

    On a PC with zero media sections (listen-only), gathering can stay in
    "new" forever; the bound prevents hanging the join flow there.
    """
    async def _wait():
        while pc.iceGatheringState != "complete":
            await asyncio.sleep(0.05)
    try:
        await asyncio.wait_for(_wait(), timeout=timeout)
    except asyncio.TimeoutError:
        log("WARNING: ICE gathering incomplete at timeout - proceeding")


def as_ice_candidate(cand: dict):
    """Server JSON candidate -> aiortc RTCIceCandidate.

    Browsers accept plain objects; aiortc needs a parsed RTCIceCandidate,
    built from the SDP candidate attribute + mid/line index.
    """
    from aiortc.sdp import candidate_from_sdp

    c = candidate_from_sdp(cand.get("candidate", ""))
    c.sdpMid = cand.get("sdpMid")
    c.sdpMLineIndex = cand.get("sdpMLineIndex")
    return c


class SfuSession:
    """Owns the PeerConnection and SFU signaling for one group."""

    def __init__(self, url: str, room: str, mic, mixer: Mixer | None,
                 rx_record_dir: str | None = None) -> None:
        self.room = room
        self.mic = mic
        self.mixer = mixer
        self.sig = Signal(url)
        self.pc: RTCPeerConnection | None = None
        self._answer_fut: asyncio.Future | None = None
        self._src_counter = 0
        self._pending_candidates: list[dict] = []
        self.rx_record_dir = rx_record_dir
        self.sinks = {}

    async def run(self) -> dict:
        """Connect, join the room, negotiate; returns the joined message."""
        joined: asyncio.Future = asyncio.get_running_loop().create_future()

        async def on_event(msg: dict) -> None:
            evt = msg.get("event")
            if os.environ.get("PTT_DEBUG"):
                log(f"SFU <- {evt}")
            if evt == "joined" and not joined.done():
                joined.set_result(msg)
            elif evt == "answer" and self._answer_fut and not self._answer_fut.done():
                sdp = msg["sdp"]
                self._answer_fut.set_result(
                    RTCSessionDescription(sdp=sdp["sdp"], type=sdp["type"]))
            elif evt == "offer":
                await self._server_renegotiate(msg["sdp"])
            elif evt == "candidate":
                cand = msg["candidate"]
                if self.pc is None or self.pc.remoteDescription is None:
                    self._pending_candidates.append(cand)
                else:
                    await self.pc.addIceCandidate(as_ice_candidate(cand))

        self.sig.on_event = on_event
        await self.sig.connect()
        await self.sig.send(event="join", room=self.room,
                            mode=("listen" if self.listen_only else None))
        info = await asyncio.wait_for(joined, timeout=5)
        log(f"SFU: joined room '{info['room']}' as {info['id']}")

        self.pc = RTCPeerConnection()

        @self.pc.on("track")
        async def on_track(track) -> None:  # noqa: ANN001
            self._src_counter += 1
            src_id = f"peer{self._src_counter}"
            if self.rx_record_dir:
                import os
                os.makedirs(self.rx_record_dir, exist_ok=True)
                from .media import WavSink
                self.sinks[src_id] = WavSink(os.path.join(
                    self.rx_record_dir, f"received-{src_id}.wav"))
                log(f"RX: recording to received-{src_id}.wav")
            elif self.mixer is not None:
                self.mixer.add_source(src_id)
            log(f"RX: receiving audio ({src_id})")
            asyncio.create_task(self._pump(track, src_id))

        @self.pc.on("connectionstatechange")
        async def _state() -> None:
            if self.pc:
                log(f"SFU peer connection: {self.pc.connectionState}")

        if self.listen_only:
            # Pure receiver: no offer/answer of our own. The server pushes
            # media via its own renegotiation offers when a talker appears.
            self._pending_candidates.clear()
            log("SFU: listen-only mode (no offer sent)")
            return info

        publish = True
        self.pc.addTrack(self.mic)

        offer = await self.pc.createOffer()
        await self.pc.setLocalDescription(offer)
        await gather_ice(self.pc)
        local = self.pc.localDescription
        self._answer_fut = asyncio.get_running_loop().create_future()
        await self.sig.send(event="offer",
                            sdp={"type": local.type, "sdp": local.sdp})
        answer = await asyncio.wait_for(self._answer_fut, timeout=10)
        await self.pc.setRemoteDescription(answer)
        for cand in list(self._pending_candidates):
            await self.pc.addIceCandidate(as_ice_candidate(cand))
        self._pending_candidates.clear()
        log("SFU: negotiation complete -- listening now")
        return info

    async def _pump(self, track, src_id: str) -> None:  # noqa: ANN001
        sink = self.sinks.get(src_id)
        try:
            while True:
                frame = await track.recv()
                mono = decode_to_mono(frame)
                if mono is None:
                    continue
                n = len(mono)
                out = mono if n == CHUNK else None
                if out is None:  # odd-sized chunk; pad/truncate to CHUNK
                    out = np.zeros(CHUNK, dtype=np.int16)
                    out[: min(n, CHUNK)] = mono[:CHUNK]
                if sink is not None:
                    sink.push(out)
                elif self.mixer is not None:
                    self.mixer.push(src_id, out)
        except Exception:
            pass
        finally:
            self.mixer.remove_source(src_id)

    async def _server_renegotiate(self, sdp: dict) -> None:
        assert self.pc is not None
        await self.pc.setRemoteDescription(RTCSessionDescription(**{
            "sdp": sdp["sdp"], "type": sdp["type"]}))
        for cand in list(self._pending_candidates):
            await self.pc.addIceCandidate(as_ice_candidate(cand))
        self._pending_candidates.clear()
        answer = await self.pc.createAnswer()
        await self.pc.setLocalDescription(answer)
        await gather_ice(self.pc)
        local = self.pc.localDescription
        await self.sig.send(event="answer",
                            sdp={"type": local.type, "sdp": local.sdp})

    async def close(self) -> None:
        for sink in list(self.sinks.values()):
            try:
                sink.close()
            except Exception:
                pass
        self.sinks.clear()
        if self.pc:
            await self.pc.close()
        await self.sig.close()


class FloorController:
    """Floor control via dispatch-server with LOCAL fallback while the
    server side of floor messages is still pending (Phase 1 step 3)."""

    def __init__(self, client: DispatchClient | None, group: str,
                 mic: MicTrack) -> None:
        self.client = client
        self.group = group
        self.mic = mic
        self.holding = False
        self.fallback_mode = client is None

    async def request(self) -> bool:
        if self.holding:
            return True
        granted_by_server = False
        if self.client and not self.fallback_mode:
            try:
                resp = await self.client.floor_request(self.group)
                evt = resp.get("event")
                if evt == "floor.granted":
                    granted_by_server = True
                elif evt == "error":
                    self.fallback_mode = True
                    log("floor: server has no floor support yet "
                        "(Phase 1 step 3) -- using LOCAL fallback")
                    granted_by_server = True
                elif evt == "floor.denied":
                    log(f"floor DENIED by server: {resp.get('reason')}")
                    return False
            except (asyncio.TimeoutError, ConnectionError):
                self.fallback_mode = True
                granted_by_server = True
        if granted_by_server or self.fallback_mode:
            self.holding = True
            self.mic.gate = True
            mode = "local fallback" if self.fallback_mode else "server"
            log(f"PTT START ({mode}) -- speak now")
            return True
        return False

    async def release(self) -> None:
        if not self.holding:
            return
        self.holding = False
        self.mic.gate = False
        if self.client:
            await self.client.floor_release(self.group)
        log("PTT STOP -- listening")


async def keyboard_loop(floorctl: FloorController,
                        stop_evt: asyncio.Event) -> None:
    loop = asyncio.get_running_loop()
    while not stop_evt.is_set():
        line = await loop.run_in_executor(None, input)
        cmd = line.strip().lower()
        if cmd == "q":
            stop_evt.set()
        elif cmd in ("t", ""):
            if floorctl.holding:
                await floorctl.release()
            else:
                await floorctl.request()


async def amain() -> int:
    ap = argparse.ArgumentParser(description="dispatch PTT client (half-duplex)")
    ap.add_argument("--sfu-url",
                    default=os.environ.get("SFU_URL", "ws://localhost:8080/ws"))
    ap.add_argument("--dispatch-url", default=os.environ.get(
        "DISPATCH_URL", "ws://localhost:8090/ws"))
    ap.add_argument("--user", default=os.environ.get("DISPATCH_USER", "unit1"))
    ap.add_argument("--password",
                    default=os.environ.get("DISPATCH_PASSWORD", "unit1-pass"))
    ap.add_argument("--group", default="lobby")
    ap.add_argument("--no-dispatch", action="store_true",
                    help="skip the dispatch server (pure SFU test)")
    ap.add_argument("--send-wav", metavar="FILE",
                    help="loop this file instead of the microphone "
                         "(headless bot mode; no audio device needed)")
    ap.add_argument("--rx-record-dir", metavar="DIR",
                    help="write each received peer track to DIR/received-N.wav")
    ap.add_argument("--always-talk", action="store_true",
                    help="bot mode: hold the floor from startup (no keypress)")
    ap.add_argument("--listen-only", action="store_true",
                    help="do not publish any track (pure receiver)")
    args = ap.parse_args()

    if args.send_wav:
        mic = PcmLoopTrack(args.send_wav)
        log(f"bot mode: sending {args.send_wav}")
    else:
        mic = MicTrack()
    mixer = None if args.rx_record_dir else Mixer()

    dispatch: DispatchClient | None = None
    if not args.no_dispatch:
        try:
            dispatch = DispatchClient(args.dispatch_url)
            await dispatch.connect()
            who = await dispatch.login(args.user, args.password)
            log(f"dispatch: logged in as {who['username']} ({who.get('role')})")
        except Exception as exc:  # noqa: BLE001
            log(f"dispatch: unavailable ({exc}) -- continuing without floor server")
            dispatch = None

    sfu = SfuSession(args.sfu_url, args.group, mic, mixer,
                     rx_record_dir=args.rx_record_dir)
    sfu.listen_only = args.listen_only
    floorctl: FloorController | None = None
    stop_evt = asyncio.Event()
    kb_task: asyncio.Task | None = None
    try:
        mic.start()
        await sfu.run()
        floorctl = FloorController(dispatch, args.group, mic)
        kb_task = asyncio.ensure_future(keyboard_loop(floorctl, stop_evt))
        print("[ptt] ready. Commands: t<Enter> talk/stop, q<Enter> quit",
              flush=True)
        if args.always_talk:
            granted = await floorctl.request()
            if not granted:
                log("WARNING: could not take the floor (--always-talk)")
        await stop_evt.wait()
    finally:
        if kb_task:
            kb_task.cancel()
        if floorctl:
            await floorctl.release()
        mic.stop()
        mixer.close()
        await sfu.close()
        if dispatch:
            await dispatch.close()
        log("bye")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(asyncio.run(amain()))
    except KeyboardInterrupt:
        sys.exit(130)
