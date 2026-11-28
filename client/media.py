"""Media: microphone capture, speaker mixing, and pure frame helpers.

Device-independent helpers (build_audio_frame, mix_chunks, decode_to_mono)
live at module level so they can be unit-tested on a headless machine. The
Microphone/Mixer device classes require an audio device (Windows via
sounddevice/WASAPI).
"""
from __future__ import annotations

import asyncio
import time
import collections
import fractions
import threading
from typing import Deque, Dict

import av
import numpy as np
import sounddevice as sd
from aiortc.mediastreams import MediaStreamTrack

RATE = 48_000          # 48 kHz everywhere: Opus native rate, Windows friendly
CHUNK = 960            # 20 ms of mono samples per frame
MAX_BUFFERED_CHUNKS = 50


# ---------------------------------------------------------------------------
# Pure helpers (testable without audio devices)
# ---------------------------------------------------------------------------

def build_audio_frame(pcm_mono: np.ndarray, pts: int) -> av.AudioFrame:
    """Wrap int16 mono samples into an AV AudioFrame for aiortc."""
    pcm = np.ascontiguousarray(pcm_mono, dtype=np.int16).reshape(1, -1)
    frame = av.AudioFrame.from_ndarray(pcm, format="s16", layout="mono")
    frame.sample_rate = RATE
    frame.time_base = fractions.Fraction(1, RATE)
    frame.pts = pts
    return frame


def decode_to_mono(frame: av.AudioFrame) -> np.ndarray | None:
    """Remote audio frame -> int16 mono array (None if unusable).

    Handles both packed (s16) and planar (fltp) layouts:
      - packed:  shape (1, samples*channels)  -> reshape + per-sample mean
      - planar:  shape (channels, samples)    -> mean across planes
    """
    if frame.sample_rate != RATE:
        return None
    arr = np.asarray(frame.to_ndarray())
    src_is_float = np.issubdtype(arr.dtype, np.floating)
    n_ch = len(frame.layout.channels)
    if n_ch == 1:
        mono = arr.reshape(-1).astype(np.float64)
    elif arr.shape[0] == n_ch:  # planar: (channels, samples)
        mono = arr.astype(np.float64).mean(axis=0)
    else:                       # packed interleaved: (1, samples*n_ch)
        mono = arr.reshape(-1, n_ch).astype(np.float64).mean(axis=1)
    if src_is_float:
        mono = np.clip(mono, -1.0, 1.0) * 32767.0
    mono = np.rint(mono).astype(np.int16)
    return np.ascontiguousarray(mono, dtype=np.int16)


def mix_chunks(chunks: list[np.ndarray]) -> np.ndarray:
    """Sum int16 chunks with saturation clipping; empty list -> zeros."""
    if not chunks:
        return np.zeros(CHUNK, dtype=np.int16)
    acc = np.zeros(CHUNK, dtype=np.int32)
    for c in chunks:
        acc[: len(c)] += c.astype(np.int32)[:CHUNK]
    return np.clip(acc, -32768, 32767).astype(np.int16)


class _MicStopped(Exception):
    pass


import wave as _wave  # noqa: E402


class WavSink:
    """Appends int16 mono chunks into a WAV file (headless RX recorder)."""

    def __init__(self, path: str) -> None:
        self._wf = _wave.open(path, "wb")
        self._wf.setnchannels(1)
        self._wf.setsampwidth(2)
        self._wf.setframerate(RATE)
        self._closed = False

    def push(self, chunk: np.ndarray) -> None:
        if self._closed:
            return
        data = np.ascontiguousarray(chunk, dtype=np.int16)[:CHUNK]
        if len(data) < CHUNK:
            data = np.concatenate([data, np.zeros(CHUNK - len(data), np.int16)])
        self._wf.writeframes(data.tobytes())

    def close(self) -> None:
        if not self._closed:
            self._closed = True
            self._wf.close()


# ---------------------------------------------------------------------------
# Microphone -> aiortc track (TX side)
# ---------------------------------------------------------------------------

class MicTrack(MediaStreamTrack):
    """Publishable mic track; frames flow only while `gate` is open (PTT)."""

    kind = "audio"

    def __init__(self, device=None) -> None:
        super().__init__()
        self.gate = False                 # True while holding the floor
        self._queue: asyncio.Queue = asyncio.Queue(maxsize=MAX_BUFFERED_CHUNKS)
        self._pts = 0
        self._loop: asyncio.AbstractEventLoop | None = None
        self._stream: sd.InputStream | None = None
        self._device = device
        self._stopped = False

    def start(self) -> None:
        if self._stream is not None:
            return
        self._loop = asyncio.get_running_loop()
        try:
            self._stream = sd.InputStream(
                samplerate=RATE, channels=1, dtype="int16",
                blocksize=CHUNK, device=self._device,
                callback=self._on_audio,
            )
            self._stream.start()
        except Exception as exc:  # noqa: BLE001
            print(f"[media] WARNING: cannot open microphone ({exc}); TX disabled")
            self._stream = None

    def stop_device(self) -> None:
        if self._stream is not None:
            self._stream.stop()
            self._stream.close()
            self._stream = None

    # capture callback runs on the PortAudio thread
    def _on_audio(self, indata, frames, tinfo, status) -> None:  # noqa: ANN001
        if not self.gate or self._loop is None or self._stopped:
            return                        # PTT idle: drop frames -> no RTP
        data = indata.copy().reshape(-1)

        def push() -> None:
            if not self._queue.full():
                self._queue.put_nowait(data)

        self._loop.call_soon_threadsafe(push)

    async def recv(self) -> av.AudioFrame:
        if self._stopped:
            raise _MicStopped()
        data = await self._queue.get()
        frame = build_audio_frame(data, self._pts)
        self._pts += len(data)
        return frame

    def stop(self) -> None:
        self._stopped = True
        self.stop_device()
        super().stop()



# ---------------------------------------------------------------------------
# Speaker output with software mixer (RX side)
# ---------------------------------------------------------------------------

class Mixer:
    """Mixes N remote tracks into one speaker stream.

    Each source has a small deque of int16 chunks; the PortAudio callback
    pops one chunk per non-empty source and sums them. Half-duplex means
    normally only ONE source is active, so naive summing is fine.
    """

    def __init__(self, device=None) -> None:
        self._sources: Dict[str, Deque[np.ndarray]] = {}
        self._lock = threading.Lock()
        self._stream: sd.OutputStream | None = None
        self._device = device

    def add_source(self, src_id: str) -> None:
        with self._lock:
            self._sources.setdefault(src_id, collections.deque())
            self._ensure_stream()

    def remove_source(self, src_id: str) -> None:
        with self._lock:
            self._sources.pop(src_id, None)

    def push(self, src_id: str, chunk: np.ndarray) -> None:
        with self._lock:
            dq = self._sources.get(src_id)
            if dq is not None and len(dq) < MAX_BUFFERED_CHUNKS:
                dq.append(chunk)

    def close(self) -> None:
        if self._stream is not None:
            self._stream.stop()
            self._stream.close()
            self._stream = None

    def _ensure_stream(self) -> None:
        if self._stream is None:
            try:
                self._stream = sd.OutputStream(
                    samplerate=RATE, channels=1, dtype="int16",
                    blocksize=CHUNK, device=self._device,
                    callback=self._on_playback,
                )
                self._stream.start()
            except Exception as exc:  # noqa: BLE001
                print(f"[media] WARNING: cannot open speakers ({exc}); RX muted")
                self._stream = None

    # playback callback runs on the PortAudio thread
    def _on_playback(self, outdata, frames, tinfo, status) -> None:  # noqa: ANN001
        outdata[:] = 0
        with self._lock:
            picked = [dq.popleft() for dq in self._sources.values() if dq]
        if picked:
            mixed = mix_chunks(picked)
            n = min(len(mixed), frames)
            outdata[:n, 0] = mixed[:n]


# ---------------------------------------------------------------------------
# File-based sender + helpers for headless bots (no audio devices needed)
# ---------------------------------------------------------------------------

def _decode_wav_mono(path: str) -> list[np.ndarray]:
    """Decode any audio file into a list of fixed-size int16 mono chunks."""
    resampler = av.AudioResampler(format="s16", layout="mono", rate=RATE)
    buf = np.zeros(0, dtype=np.int16)
    out: list[np.ndarray] = []
    for frame in av.open(path).decode(audio=0):
        for rf in resampler.resample(frame):
            data = np.asarray(rf.to_ndarray()).reshape(-1).astype(np.int16)
            buf = np.concatenate([buf, data])
            n_complete = len(buf) // CHUNK * CHUNK
            if n_complete:
                out.extend(buf[:n_complete].reshape(-1, CHUNK))
                buf = buf[n_complete:]
    if len(buf):  # pad trailing partial chunk
        padded = np.zeros(CHUNK, dtype=np.int16)
        padded[:len(buf)] = buf
        out.append(padded)
    return out or [np.zeros(CHUNK, dtype=np.int16)]


class PcmLoopTrack(MediaStreamTrack):
    """Sends a looping WAV/audio file instead of the microphone.

    Duck-types MicTrack (`.gate`, `.start()`, `.stop()`) so FloorController
    drives it identically. Used by headless bots (--send-wav).
    """

    kind = "audio"

    def __init__(self, path: str) -> None:
        super().__init__()
        self.gate = False
        self._chunks = _decode_wav_mono(path)
        self._i = 0
        self._t0: float | None = None
        self._stopped = False

    def start(self) -> None:      # parity with MicTrack; nothing to open
        pass

    def stop(self) -> None:
        self._stopped = True
        super().stop()

    async def recv(self) -> av.AudioFrame:
        while not self.gate and not self._stopped:
            await asyncio.sleep(0.02)      # paused (PTT released): send nothing
        if self._stopped:
            raise _MicStopped()

        now = time.monotonic()
        if self._t0 is None:
            self._t0 = now
        step = CHUNK / RATE
        delay = self._t0 + (self._i + 1) * step - now
        if delay < -step * 10:             # re-gated after long pause: rebaseline
            self._t0 = now - self._i * step
            delay = 0.0
        if delay > 0:
            await asyncio.sleep(delay)

        chunk = self._chunks[self._i % len(self._chunks)]
        frame = build_audio_frame(chunk, pts=self._i * CHUNK)
        self._i += 1
        return frame
