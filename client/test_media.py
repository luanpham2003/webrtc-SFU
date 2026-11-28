"""Headless-runnable tests for the pure media helpers.

Run anywhere (no audio device needed):
    python -m client.test_media
"""
import numpy as np
import av

from client.media import build_audio_frame, decode_to_mono, mix_chunks, CHUNK, RATE


def test_roundtrip():
    pcm = np.full(CHUNK, 777, dtype=np.int16)
    f = build_audio_frame(pcm, pts=48000)
    assert f.samples == CHUNK and f.sample_rate == RATE
    back = decode_to_mono(f)
    assert np.array_equal(back, pcm)


def test_packed_stereo_downmix():
    data = np.zeros((1, CHUNK * 2), dtype=np.int16)
    data[0, 0::2] = 100   # left
    data[0, 1::2] = 300   # right
    g = av.AudioFrame.from_ndarray(data, format="s16", layout="stereo")
    g.sample_rate = RATE
    m = decode_to_mono(g)
    assert m is not None and m.shape == (CHUNK,) and m[0] == 200


def test_planar_float_downmix():
    planar = np.zeros((2, CHUNK), dtype=np.float32)
    planar[0][:] = 100 / 32768
    planar[1][:] = 300 / 32768
    g = av.AudioFrame.from_ndarray(planar, format="fltp", layout="stereo")
    g.sample_rate = RATE
    m = decode_to_mono(g)
    assert m is not None and m.dtype == np.int16 and abs(int(m[0]) - 200) <= 2


def test_wrong_rate_rejected():
    pcm = np.zeros(CHUNK, dtype=np.int16)
    f = build_audio_frame(pcm, 0)
    f.sample_rate = 44100
    assert decode_to_mono(f) is None


def test_mixer_saturation():
    mixed = mix_chunks([np.full(CHUNK, 20000, np.int16)] * 2)
    assert mixed[0] == 32767          # 40000 clamps to +32767
    assert mix_chunks([]).max() == 0  # silence pad
    one = mix_chunks([np.full(CHUNK // 2, -5000, np.int16)])
    assert one[0] == -5000 and one[CHUNK // 2] == 0


if __name__ == "__main__":
    test_roundtrip()
    test_packed_stereo_downmix()
    test_planar_float_downmix()
    test_wrong_rate_rejected()
    test_mixer_saturation()
    print("ALL MEDIA TESTS PASSED")
