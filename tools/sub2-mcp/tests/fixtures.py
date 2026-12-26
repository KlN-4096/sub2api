"""Small, local, synthetic acceptance data. No user media is needed."""

from array import array
from fractions import Fraction
import math
from pathlib import Path
import wave

import av
from PIL import Image


def tones(path: Path, seconds=2):
    rate = 16000
    pcm = array("h", (round(18000 * math.sin(math.tau * (440 if i < rate else 880) * i / rate))
                      for i in range(seconds * rate)))
    with wave.open(str(path), "wb") as file:
        file.setparams((1, 2, rate, 0, "NONE", "not compressed"))
        file.writeframes(pcm.tobytes())
    return pcm


def video(path: Path, sound=True, rotation=0, offset=0, seconds=2, audio_start=0, split=False):
    fps, rate = 12, 24000
    webm = path.suffix == ".webm"
    with av.open(path, "w") as container:
        v = container.add_stream("libvpx" if webm else "mpeg4", rate=fps)
        v.cctx.width, v.cctx.height, v.cctx.pix_fmt = 160, 90, "yuv420p"
        v.cctx.gop_size = fps
        if rotation:
            v.set_display_rotation(rotation)
        if sound:
            a = container.add_stream("libopus" if webm else "aac", rate=rate)
            a.cctx.layout = "mono"
        for i in range(fps * seconds):
            color = "red" if i < fps else "blue"
            image = Image.new("RGB", (160, 90), color)
            if split:
                image.paste("lime", (80, 0, 160, 90))
            frame = av.VideoFrame.from_image(image)
            frame.pts = i + offset * fps
            container.mux(v.encode(frame))
            if sound and i >= audio_start * fps:
                freq = 440 if i < fps else 880
                count = rate // fps
                audio = av.AudioFrame(format="s16", layout="mono", samples=count)
                audio.sample_rate = rate
                audio.pts = i * count + offset * rate
                samples = array("h", (round(16000 * math.sin(math.tau * freq * n / rate))
                                      for n in range(i * count, (i + 1) * count)))
                audio.planes[0].update(samples.tobytes())
                container.mux(a.encode(audio))
        container.mux(v.encode(None))
        if sound:
            container.mux(a.encode(None))


def mp3(path):
    rate = 24000
    with av.open(path, "w") as container:
        stream = container.add_stream("libmp3lame", rate=rate)
        stream.cctx.layout = "mono"
        for i in range(2):
            frame = av.AudioFrame(format="s16p", layout="mono", samples=rate)
            frame.pts, frame.sample_rate = i * rate, rate
            frequency = 440 * (i + 1)
            samples = array("h", (round(18000 * math.sin(math.tau * frequency * n / rate))
                                  for n in range(rate)))
            frame.planes[0].update(samples.tobytes())
            container.mux(stream.encode(frame))
        container.mux(stream.encode(None))


def ntsc_video(path):
    with av.open(path, "w") as container:
        stream = container.add_stream("mpeg4", rate=Fraction(30000, 1001))
        stream.cctx.width, stream.cctx.height, stream.cctx.pix_fmt = 352, 198, "yuv420p"
        for i in range(24):
            frame = av.VideoFrame.from_image(Image.new("RGB", (352, 198), "red" if i < 12 else "blue"))
            frame.pts = i
            container.mux(stream.encode(frame))
        container.mux(stream.encode(None))
