"""Read local, seekable media without using an account, a network or a model."""

import base64
import io
import math
import os
import stat
import struct
import time
import wave
from contextlib import contextmanager
from dataclasses import dataclass
from fractions import Fraction
from pathlib import Path

import av
from PIL import Image, ImageChops, ImageStat


MAX_SOURCE_PIXELS = 8192 * 4320
MAX_LONG_SIDE = 1920
MAX_SHORT_SIDE = 1080
MAX_FRAME_BYTES = 384 * 1024
MAX_FRAMES = 12
MAX_SMALL_FRAMES = 48
SMALL_FRAME_PIXELS = 320 * 180
OVERVIEW_PROBES = MAX_FRAMES * 2
MAX_OVERVIEW_PIXELS = 800 * 450
OVERVIEW_ANCHORS = 6
MOTION_PREVIEW = (64, 36)
OVERVIEW_NOISE_PEAK = 16
OVERVIEW_DETAIL_PEAK = 64
OVERVIEW_NOISE_MEAN = 3
MAX_CHANGE_WINDOWS = 3
LOCAL_CHANGE_WEIGHT = 0.125
PAGE_IMAGE_BYTES = MAX_FRAME_BYTES * MAX_FRAMES
MAX_SIMILAR_DELTA = 10
MAX_SIMILAR_MEAN = 2.0
DECODE_SECONDS = 35
SAMPLE_RATE = 24000
MIN_SAMPLES = 300  # 12.5 ms
AUDIO_PROFILES = {"standard": (SAMPLE_RATE, 1), "preview": (16000, 1), "stereo": (48000, 2)}
AAC_BIT_RATES = {"standard": 64000, "preview": 32000, "stereo": 160000}
AUTO_AAC_SECONDS = {"standard": 3, "preview": 1}
AAC_CHUNK_SAMPLES = 8192
MAX_UPLOAD_BYTES = 32 * 1024 * 1024
SEEK_GAP = 3
EXTENSIONS = frozenset("""
    .mp4 .m4v .mov .3gp .3g2 .mkv .webm .avi .flv .wmv .mpeg .mpg .ts .mts .m2ts
    .wav .wave .mp3 .m4a .aac .ogg .oga .opus .flac .aif .aiff .wma .amr .caf .mka
""".split())
DEMUXERS = (
    "mov,mp4,m4a,3gp,3g2,mj2,matroska,webm,avi,flv,asf,mpeg,mpegts,"
    "wav,mp3,aac,ogg,flac,aiff,amr,caf"
)


class MediaError(Exception):
    """A diagnostic safe to return to a caller, without private decoder details."""


class NoAudioSamples(MediaError):
    """A valid interval can precede a delayed audio track."""


def _check_local(path: Path):
    if not path.is_absolute() or ".." in path.parts or "\0" in str(path):
        raise MediaError("Use an absolute local path, not a URL or a relative path.")
    if os.name == "nt":
        import ctypes

        if len(path.drive) != 2 or ":" in str(path)[2:] or os.path.isreserved(path):
            raise MediaError("Network paths, devices and alternate data streams are not supported.")
        if ctypes.windll.kernel32.GetDriveTypeW(path.anchor) not in (2, 3, 6):
            raise MediaError("Use a file on a local disk.")


def local_path(value: str, roots: tuple[Path, ...] = ()) -> Path:
    path = Path(value)
    _check_local(path)
    if roots and not any(path.is_relative_to(root) for root in roots):
        raise MediaError("File is outside the configured media folders.")
    # Avoid following a junction/symlink to a remote drive even during probing.
    for item in (*reversed(path.parents), path):
        if item.is_symlink() or item.is_junction():
            raise MediaError("Use the actual media location, not a symbolic link or junction.")
    resolved = path.resolve(strict=True)
    _check_local(resolved)
    if roots and not any(resolved.is_relative_to(root) for root in roots):
        raise MediaError("File is outside the configured media folders.")
    return resolved


@dataclass(frozen=True)
class Source:
    path: Path
    identity: tuple[int, int, int, int]
    meta: dict
    origin: float
    video_index: int | None
    audio_index: int | None


def _identity(file):
    info = os.fstat(file.fileno())
    if not stat.S_ISREG(info.st_mode) or not info.st_size:
        raise MediaError("Select a non-empty media file.")
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns


class SourceChanged(MediaError):
    pass


def check_source(source, roots):
    path = local_path(str(source.path), roots)
    with path.open("rb") as file:
        if _identity(file) != source.identity:
            raise SourceChanged("Media changed. Call get_metadata again.")


def check_video_upload(source, roots):
    check_source(source, roots)
    if not source.meta["has_video"] or source.path.suffix.lower() not in (".mp4", ".webm"):
        raise MediaError("Official viewing requires MP4 or WebM video. Use local mode for other formats.")
    if source.identity[2] > MAX_UPLOAD_BYTES:
        raise MediaError("Official upload exceeds 32 MiB. Use local mode or select a smaller file.")


def upload_bytes(source, roots):
    """Revalidate the approved file on the same handle, before and after reading."""
    path = local_path(str(source.path), roots)
    with path.open("rb") as file:
        if _identity(file) != source.identity:
            raise MediaError("Media changed since approval. Call get_metadata again.")
        data = file.read(MAX_UPLOAD_BYTES + 1)
        if _identity(file) != source.identity or len(data) != source.identity[2] or len(data) > MAX_UPLOAD_BYTES:
            raise MediaError("Media changed during upload preparation. Call get_metadata again.")
    if path.suffix.lower() == ".mp4" and data[4:8] == b"ftyp":
        return "clip.mp4", data, "video/mp4"
    if path.suffix.lower() == ".webm" and data.startswith(b"\x1a\x45\xdf\xa3") and b"webm" in data[:4096]:
        return "clip.webm", data, "video/webm"
    raise MediaError("This container is not suitable for official viewing. Use local mode.")


def _deny_external(*args):
    raise MediaError("External media references are not supported.")


@contextmanager
def _open(path: Path, roots: tuple[Path, ...], source: Source | None = None):
    path = local_path(str(path), roots)
    if path.suffix.lower() not in EXTENSIONS or not path.is_file():
        raise MediaError("Select a supported video or audio file, not a playlist or directory.")
    with path.open("rb") as file:
        identity = _identity(file)
        if source and identity != source.identity:
            raise MediaError("Media changed. Call get_metadata again.")
        options = {
            "format_whitelist": DEMUXERS,
            "protocol_whitelist": "none",
            "max_pixels": str(MAX_SOURCE_PIXELS),
            "max_streams": "64",
        }
        with av.open(file, mode="r", options=options, io_open=_deny_external, timeout=(8, 8)) as container:
            yield container, identity, path
        if _identity(file) != identity:
            raise MediaError("Media changed during reading. Call get_metadata again.")


def inspect_file(path: str, roots: tuple[Path, ...]) -> Source:
    with _open(Path(path), roots) as (container, identity, resolved):
        video = next((s for s in container.streams.video
                      if not s.disposition & av.stream.Disposition.attached_pic), None)
        audio = container.streams.best("audio")
        if video is None and audio is None:
            raise MediaError("No playable video or audio stream found.")
        origin = (container.start_time or 0) / av.time_base
        duration = (container.duration or 0) / av.time_base
        if duration <= 0:
            duration = max((float(s.duration * s.time_base) for s in (video, audio)
                            if s is not None and s.duration and s.time_base), default=0)
        if not math.isfinite(duration) or duration <= 0:
            raise MediaError("Duration unavailable. Use a complete, seekable media file.")
        width = height = 0
        fps = None
        if video is not None:
            width, height = video.cctx.width, video.cctx.height
            if not (0 < width * height <= MAX_SOURCE_PIXELS):
                raise MediaError("Unsupported source dimensions.")
            matrix = video.cctx.coded_side_data.get("display_matrix")
            if matrix and len(matrix) >= 8:
                x, y = struct.unpack_from("=ii", matrix)
                if abs(y) > abs(x):
                    width, height = height, width
            if video.average_rate and video.average_rate > 0:
                # A rounded NTSC rate can move a sample across the exclusive end.
                fps = float(video.average_rate)
        meta = dict(duration_seconds=duration, width=width, height=height, source_fps=fps,
                    has_video=video is not None, has_audio=audio is not None)
        if audio is not None:
            meta.update(source_sample_rate_hz=audio.cctx.sample_rate, source_channels=audio.cctx.channels)
        return Source(resolved, identity, meta, origin,
                      video.index if video is not None else None,
                      audio.index if audio is not None else None)


def _check_time(deadline: float):
    if time.monotonic() > deadline:
        raise MediaError("Decoding took too long. Request a shorter interval or lower fps.")


def _seek(container, stream, absolute: float):
    if absolute > (container.start_time or 0) / av.time_base:
        container.seek(math.floor(absolute / float(stream.time_base)), stream=stream, backward=True)


def output_size(source, resolution, crop):
    """Use the displayed, correctly oriented source as the crop coordinate system."""
    width, height = source.meta["width"], source.meta["height"]
    if crop:
        if (crop["x"] < 0 or crop["y"] < 0 or min(crop["width"], crop["height"]) < 1
                or crop["x"] + crop["width"] > width or crop["y"] + crop["height"] > height):
            raise MediaError("Crop must fit the displayed source dimensions from get_metadata.")
        width, height = crop["width"], crop["height"]
    if isinstance(resolution, dict):
        w, h = int(resolution["width"]), int(resolution["height"])
        if min(w, h) > MAX_SHORT_SIDE or max(w, h) > MAX_LONG_SIDE:
            raise MediaError("Exact size must fit 1920x1080 or 1080x1920.")
        return w, h
    scale = min(1, resolution / min(width, height), MAX_LONG_SIDE / max(width, height))
    return max(1, round(width * scale)), max(1, round(height * scale))


def frame_capacity(size):
    return MAX_SMALL_FRAMES if math.prod(size) <= SMALL_FRAME_PIXELS else MAX_FRAMES


def _render(frame, size, crop):
    if not 0 < frame.width * frame.height <= MAX_SOURCE_PIXELS:
        raise MediaError("Unsupported frame dimensions.")
    # Avoid converting the full source unless we need original pixels for a region.
    width, height = size[::-1] if abs(frame.rotation) == 90 else size
    image = frame.to_image() if crop else frame.to_image(width=width, height=height)
    if frame.rotation:
        image = image.rotate(frame.rotation, expand=True)
    if crop:
        x, y = crop["x"], crop["y"]
        right, bottom = x + crop["width"], y + crop["height"]
        if right > image.width or bottom > image.height:
            raise MediaError("Frame dimensions changed. Choose a smaller crop.")
        image = image.crop((x, y, right, bottom))
    if image.size != size:
        image = image.resize(size, Image.Resampling.LANCZOS)
    return image


def repeated(previous, image, policy):
    if previous is None or policy == "off":
        return False
    diff = ImageChops.difference(previous, image)
    if policy == "exact":
        return diff.getbbox() is None
    # Check the worst pixel as well as the mean: a changing label on a static
    # screen should not disappear just because most of the frame is unchanged.
    return (max(peak for _, peak in diff.getextrema()) <= MAX_SIMILAR_DELTA
            and max(ImageStat.Stat(diff).mean) <= MAX_SIMILAR_MEAN)


def select_overview(frames, metadata):
    """One bounded pass. Preserve coverage first, spend remaining slots on visible changes."""
    candidates, changes = [], []
    previous = None
    last_stamp = None
    count = 0
    for stamp, actual, image in frames:
        count += 1
        thumb = image.resize(MOTION_PREVIEW, Image.Resampling.BOX)
        if previous is not None:
            stats = ImageStat.Stat(ImageChops.difference(previous, thumb))
            peak = max(high for _, high in stats.extrema)
            mean = max(stats.mean)
            if peak <= OVERVIEW_NOISE_PEAK and mean <= OVERVIEW_NOISE_MEAN:
                # Ignore codec shimmer without losing e.g. a single bright pixel.
                detail = ImageChops.difference(candidates[-1][2], image)
                if max(high for _, high in detail.getextrema()) <= OVERVIEW_DETAIL_PEAK:
                    last_stamp = stamp
                    continue
            # A small localized change (e.g. a dialog on a still screen) matters too.
            score = mean + peak * LOCAL_CHANGE_WEIGHT
            changes.append((score, len(candidates), last_stamp, stamp))
        candidates.append((stamp, actual, image))
        previous, last_stamp = thumb, stamp
    changes.sort(key=lambda c: -c[0])
    metadata.update(probe_count=count, omitted_repeats=count - len(candidates))
    if changes:
        metadata["change_windows_seconds"] = sorted([a, b] for _, _, a, b in changes[:MAX_CHANGE_WINDOWS])
    if len(candidates) <= MAX_FRAMES:
        return candidates
    # Keep the first and last distinct frames; distribute anchors across the timeline,
    # rather than letting one busy scene displace the rest of a clip.
    selected = set()
    for i in range(OVERVIEW_ANCHORS):
        target = candidates[0][0] + (candidates[-1][0] - candidates[0][0]) * i / (OVERVIEW_ANCHORS - 1)
        selected.add(min(range(len(candidates)), key=lambda j: abs(candidates[j][0] - target)))
    for _, index, _, _ in changes:
        if len(selected) >= MAX_FRAMES:
            break
        selected.add(index)
    return [candidates[i] for i in sorted(selected)]


def encode_image(image, overview=False):
    limit = PAGE_IMAGE_BYTES // frame_capacity(image.size)
    # Prefer lossless capture for text, pixel art, and small preview frames.
    if not overview or math.prod(image.size) <= SMALL_FRAME_PIXELS:
        buf = io.BytesIO()
        image.save(buf, format="PNG", compress_level=2)
        if buf.tell() <= limit:
            return "image/png", base64.b64encode(buf.getbuffer()).decode("ascii")
    for quality in (85, 65, 45):
        buf = io.BytesIO()
        image.save(buf, format="JPEG", quality=quality)
        if buf.tell() <= limit:
            return "image/jpeg", base64.b64encode(buf.getbuffer()).decode("ascii")
    raise MediaError("Frame exceeds the page budget. Reduce resolution.")


def read_frames(source, roots, targets, end, size, crop, deadline):
    """Sample the displayed frame at each target, seeking over long gaps."""
    with _open(source.path, roots, source) as (container, _, _):
        stream = container.streams[source.video_index]
        stream.cctx.thread_count = 2
        last = current = following = None
        for target in targets:
            _check_time(deadline)
            if last is None or target - last > SEEK_GAP:
                _seek(container, stream, source.origin + target)
                frames = container.decode(stream)
                current = None
                following = next(frames, None)
            last = target
            while following is not None:
                _check_time(deadline)
                if following.time is None:
                    raise MediaError("Missing video timestamps.")
                stamp = following.time - source.origin
                if stamp >= end or stamp > target + 1e-7:
                    break
                current, following = following, next(frames, None)
            if current is None:
                # A track may begin after the container's first audio packet.
                if following is None or following.time - source.origin >= end:
                    continue
                if following.time - source.origin - target > 0.05:
                    continue
                current, following = following, next(frames, None)
            if following is None and current.duration:
                if current.time + float(current.duration * current.time_base) <= source.origin + target:
                    break
            yield (round(target, 6), round(current.time - source.origin, 6),
                   _render(current, size, crop))


def _encode_m4a(pcm, rate, channels, bit_rate, deadline):
    """Encode only the selected samples, without copying source tags or writing a file."""
    stride = channels * 2
    layout = "mono" if channels == 1 else "stereo"
    buf = io.BytesIO()
    with av.open(buf, "w", format="ipod", options={"movie_timescale": str(rate)}) as container:
        stream = container.add_stream("aac", rate=rate)
        stream.cctx.layout = layout
        stream.cctx.bit_rate = bit_rate
        stream.cctx.thread_count = 1
        stream.cctx.options = {"aac_coder": "fast"}
        time_base = Fraction(1, rate)
        for pos in range(0, len(pcm), AAC_CHUNK_SAMPLES * stride):
            _check_time(deadline)
            part = pcm[pos:pos + AAC_CHUNK_SAMPLES * stride]
            frame = av.AudioFrame(format="s16", layout=layout, samples=len(part) // stride)
            frame.sample_rate, frame.time_base, frame.pts = rate, time_base, pos // stride
            frame.planes[0].update(part)
            container.mux(stream.encode(frame))
        container.mux(stream.encode(None))
    return buf.getvalue()


def _encode_audio(pcm, profile, audio_format, deadline):
    rate, channels = AUDIO_PROFILES[profile]
    duration = len(pcm) / (rate * channels * 2)
    # Keep short, timing-sensitive effects and spatial checks lossless by default.
    if audio_format == "m4a" or (audio_format == "auto" and duration >= AUTO_AAC_SECONDS.get(profile, math.inf)):
        try:
            data = _encode_m4a(pcm, rate, channels, AAC_BIT_RATES[profile], deadline)
        except (av.FFmpegError, ValueError, LookupError) as exc:
            if audio_format == "m4a":
                raise MediaError("M4A encoding unavailable. Choose audio_format=wav.") from exc
        else:
            if audio_format == "m4a" or len(data) < len(pcm):
                return "audio/mp4", base64.b64encode(data).decode("ascii")
    buf = io.BytesIO()
    with wave.open(buf, "wb") as out:
        out.setparams((channels, 2, rate, 0, "NONE", "not compressed"))
        out.writeframes(pcm)
    return "audio/wav", base64.b64encode(buf.getbuffer()).decode("ascii")


def read_audio(source, roots, start, end, deadline, profile="standard", audio_format="auto"):
    """Trim on the media timeline after resampling; preserve gaps between packets."""
    rate, channels = AUDIO_PROFILES[profile]
    stride = channels * 2
    minimum = round(MIN_SAMPLES * rate / SAMPLE_RATE)
    first = round((source.origin + start) * rate)
    limit = round((source.origin + end) * rate)
    if limit - first < minimum:
        raise MediaError("Audio needs at least 12.5 ms. Choose a longer interval.")
    pcm = bytearray((limit - first) * stride)
    begin, finish = limit, first
    with _open(source.path, roots, source) as (container, _, _):
        stream = container.streams[source.audio_index]
        _seek(container, stream, source.origin + max(0, start - 0.5))
        resampler = av.AudioResampler(format="s16", layout="mono" if channels == 1 else "stereo", rate=rate)

        def samples():
            for frame in container.decode(stream):
                _check_time(deadline)
                yield from resampler.resample(frame)
            yield from resampler.resample(None)

        for frame in samples():
            if frame.time is None:
                raise MediaError("Missing audio timestamps.")
            offset = round(frame.time * rate)
            if offset >= limit:
                break
            left, right = max(first, offset), min(limit, offset + frame.samples)
            if left < right:
                pcm[stride * (left - first):stride * (right - first)] = memoryview(frame.planes[0])[
                    stride * (left - offset):stride * (right - offset)]
                begin, finish = min(begin, left), max(finish, right)
    if finish - begin < minimum:
        raise NoAudioSamples("No usable audio samples in this interval.")
    samples = memoryview(pcm)[stride * (begin - first):stride * (finish - first)]
    mime, data = _encode_audio(samples, profile, audio_format, deadline)
    return (round(begin / rate - source.origin, 6),
            round(finish / rate - source.origin, 6),
            mime, data)
