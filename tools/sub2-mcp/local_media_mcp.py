"""Local media library. Does not know about the gateway or credentials."""

from collections import OrderedDict
from dataclasses import dataclass
import json
import math
import re
import secrets
import time

import av
from mcp import types

from media import (
    AUDIO_PROFILES, DECODE_SECONDS, MAX_FRAMES, MAX_LONG_SIDE, MAX_SHORT_SIDE, MIN_SAMPLES, SAMPLE_RATE,
    MediaError, NoAudioSamples, check_source, encode_image, frame_capacity, inspect_file,
    output_size, read_audio, read_frames, repeated,
)

MAX_AUDIO_SECONDS = 30
MAX_WINDOW = 10800
MAX_REFERENCES = 128
DEFAULT_RESOLUTION = 360
MAX_OFFSET = 31_536_000
MIN_AUDIO_SECONDS = MIN_SAMPLES / SAMPLE_RATE
TIME_EPSILON = 1e-8
INSTRUCTIONS = (
    "Inspect only local media selected by the user. Call get_metadata once; reuse source_ref. "
    "For an overview use modalities=['frames'] and omit fps. For a small detail, set crop in "
    "the original displayed pixel coordinates before resizing. For quick action inspect a short "
    "interval at higher fps and leave deduplicate off. Ask for audio only when audio_read is "
    "listed and the current model accepts audio. Read the actual media blocks, not a transcript. "
    "In code mode emit each block using text(b.text), image(b) or audio(b) according to b.type. "
    "If the host omits media, say what was unavailable; never invent what you saw or heard. "
    "For the next page copy next_cursor and keep all other arguments unchanged."
)


def claude_host(client):
    labels = (getattr(client, "name", None), getattr(client, "title", None))
    return any(re.search(r"(^|[^a-z])claude(?:code|ai)?($|[^a-z])", label or "", re.I)
               for label in labels)


def audio_enabled(mode, client):
    # A client handshake is not a guarantee that the selected model hears audio.
    return mode != "claude" and not claude_host(client)


def _tool(name, description, properties, required=()):
    return types.Tool(
        name=name, description=description,
        inputSchema={"type": "object", "properties": properties, "required": list(required),
                     "additionalProperties": False},
        annotations=types.ToolAnnotations(readOnlyHint=True, destructiveHint=False,
                                          openWorldHint=False),
    )


def tools(with_audio=True, official=False):
    path = {"type": "string", "minLength": 1, "maxLength": 4096,
            "description": "Absolute local path to a media file selected by the user."}
    ref = {"type": "string", "minLength": 1, "maxLength": 128,
           "description": "Copy source_ref from get_metadata; do not invent a reference."}
    window = {
        "start": {"type": "number", "minimum": 0, "maximum": MAX_OFFSET, "default": 0,
                  "description": "Inclusive start in seconds."},
        "end": {"type": ["number", "null"], "exclusiveMinimum": 0, "maximum": MAX_OFFSET,
                "description": "Exclusive end in seconds. Up to 3 hours per window."},
        "cursor": {"type": ["string", "null"], "minLength": 1, "maxLength": 128,
                   "description": "Copy next_cursor; repeat all other arguments unchanged."},
    }
    side = {"type": "integer", "minimum": 16, "maximum": MAX_LONG_SIDE}
    origin = {"type": "integer", "minimum": 0}
    extent = {"type": "integer", "minimum": 1}
    modes = ["frames", "audio"] if with_audio else ["frames"]
    sound_hint = (
        "Request audio only when the model can hear it. Up to 30 seconds per page. "
        "In code mode emit image(block) and audio(block) individually."
        if with_audio else
        "This client receives images only, not audio or transcripts. Never infer sound from frames."
    )
    listed = [
        _tool("get_metadata",
              "Inspect a local video or audio file. Returns source_ref, duration, dimensions, "
              "source_fps and audio availability, without uploading the source.",
              {"path": path}, ["path"]),
        _tool("video_view",
              "Inspect a local video after get_metadata. Use ['frames'] for an overview or [] "
              "for metadata. Up to 12 regular or 48 small images per page. Follow next_cursor "
              "for more. " + sound_hint,
              {"source_ref": ref, **window,
               "modalities": {"type": "array", "items": {"enum": modes},
                              "uniqueItems": True, "maxItems": len(modes), "default": ["frames"]},
               "fps": {"type": "number", "exclusiveMinimum": 0, "maximum": 60,
                       "description": "Samples per second. Omit for up to 12 overview frames."},
               "crop": {
                   "type": "object", "additionalProperties": False,
                   "description": "Region in displayed source pixels from top left, before resizing.",
                   "properties": {"x": origin, "y": origin, "width": extent, "height": extent},
                   "required": ["x", "y", "width", "height"],
               },
               "deduplicate": {
                   "type": "string", "enum": ["off", "exact", "similar"], "default": "off",
                   "description": "Group adjacent identical or nearly identical samples on this page. "
                                  "Use off for subtle motion, timing, or small text.",
               },
               "resolution": {
                   "description": "Maximum short side in pixels, or exact width and height.",
                   "anyOf": [{**side, "maximum": MAX_SHORT_SIDE},
                             {"type": "object", "properties": {"width": side, "height": side},
                              "additionalProperties": False, "required": ["width", "height"]}],
               }}, ["source_ref"]),
    ]
    view = listed[1]
    if official:
        view.inputSchema["properties"]["engine"] = {
            "type": "string", "enum": ["local", "official"], "default": "local",
            "description": "Only when the user explicitly asks for official viewing: upload the entire "
                           "MP4/WebM (up to 32 MiB) via Sub2. A time window does NOT limit the upload. "
                           "Crop, deduplication, audio profiles and exact sizes require local mode.",
        }
        view.annotations.openWorldHint = True
        view.annotations.readOnlyHint = False
    if with_audio:
        profile = {
            "type": "string", "enum": list(AUDIO_PROFILES), "default": "standard",
            "description": "Local WAV: standard 24 kHz mono, preview 16 kHz mono for speech, "
                           "stereo 48 kHz only for short spatial/quality checks. Does not request audio.",
        }
        view.inputSchema["properties"]["audio_profile"] = profile
        listed.append(_tool(
            "audio_read",
            "Listen to an audio file or video soundtrack. Provide either path or source_ref. "
            "Returns original sound as mono WAV, not text. Up to 30 seconds per page. "
            "Use only if the model accepts audio. Follow next_cursor for more.",
            {"path": path, "source_ref": ref, "audio_profile": profile, **window},
        ))
    return listed


def text(value):
    return types.TextContent(type="text", text=value)


def result(metadata, blocks=()):
    return types.CallToolResult(
        content=[text(json.dumps(metadata, ensure_ascii=False, separators=(",", ":"))), *blocks],
        # Codex direct tools prefer structuredContent *instead of* media blocks.
        structuredContent=None if blocks else metadata,
    )


def remember(cache, value):
    if len(cache) >= MAX_REFERENCES:
        cache.popitem(last=False)
    key = secrets.token_urlsafe(18)
    cache[key] = value
    return key


@dataclass(frozen=True)
class Page:
    start: float
    end: float
    more: bool
    sound: bool
    size: tuple[int, int] | None
    targets: list[float]
    metadata: dict


def _page(args, source, page) -> Page:
    """Use one absolute timeline for video and audio, even across cursor boundaries."""
    meta = source.meta
    start = args.get("start", 0)
    end = args.get("end")
    if end is None:
        end = min(start + MAX_WINDOW, meta["duration_seconds"])
    if not start < end or end - start > MAX_WINDOW or start >= meta["duration_seconds"]:
        raise MediaError("Choose start < end within the file, at most 10800 seconds apart.")
    end = min(end, meta["duration_seconds"])
    span = end - start
    modes = args["modalities"]
    images = "frames" in modes
    sound = "audio" in modes and meta["has_audio"]
    if images and not meta["has_video"]:
        raise MediaError("Audio-only file. Use audio_read.")
    if not images and not sound:
        raise MediaError("The source has no audio track.")
    if not images and ("crop" in args or args.get("deduplicate", "off") != "off"):
        raise MediaError("Cropping and deduplication require the frames modality.")
    if sound and not images and span < MIN_AUDIO_SECONDS - TIME_EPSILON:
        raise MediaError("Audio needs at least 12.5 ms. Choose a longer interval.")

    page_span = min(span, MAX_AUDIO_SECONDS) if sound else span
    size = None
    if images:
        size = output_size(source, args.get("resolution", DEFAULT_RESOLUTION), args.get("crop"))
        fps = args.get("fps", min(2.0, MAX_FRAMES / span))
        if meta["source_fps"]:
            fps = min(fps, meta["source_fps"])
        capacity = frame_capacity(size)
        page_span = min(page_span, capacity / fps)
    # Work relative to the requested start to avoid cancellation in the grid
    # arithmetic when a high-fps read starts many hours into a recording.
    left = page * page_span
    right = min((page + 1) * page_span, span)
    if span - right < TIME_EPSILON / (max(fps, 1) if images else 1):
        right = span
    # If a boundary would leave a tiny final clip, split the last two
    # windows evenly. Both remain within the frame and audio budgets.
    if sound and 0 < span - right < MIN_AUDIO_SECONDS:
        right = (left + span) / 2
    elif sound and page and 0 < span - left < MIN_AUDIO_SECONDS:
        left = ((page - 1) * page_span + span) / 2
    page_end = end if right == span else start + right
    metadata = dict(start_seconds=round(start + left, 6), end_seconds=round(page_end, 6),
                    window_seconds=[start, end], frame_count=0,
                    audio_status="not_requested" if "audio" not in modes else "no_audio_stream")
    targets = []
    if images:
        # Always use the original grid; rounding page-local intervals causes drift.
        first = 0 if page == 0 else max(1, math.ceil(left * fps - TIME_EPSILON))
        last = max(1, math.ceil(right * fps - TIME_EPSILON))
        targets = [start + i / fps for i in range(first, min(last, first + capacity))
                   if start + i / fps < page_end]
        metadata.update(sample_fps=fps, timestamp_basis="sample_grid_seconds",
                        frame_size={"width": size[0], "height": size[1]})
        if "crop" in args:
            metadata["crop"] = args["crop"]
    return Page(start + left, page_end, right < span, sound, size, targets, metadata)


def _add_frames(blocks, metadata, frames, policy):
    """Collapse runs, retaining every sample timestamp and its source presentation time."""
    previous = None
    grid, pts, groups = [], [], []
    for stamp, actual, image in frames:
        grid.append(stamp)
        pts.append(actual)
        if repeated(previous, image, policy):
            groups[-1] += 1
            continue
        previous = image
        groups.append(1)
        mime, data = encode_image(image)
        blocks.extend((text(f"Frame at {stamp:.6f} s"),
                       types.ImageContent(type="image", mimeType=mime, data=data)))
    metadata.update(frame_count=len(groups), sampled_timestamps_seconds=grid,
                    source_timestamps_seconds=pts)
    if policy != "off":
        metadata.update(deduplicate=policy, samples_per_image=groups,
                        omitted_repeats=len(grid) - len(groups))
        pos = 0
        for index, count in enumerate(groups):
            if count > 1:
                blocks[index * 2] = text(
                    f"Frame at {grid[pos]:.6f} s; represents {count} {policy} samples "
                    f"through {grid[pos + count - 1]:.6f} s.")
            pos += count


class Library:
    def __init__(self, roots=()):
        self.roots = roots
        self.sources = OrderedDict()
        self.pages = OrderedDict()

    def source(self, ref):
        if ref not in self.sources:
            raise MediaError("Unknown or expired source_ref. Call get_metadata again.")
        self.sources.move_to_end(ref)
        return self.sources[ref]

    def read(self, name, args, with_audio=True):
        if name not in ("get_metadata", "video_view", "audio_read"):
            raise MediaError("Unknown media tool.")
        if not with_audio and (name == "audio_read" or "audio" in args.get("modalities", [])):
            raise MediaError("Audio is unavailable in frames-only mode.")
        for value in args.values():
            if isinstance(value, float) and not math.isfinite(value):
                raise MediaError("Use finite numeric arguments.")
        if ("path" in args) == ("source_ref" in args):
            raise MediaError("Provide exactly one of path or source_ref.")

        cursor = args.get("cursor")
        selection = {k: v for k, v in args.items() if k != "cursor"}
        ref = args.get("source_ref")
        page = 0
        if cursor:
            saved = self.pages.get(cursor)
            if not saved or saved[:2] != (name, selection):
                raise MediaError("Invalid cursor. Keep all other arguments unchanged or restart.")
            del self.pages[cursor]
            ref, page = saved[2:]
        if not ref:
            source = inspect_file(args["path"], self.roots)
            ref = remember(self.sources, source)
        else:
            source = self.source(ref)
        metadata = {**source.meta, "source_ref": ref,
                    "audio_mode": "native" if with_audio else "frames_only"}
        if name == "get_metadata":
            return result(metadata)
        if args.get("modalities") == []:
            check_source(source, self.roots)
            return result(metadata)
        if not with_audio and not source.meta["has_video"]:
            raise MediaError("This client only supports metadata for audio-only files.")
        default_modes = ["audio"] if name == "audio_read" else ["frames"]
        options = {"modalities": default_modes, **args}
        window = _page(options, source, page)
        metadata.update(window.metadata)
        blocks = []
        deadline = time.monotonic() + DECODE_SECONDS
        if window.targets:
            frames = read_frames(source, self.roots, window.targets, window.end,
                                 window.size, args.get("crop"), deadline)
            _add_frames(blocks, metadata, frames, args.get("deduplicate", "off"))
        if window.sound:
            try:
                profile = args.get("audio_profile", "standard")
                a, b, data = read_audio(source, self.roots, window.start, window.end, deadline, profile)
                blocks.extend((text(f"Audio [{a:.6f}, {b:.6f}) s"),
                               types.AudioContent(type="audio", mimeType="audio/wav", data=data)))
                rate, channels = AUDIO_PROFILES[profile]
                metadata.update(audio_status="present", audio_start_seconds=a, audio_end_seconds=b,
                                audio_profile=profile, sample_rate_hz=rate, channels=channels)
            except NoAudioSamples:
                metadata["audio_status"] = "no_samples_in_window"
            except (MediaError, av.FFmpegError) as exc:
                if not blocks:
                    raise
                metadata.update(audio_status="unavailable",
                                audio_error=str(exc) if isinstance(exc, MediaError)
                                else "Cannot decode the audio track. Try audio_read separately.")
        if not blocks and not window.more and metadata["audio_status"] != "no_samples_in_window":
            raise MediaError("No samples in this interval. Adjust start, end or fps.")
        if window.more:
            metadata["next_cursor"] = remember(self.pages, (name, selection, ref, page + 1))
        return result(metadata, blocks)
