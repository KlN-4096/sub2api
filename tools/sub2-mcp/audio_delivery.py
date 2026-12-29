"""Deliver file-backed audio without accepting paths or filenames from an MCP call."""

import base64
import io
from pathlib import Path
import secrets
import wave

from gateway import MAX_RESULT, codex_host
from local_media_mcp import result
from media import MediaError, local_path


AUDIO_CAPABILITY = "top.klno.sub2/audio"
EXTENSIONS = {"audio/wav": ".wav", "audio/mp4": ".m4a", "audio/mpeg": ".mp3"}


def native_audio(mode, client, capabilities=None):
    """Explicit mode wins. MCP 1.26 has no standard receive-audio capability."""
    if mode != "auto":
        return mode == "native"
    for key in ("extensions", "experimental"):
        offers = getattr(capabilities, key, None)
        hint = offers.get(AUDIO_CAPABILITY) if isinstance(offers, dict) else None
        if isinstance(hint, dict) and type(hint.get("native")) is bool:
            return hint["native"]
    # Codex accepts MCP audio blocks and filters them for the selected model.
    # Unknown clients get files unless they opt in, regardless of their brand.
    return codex_host(client)


def output_directory(configured):
    if configured is not None:
        directory = local_path(str(configured))
        if not directory.is_dir():
            raise MediaError("Choose an existing local audio output directory.")
        return directory
    directory = local_path(str(Path.home()))
    for name in ("Music", "Sub2"):
        child = directory / name
        if not child.is_symlink() and not child.is_junction():
            child.mkdir(mode=0o700, exist_ok=True)
        directory = local_path(str(child))
    return directory


def decode_block(block):
    mime = block.mimeType
    if mime not in EXTENSIONS or not block.data or len(block.data) > MAX_RESULT:
        raise ValueError
    raw = base64.b64decode(block.data, validate=True)
    if mime == "audio/wav":
        with wave.open(io.BytesIO(raw), "rb") as wav:
            if not wav.getnframes() or not wav.getframerate():
                raise ValueError
            wav.setpos(wav.getnframes() - 1)
            if len(wav.readframes(1)) != wav.getsampwidth() * wav.getnchannels():
                raise ValueError
    elif mime == "audio/mp4":
        if len(raw) < 16 or raw[4:8] != b"ftyp":
            raise ValueError
    elif len(raw) < 4 or not (raw.startswith(b"ID3") or (raw[0] == 255 and raw[1] & 224 == 224)):
        raise ValueError
    return raw


def save_audio(meta, blocks, directory, native, sound):
    """Run on the media worker. Only actual returned audio counts against the host budget."""
    clips = [b for b in blocks if b.type == "audio"]
    public = {key: value for key, value in meta.items()
              if key not in ("audio_files", "save_error", "audio_returned")}
    public["audio_mode"] = "native" if native else "file"
    public["audio_returned"] = bool(native and clips)
    if not clips:
        if sound and public.get("status") == "completed":
            raise MediaError("Sound completed without usable audio. Do not repeat the generation.")
        return result(public, blocks)
    try:
        if sum(len(b.data) for b in clips) > MAX_RESULT:
            raise ValueError
        payloads = [decode_block(b) for b in clips]
    except (EOFError, ValueError, wave.Error):
        raise MediaError("Invalid audio data. Nothing saved. Do not repeat the generation.") from None
    saved = []
    try:
        root = output_directory(directory)
        prefix = "sound" if sound else "clip"
        part = public.get("part")
        if type(part) is int and 0 <= part <= 2 and (part or "next_part" in public):
            prefix += f"-part-{part + 1}"
        for clip, raw in zip(clips, payloads):
            path = root / (prefix + "-" + secrets.token_hex(10) + EXTENSIONS[clip.mimeType])
            with path.open("xb") as file:
                file.write(raw)
            saved.append(str(path))
    except (OSError, MediaError):
        # The remote write already succeeded. Preserve its receipt and any
        # playable native audio; never start a second generation to save it.
        public["save_error"] = "Audio not fully saved. Check the output folder and free space."
        if sound:
            public["save_error"] += " Do not repeat the generation."
    public["audio_files"] = saved
    if not native:
        # Local timed labels precede their audio blocks. Keep frame labels.
        blocks = [b for i, b in enumerate(blocks) if b.type != "audio" and not (
            b.type == "text" and i + 1 < len(blocks) and blocks[i + 1].type == "audio")]
    reply = result(public, blocks)
    reply.isError = not native and "save_error" in public
    return reply
