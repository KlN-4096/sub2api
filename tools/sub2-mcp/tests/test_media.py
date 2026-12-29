import asyncio
from array import array
import base64
import io
import json
import os
from pathlib import Path
import sys
import tempfile
import tomllib
import unittest
from unittest.mock import patch
import wave

import av
from jsonschema import validate, ValidationError
from mcp import ClientSession, StdioServerParameters, stdio_client, types
from PIL import Image

from fixtures import mp3, ntsc_video, tones, video

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from audio_delivery import AUDIO_CAPABILITY, native_audio
from local_media_mcp import Library, tools
from media import MediaError, SAMPLE_RATE, repeated, select_overview


def decode_audio(block):
    if block.mimeType == "audio/mp4":
        return decode_m4a(block, SAMPLE_RATE, 1)
    with wave.open(io.BytesIO(base64.b64decode(block.data, validate=True))) as wav:
        assert (wav.getnchannels(), wav.getframerate(), wav.getsampwidth()) == (1, SAMPLE_RATE, 2)
        return array("h", wav.readframes(wav.getnframes()))


def decode_m4a(block, rate, channels):
    assert block.mimeType == "audio/mp4"
    raw = base64.b64decode(block.data, validate=True)
    assert raw[4:12] == b"ftypM4A "
    samples = array("h")
    with av.open(io.BytesIO(raw)) as container:
        assert len(container.streams) == 1
        stream = container.streams.audio[0]
        assert (stream.cctx.name, stream.cctx.sample_rate, stream.cctx.channels) == ("aac", rate, channels)
        resampler = av.AudioResampler(format="s16", layout="mono" if channels == 1 else "stereo", rate=rate)
        for frame in container.decode(stream):
            for pcm in resampler.resample(frame):
                samples.frombytes(memoryview(pcm.planes[0])[:pcm.samples * channels * 2])
    return samples


def frequency(samples):
    changes = sum(a <= 0 < b for a, b in zip(samples, samples[1:]))
    return round(changes * SAMPLE_RATE / len(samples))


def frames(out):
    return [Image.open(io.BytesIO(base64.b64decode(b.data, validate=True)))
            for b in out.content if b.type == "image"]


def info(out):
    assert out.structuredContent is None, "A structured summary would hide media in direct Codex tools"
    return json.loads(out.content[0].text)


class MediaTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory(prefix="本地 media ")
        cls.addClassCleanup(cls.tmp.cleanup)
        cls.folder = Path(cls.tmp.name)
        cls.mp4 = cls.folder / "有声 视频.MP4"
        cls.wav = cls.folder / "原声 片段.wav"
        cls.silent = cls.folder / "无声.mp4"
        cls.webm = cls.folder / "测试.webm"
        video(cls.mp4)
        video(cls.silent, sound=False, rotation=90)
        video(cls.webm)
        tones(cls.wav, seconds=32)

    def setUp(self):
        self.lib = Library((self.folder,))

    def meta(self, path):
        return self.lib.read("get_metadata", {"path": str(path)}).structuredContent

    def view(self, path, **options):
        return self.lib.read("video_view", {"source_ref": self.meta(path)["source_ref"], **options})

    def test_video_with_sound(self):
        for file in (self.mp4, self.webm):
            with self.subTest(ext=file.suffix):
                out = self.view(file, start=0, end=2, fps=2, modalities=["frames", "audio"])
                self.assertEqual(info(out)["frame_count"], 4)
                self.assertEqual(info(out)["source_fps"], 12)
                self.assertEqual(info(out)["audio_status"], "present")
                self.assertEqual([b.type for b in out.content], ["text"] + ["text", "image"] * 4
                                 + ["text", "audio"])
                self.assertNotIn(str(file), out.model_dump_json())
                self.assertGreater(frames(out)[0].getpixel((10, 10))[0], 220)
                self.assertGreater(frames(out)[-1].getpixel((10, 10))[2], 220)
                samples = decode_audio(out.content[-1])
                self.assertAlmostEqual(frequency(samples[3000:18000]), 440, delta=3)
                self.assertAlmostEqual(frequency(samples[27000:42000]), 880, delta=3)

    def test_frames_only_and_metadata_only(self):
        default = self.view(self.mp4)
        self.assertEqual(info(default)["audio_status"], "not_requested")
        self.assertNotIn("audio", [b.type for b in default.content])
        out = self.view(self.mp4, modalities=["frames"], resolution={"width": 80, "height": 44})
        self.assertEqual(frames(out)[0].size, (80, 44))
        self.assertNotIn("audio", [b.type for b in out.content])
        self.assertEqual(len(self.view(self.mp4, modalities=[]).content), 1)
        self.assertEqual(len(frames(self.view(self.mp4, start=0.5, end=1.5, fps=2))), 2)

    def test_silent_rotated(self):
        out = self.view(self.silent, modalities=["frames", "audio"])
        self.assertEqual(info(out)["audio_status"], "no_audio_stream")
        self.assertEqual(info(out)["width"], 90)
        self.assertEqual(frames(out)[0].size, (90, 160))
        with self.assertRaisesRegex(MediaError, "no audio"):
            self.view(self.silent, modalities=["audio"])

    def test_audio_read(self):
        out = self.lib.read("audio_read", {"path": str(self.wav), "start": 1.1, "end": 1.6})
        self.assertEqual([b.type for b in out.content], ["text", "text", "audio"])
        samples = decode_audio(out.content[-1])
        self.assertEqual(len(samples), SAMPLE_RATE // 2)
        self.assertAlmostEqual(frequency(samples), 880, delta=3)
        out = self.view(self.mp4, modalities=["audio"], start=1.1, end=1.6)
        self.assertAlmostEqual(frequency(decode_audio(out.content[-1])), 880, delta=3)
        with self.assertRaisesRegex(MediaError, "Audio-only"):
            self.view(self.wav)

    def test_audio_profiles(self):
        lengths = {}
        for profile, rate, channels in (("preview", 16000, 1), ("standard", 24000, 1), ("stereo", 48000, 2)):
            args = {"path": str(self.wav), "start": 1, "end": 2, "audio_profile": profile, "audio_format": "wav"}
            out = self.lib.read("audio_read", args)
            raw = base64.b64decode(out.content[-1].data, validate=True)
            lengths[profile] = len(raw) - 44
            with wave.open(io.BytesIO(raw), "rb") as audio:
                self.assertEqual((audio.getframerate(), audio.getnchannels(), audio.getnframes()),
                                 (rate, channels, rate))
            self.assertEqual(info(out)["audio_profile"], profile)
        self.assertEqual(lengths["standard"] * 4, lengths["stereo"])
        self.assertEqual(lengths["preview"] * 6, lengths["stereo"])

    def test_m4a_auto_and_explicit_profiles(self):
        ref = self.meta(self.wav)["source_ref"]
        for profile, rate, channels in (("preview", 16000, 1), ("standard", 24000, 1), ("stereo", 48000, 2)):
            with self.subTest(profile=profile):
                args = dict(source_ref=ref, audio_profile=profile, start=0.125, end=5.125)
                auto = self.lib.read("audio_read", args)
                self.assertEqual(info(auto)["audio_format"], "wav" if channels == 2 else "m4a")
                compact = self.lib.read("audio_read", {**args, "audio_format": "m4a"})
                raw = self.lib.read("audio_read", {**args, "audio_format": "wav"})
                self.assertLess(len(compact.content[-1].data), len(raw.content[-1].data) // 3)
                self.assertEqual(info(compact)["audio_start_seconds"], 0.125)
                self.assertEqual(info(compact)["audio_end_seconds"], 5.125)
                samples = decode_m4a(compact.content[-1], rate, channels)
                self.assertEqual(len(samples), rate * channels * 5)
                for channel in range(channels):
                    mono = samples[channel::channels]
                    for start, expected in ((0.25, 440), (1.25, 880)):
                        section = mono[round(start * rate):round((start + .5) * rate)]
                        self.assertAlmostEqual(frequency(section) * rate / SAMPLE_RATE, expected, delta=6)

    def test_auto_fallback_keeps_short_audio_and_never_claims_aac(self):
        args = {"source_ref": self.meta(self.wav)["source_ref"]}
        with patch("media._encode_m4a", side_effect=ValueError("no encoder")) as encode:
            clip = self.lib.read("audio_read", {**args, "end": 0.25})
            self.assertEqual(clip.content[-1].mimeType, "audio/wav")
            encode.assert_not_called()
            fallback = self.lib.read("audio_read", {**args, "end": 4})
            self.assertEqual(info(fallback)["audio_format"], "wav")
            self.assertEqual(len(decode_audio(fallback.content[-1])), 4 * SAMPLE_RATE)
            with self.assertRaisesRegex(MediaError, "audio_format=wav"):
                self.lib.read("audio_read", {**args, "audio_format": "m4a", "end": 4})

    def test_repeated_probe_checks_identity_without_reusing_consent(self):
        path = self.folder / "cache.wav"
        tones(path)
        first = self.meta(path)
        with patch("local_media_mcp.inspect_file", side_effect=AssertionError("reparsed")):
            second = self.meta(path)
            self.assertNotEqual(first["source_ref"], second["source_ref"])
            self.assertEqual(second["source_sample_rate_hz"], 16000)
            self.assertEqual(second["source_channels"], 1)
        tones(path, seconds=1)
        self.assertEqual(self.meta(path)["duration_seconds"], 1)
        with self.assertRaisesRegex(MediaError, "changed"):
            self.lib.read("audio_read", {"source_ref": first["source_ref"]})

    def test_paging(self):
        args = {"source_ref": self.meta(self.mp4)["source_ref"], "fps": 12,
                "modalities": ["frames", "audio"],
                "resolution": {"width": 352, "height": 198}}
        first = self.lib.read("video_view", args)
        self.assertEqual(len(frames(first)), 12)
        self.assertEqual(info(first)["end_seconds"], 1)
        args["cursor"] = info(first)["next_cursor"]
        with self.assertRaisesRegex(MediaError, "cursor"):
            self.lib.read("video_view", {**args, "fps": 6})
        second = self.lib.read("video_view", args)
        self.assertEqual(len(frames(second)), 12)
        self.assertGreater(frames(second)[0].getpixel((10, 10))[2], 220)
        self.assertNotIn("next_cursor", info(second))
        self.assertAlmostEqual(frequency(decode_audio(second.content[-1])[1000:-1000]), 880, delta=3)
        with self.assertRaisesRegex(MediaError, "cursor"):
            self.lib.read("video_view", args)
        args = {"path": str(self.wav)}
        first = self.lib.read("audio_read", args)
        self.assertEqual(first.content[-1].mimeType, "audio/mp4")
        self.assertEqual(len(decode_audio(first.content[-1])), 30 * SAMPLE_RATE)
        args["cursor"] = info(first)["next_cursor"]
        with self.assertRaisesRegex(MediaError, "cursor"):
            self.lib.read("audio_read", {**args, "audio_format": "wav"})
        second = self.lib.read("audio_read", args)
        self.assertEqual(second.content[-1].mimeType, "audio/wav")
        self.assertNotIn("next_cursor", info(second))
        self.assertEqual(info(second)["audio_start_seconds"], 30)
        self.assertEqual(len(decode_audio(second.content[-1])), 2 * SAMPLE_RATE)

    def test_sparse_overview_and_offset(self):
        file = self.folder / "长片.mp4"
        video(file, sound=False, seconds=20, offset=5)
        out = self.view(file, fps=0.25, modalities=["frames"])
        self.assertEqual([c.text for c in out.content[1:] if c.type == "text"],
                         [f"Frame at {i:.6f} s" for i in range(0, 20, 4)])
        self.assertGreater(frames(out)[-1].getpixel((10, 10))[2], 220)
        overview = self.view(file, modalities=["frames"])
        self.assertEqual(len(frames(overview)), 2)
        self.assertEqual(info(overview)["probe_count"], 24)
        self.assertEqual(info(overview)["omitted_repeats"], 22)
        self.assertEqual(info(overview)["sampling"], "adaptive")
        self.assertLess(info(overview)["change_windows_seconds"][0][0], 1)
        self.assertGreaterEqual(info(overview)["change_windows_seconds"][0][1], 1)
        self.assertGreater(frames(overview)[-1].getpixel((10, 10))[2], 220)
        grid = self.view(file, deduplicate="off")
        self.assertEqual(len(frames(grid)), 12)
        self.assertGreater(info(grid)["sampled_timestamps_seconds"][-1], 18)

    def test_adaptive_overview_has_bounded_work_and_keeps_detail(self):
        base = Image.new("RGB", (320, 180), "black")
        change = base.copy()
        change.putpixel((7, 11), (255, 255, 255))
        selected = select_overview([(0, 0, base), (1, 1, base), (2, 2, change)], {})
        self.assertEqual([p[0] for p in selected], [0, 2])
        ref = self.meta(self.mp4)["source_ref"]
        self.lib.sources[ref].meta.update(duration_seconds=7200, source_fps=60)
        def fake_frames(source, roots, targets, end, size, crop, deadline):
            for i, stamp in enumerate(targets):
                color = "white" if i == 8 else (i * 10, i * 8, 0)
                yield stamp, stamp, Image.new("RGB", (180, 100), color)
        with patch("local_media_mcp.read_frames", side_effect=fake_frames) as read:
            full = self.lib.read("video_view", {"source_ref": ref})
            self.assertEqual(len(read.call_args.args[2]), 12)
            self.assertNotIn("next_cursor", info(full))
            short = self.lib.read("video_view", {"source_ref": ref, "end": 12})
            self.assertEqual(len(read.call_args.args[2]), 24)
            self.assertLessEqual(info(short)["frame_count"], 12)
            self.assertIn(4, info(short)["sampled_timestamps_seconds"])
            self.assertIn([3.5, 4], info(short)["change_windows_seconds"])
            self.assertEqual(read.call_count, 2)
        for options in ({"fps": 4}, {"resolution": 90}, {"crop": dict(x=5, y=5, width=72, height=60)}):
            with patch("local_media_mcp.select_overview", side_effect=AssertionError("adaptive")):
                self.view(self.mp4, **options)

    def test_small_frame_page_and_synchronized_audio(self):
        file = self.folder / "小图.mp4"
        video(file, seconds=9)
        out = self.view(file, start=0, end=9, fps=4, resolution={"width": 86, "height": 48},
                        modalities=["frames", "audio"])
        self.assertEqual(info(out)["frame_count"], 36)
        self.assertNotIn("next_cursor", info(out))
        self.assertEqual(info(out)["sampled_timestamps_seconds"], [i / 4 for i in range(36)])
        self.assertEqual(info(out)["source_timestamps_seconds"], [i / 4 for i in range(36)])
        self.assertEqual({(f.size, f.format) for f in frames(out)}, {((86, 48), "PNG")})
        self.assertEqual(len(decode_audio(out.content[-1])), 9 * SAMPLE_RATE)

    def test_ntsc_exclusive_boundary_and_page(self):
        file = self.folder / "ntsc.mp4"
        ntsc_video(file)
        args = {"source_ref": self.meta(file)["source_ref"], "fps": 30, "modalities": ["frames"]}
        out = self.lib.read("video_view", {**args, "end": 0.4004})
        self.assertEqual(len(frames(out)), 12)
        self.assertNotIn("next_cursor", info(out))
        self.assertLess(info(out)["sampled_timestamps_seconds"][-1], 0.4004)
        self.assertTrue(all(im.getpixel((100, 70))[0] > 200 for im in frames(out)))
        first = self.lib.read("video_view", args)
        second = self.lib.read("video_view", {**args, "cursor": info(first)["next_cursor"]})
        self.assertEqual(len(frames(first)), 12)
        self.assertEqual(len(frames(second)), 12)
        self.assertEqual(info(second)["sampled_timestamps_seconds"][0], 0.4004)
        self.assertGreater(frames(second)[0].getpixel((100, 70))[2], 200)
        self.assertNotIn("next_cursor", info(second))

    def test_original_pixel_crop_after_rotation(self):
        file = self.folder / "分色.mp4"
        video(file, sound=False, rotation=90, split=True)
        crop = dict(x=5, y=7, width=51, height=57)
        out = self.view(file, end=0.2, crop=crop, resolution={"width": 86, "height": 48})
        self.assertEqual(info(out)["crop"], crop)
        image = frames(out)[0]
        self.assertEqual(image.size, (86, 48))
        self.assertGreater(image.getpixel((30, 25))[1], 220)
        other = self.view(file, end=0.2, crop={**crop, "y": 90})
        self.assertEqual(frames(other)[0].size, (51, 57))
        self.assertGreater(frames(other)[0].getpixel((30, 25))[0], 220)
        for bad in ({**crop, "x": 40}, {**crop, "y": 104}, {**crop, "x": -1}):
            with self.assertRaisesRegex(MediaError, "Crop"):
                self.view(file, crop=bad)

    def test_dedup_preserves_sample_grid_audio_and_local_changes(self):
        out = self.view(self.mp4, fps=4, deduplicate="similar", modalities=["frames", "audio"])
        self.assertEqual(info(out)["samples_per_image"], [4, 4])
        self.assertEqual(info(out)["omitted_repeats"], 6)
        self.assertEqual(info(out)["sampled_timestamps_seconds"], [i / 4 for i in range(8)])
        self.assertEqual(len(frames(out)), 2)
        self.assertIn("0.750000", out.content[1].text)
        self.assertEqual(len(decode_audio(out.content[-1])), SAMPLE_RATE * 2)
        base = Image.new("RGB", (320, 180), (65, 66, 67))
        changed = Image.new("RGB", base.size, (66, 67, 68))
        self.assertTrue(repeated(base, base, "exact"))
        self.assertFalse(repeated(base, changed, "exact"))
        self.assertTrue(repeated(base, changed, "similar"))
        changed.putpixel((8, 11), (255, 255, 255))
        self.assertFalse(repeated(base, changed, "similar"))
        self.assertFalse(repeated(base, base, "off"))

    def test_sparse_video_and_delayed_sound(self):
        path = self.folder / "延迟.mp4"
        video(path, seconds=33, audio_start=31)
        args = {"source_ref": self.meta(path)["source_ref"]}
        silent_window = self.lib.read("audio_read", {**args, "end": 30})
        self.assertEqual(silent_window.structuredContent["audio_status"], "no_samples_in_window")
        self.assertNotIn("next_cursor", silent_window.structuredContent)
        first = self.lib.read("audio_read", args)
        self.assertEqual(first.structuredContent["audio_status"], "no_samples_in_window")
        self.assertEqual(len(first.content), 1)
        args["cursor"] = first.structuredContent["next_cursor"]
        tail = self.lib.read("audio_read", args)
        self.assertAlmostEqual(info(tail)["audio_start_seconds"], 31, delta=0.05)
        self.assertAlmostEqual(frequency(decode_audio(tail.content[-1])[3000:12000]), 880, delta=5)
        self.assertNotIn("next_cursor", info(tail))
        combined = self.view(path, start=30, end=33, fps=1, modalities=["frames", "audio"])
        self.assertEqual(len(frames(combined)), 3)
        self.assertAlmostEqual(info(combined)["audio_start_seconds"], 31, delta=0.05)

    def test_mp3_seek(self):
        file = self.folder / "声轨.mp3"
        mp3(file)
        out = self.lib.read("audio_read", {"path": str(file), "start": 1.125, "end": 1.875})
        self.assertAlmostEqual(info(out)["audio_start_seconds"], 1.125, places=4)
        self.assertAlmostEqual(frequency(decode_audio(out.content[-1])), 880, delta=4)

    def test_last_audio_fragment(self):
        args = {"path": str(self.wav), "end": 30.006}
        first = self.lib.read("audio_read", args)
        args["cursor"] = info(first)["next_cursor"]
        last = self.lib.read("audio_read", args)
        self.assertEqual(info(first)["audio_end_seconds"], info(last)["audio_start_seconds"])
        samples = sum(len(decode_audio(o.content[-1])) for o in (first, last))
        self.assertEqual(samples, round(30.006 * SAMPLE_RATE))
        self.assertNotIn("next_cursor", info(last))

    def test_large_time_labels_keep_subseconds(self):
        ref = self.meta(self.mp4)["source_ref"]
        self.lib.sources[ref].meta.update(duration_seconds=10001, source_fps=60)
        image = Image.new("RGB", (86, 48))
        def fake_frames(source, roots, targets, end, size, crop, deadline):
            for stamp in targets:
                yield round(stamp, 6), round(stamp, 6), image
        with patch("local_media_mcp.read_frames", fake_frames):
            out = self.lib.read("video_view", dict(source_ref=ref, start=10000, end=10000.05,
                                                   fps=60, modalities=["frames"]))
        self.assertIn("10000.016667", out.content[3].text)
        self.assertIn("10000.033333", out.content[5].text)

    def test_invalid_values_and_stale_source(self):
        for kw in ({"start": 2}, {"start": 1, "end": 0.5}, {"fps": float("nan")},
                   {"cursor": "wrong"}, {"modalities": ["audio"], "end": 0.01}):
            with self.subTest(kw=kw), self.assertRaises(MediaError):
                self.view(self.mp4, **kw)
        schema = next(t.inputSchema for t in tools() if t.name == "video_view")
        for kw in ({"start": -1}, {"fps": 0}, {"fps": 100}, {"modalities": ["frames", "frames"]},
                   {"resolution": 4}, {"resolution": {"width": 80}}, {"unknown": 1},
                   {"crop": {"x": 1, "y": 1, "width": 12}}, {"deduplicate": "automatic"}):
            with self.assertRaises(ValidationError):
                validate({"source_ref": "ref", **kw}, schema)
        file = self.folder / "更换.wav"
        tones(file)
        ref = self.meta(file)["source_ref"]
        tones(file, seconds=1)
        with self.assertRaisesRegex(MediaError, "changed"):
            self.lib.read("audio_read", {"source_ref": ref})
        with self.assertRaisesRegex(MediaError, "changed"):
            self.lib.read("video_view", {"source_ref": ref, "modalities": []})

    def test_file_scope(self):
        for path in ("https://example.invalid/file.mp4", "file:///test.wav", "test.mp4",
                     r"\\server\share\test.mp4", r"\\.\pipe\invalid.wav", str(self.wav) + ":alt.wav",
                     self.folder.parent / "outside.wav", self.folder, self.folder / "../test.mp4"):
            with self.subTest(path=path), self.assertRaises((MediaError, OSError)):
                self.meta(path)


class StdioTest(unittest.IsolatedAsyncioTestCase):
    async def test_native_config_and_simulated_native_host(self):
        exe = os.environ.get("MEDIA_TEST_EXE")
        run = [exe] if exe else [sys.executable, str(ROOT / "sub2_mcp.py")]
        with tempfile.TemporaryDirectory() as tmp:
            args = ["--mode", "native", "--audio-dir", tmp, "--root", tmp, "--local-only"]
            proc = await asyncio.create_subprocess_exec(*run, "--print-config", "claude", *args,
                                                        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
            stdout, stderr = await asyncio.wait_for(proc.communicate(), 25)
            self.assertEqual((proc.returncode, stderr), (0, b""))
            cfg = json.loads(stdout)["mcpServers"]["sub2"]
            self.assertEqual(cfg["args"], [*run[1:], "--stdio", *args])
            path = Path(tmp) / "source.wav"
            tones(path)
            params = StdioServerParameters(command=cfg["command"], args=cfg["args"], cwd=tmp)
            hello = types.Implementation(name="claude-code", version="fixture")
            async with (asyncio.timeout(25), stdio_client(params) as (rx, tx),
                        ClientSession(rx, tx, client_info=hello) as session):
                await session.initialize()
                reply = await session.call_tool("audio_read", {"path": str(path)})
                self.assertEqual(reply.content[-1].type, "audio")
                self.assertFalse(list(Path(tmp).glob("clip-*")))
                exported = await session.call_tool("audio_read", {"path": str(path), "save_audio": True})
                saved, = info(exported)["audio_files"]
                self.assertEqual(Path(saved).read_bytes(), base64.b64decode(exported.content[-1].data))
                self.assertEqual(Path(saved).parent, Path(tmp))

    def test_host_policy(self):
        yes = types.ClientCapabilities(experimental={AUDIO_CAPABILITY: {"native": True}})
        no = types.ClientCapabilities(extensions={AUDIO_CAPABILITY: {"native": False}})
        for name in ("claude-code", "Claude Code", "ClaudeCode", "claude_code", "claude-ai", "fixture"):
            client = types.Implementation(name=name, version="fixture")
            self.assertFalse(native_audio("auto", client))
            self.assertTrue(native_audio("native", client, no))
            self.assertTrue(native_audio("auto", client, yes))
            self.assertFalse(native_audio("file", client, yes))
        codex = types.Implementation(name="codex-mcp-client", version="fixture")
        self.assertTrue(native_audio("auto", codex))
        self.assertFalse(native_audio("auto", codex, no))
        self.assertFalse(native_audio("file", codex))
        self.assertFalse(native_audio("auto", None, types.ClientCapabilities(
            experimental={AUDIO_CAPABILITY: {"native": "false"}})))

    async def test_simulated_file_host(self):
        with tempfile.TemporaryDirectory(prefix="只读 视频 ") as tmp:
            mp4 = Path(tmp) / "video.mp4"
            wav = Path(tmp) / "audio.wav"
            video(mp4)
            tones(wav)
            exe = os.environ.get("MEDIA_TEST_EXE")
            run = [exe] if exe else [sys.executable, str(ROOT / "sub2_mcp.py")]
            args = ["--audio-dir", tmp, "--root", tmp, "--local-only"]
            proc = await asyncio.create_subprocess_exec(*run, "--print-config", "claude", *args,
                                                        stdout=asyncio.subprocess.PIPE)
            stdout, _ = await asyncio.wait_for(proc.communicate(), 25)
            cfg = json.loads(stdout)["mcpServers"]["sub2"]
            self.assertEqual(set(cfg), {"command", "args", "type"})
            self.assertEqual(cfg["type"], "stdio")
            self.assertEqual(cfg["args"], [*run[1:], "--stdio", *args])
            self.assertEqual(Path(cfg["command"]), Path(run[0]))
            for name, flags in (("fixture", ["--mode", "claude"]), ("claude-code", []),
                                ("codex-mcp-client", ["--mode", "file"])):
                params = StdioServerParameters(command=cfg["command"], args=[*cfg["args"], *flags], cwd=tmp)
                hello = types.Implementation(name=name, version="fixture")
                async with (asyncio.timeout(20), stdio_client(params) as (rx, tx),
                            ClientSession(rx, tx, client_info=hello) as session):
                    await session.initialize()
                    listed = (await session.list_tools()).tools
                    self.assertEqual([t.name for t in listed], ["get_metadata", "video_view", "audio_read"])
                    schema = listed[1].inputSchema["properties"]
                    self.assertEqual(schema["modalities"]["items"]["enum"], ["frames", "audio"])
                    self.assertNotIn("language", schema)
                    meta = (await session.call_tool("get_metadata", {"path": str(mp4)})).structuredContent
                    self.assertTrue(meta["has_audio"])
                    self.assertEqual(meta["audio_mode"], "file")
                    ref = meta["source_ref"]
                    out = await session.call_tool("video_view", {"source_ref": ref, "fps": 2})
                    self.assertEqual([b.type for b in out.content], ["text"] + ["text", "image"] * 4)
                    self.assertEqual(info(out)["audio_status"], "not_requested")
                    self.assertNotIn("speech_segments", info(out))
                    self.assertNotIn("audio/wav", out.model_dump_json())
                    for call, arg in (("video_view", {"source_ref": ref, "modalities": ["audio"]}),
                                      ("audio_read", {"path": str(wav)}),
                                      ("media_analyze_remote", {"source_ref": ref})):
                        self.assertTrue((await session.call_tool(call, arg)).isError)
                    sound = (await session.call_tool("get_metadata", {"path": str(wav)})).structuredContent
                    self.assertFalse(sound["has_video"])
                    rejected = await session.call_tool("video_view", {"source_ref": sound["source_ref"]})
                    self.assertTrue(rejected.isError)
                    self.assertIn("Audio-only", rejected.content[0].text)
                    exported = await session.call_tool("audio_read", {"path": str(wav), "save_audio": True})
                    self.assertEqual([b.type for b in exported.content], ["text"])
                    self.assertFalse(exported.structuredContent["audio_returned"])
                    saved, = exported.structuredContent["audio_files"]
                    self.assertEqual(Path(saved).parent, Path(tmp))
                    self.assertEqual(Path(saved).read_bytes()[:4], b"RIFF")
                    view = await session.call_tool("video_view", {"source_ref": ref, "fps": 1, "save_audio": True,
                                                                 "modalities": ["frames", "audio"]})
                    self.assertEqual(len(frames(view)), 2)
                    self.assertEqual(info(view)["audio_bytes"], 0)
                    self.assertNotIn("audio", [b.type for b in view.content])
                    self.assertTrue(Path(info(view)["audio_files"][0]).is_file())

    async def test_clean_eof(self):
        exe = os.environ.get("MEDIA_TEST_EXE")
        cmd = [exe] if exe else [sys.executable, str(ROOT / "sub2_mcp.py")]
        proc = await asyncio.create_subprocess_exec(*cmd, "--stdio", stdin=asyncio.subprocess.DEVNULL,
                                                    stdout=asyncio.subprocess.PIPE,
                                                    stderr=asyncio.subprocess.PIPE)
        stdout, stderr = await asyncio.wait_for(proc.communicate(), 15)
        self.assertEqual((proc.returncode, stdout, stderr), (0, b"", b""))

    async def test_sdk_roundtrip(self):
        with tempfile.TemporaryDirectory(prefix="音视频 MCP ") as tmp:
            path = Path(tmp) / "测试 视频.mp4"
            video(path)
            exe = os.environ.get("MEDIA_TEST_EXE")
            command = exe or sys.executable
            argv = [] if exe else [str(ROOT / "sub2_mcp.py")]
            argv += ["--stdio", "--root", tmp]
            env = {k: os.environ[k] for k in ("SystemRoot", "TEMP", "TMP") if k in os.environ}
            env["CODEX_HOME"] = tmp
            env["PATH"] = os.path.join(os.environ.get("SystemRoot", ""), "System32")
            params = StdioServerParameters(command=command, args=argv, env=env, cwd=tmp)
            hello = types.Implementation(name="codex-mcp-client", version="fixture")
            async with (asyncio.timeout(25), stdio_client(params) as (rx, tx),
                        ClientSession(rx, tx, client_info=hello) as session):
                await session.initialize()
                self.assertEqual([t.name for t in (await session.list_tools()).tools],
                                 ["get_metadata", "video_view", "audio_read"])
                meta = await session.call_tool("get_metadata", {"path": str(path)})
                self.assertFalse(meta.isError, meta.content[0].text)
                self.assertEqual(meta.structuredContent["audio_mode"], "native")
                ref = json.loads(meta.content[0].text)["source_ref"]
                out = await session.call_tool("video_view", {"source_ref": ref, "fps": 2,
                                                             "modalities": ["frames", "audio"]})
                self.assertFalse(out.isError, out.content[0].text)
                self.assertEqual(len(frames(out)), 4)
                self.assertGreater(len(decode_audio(out.content[-1])), SAMPLE_RATE)
                audio = await session.call_tool("audio_read", {"source_ref": ref, "start": 1.25})
                self.assertEqual(audio.content[-1].type, "audio")
                compact = await session.call_tool("audio_read", {"source_ref": ref, "audio_format": "m4a",
                                                                  "start": 0.25, "end": 1.75})
                self.assertEqual(len(decode_m4a(compact.content[-1], SAMPLE_RATE, 1)), 36000)
                self.assertEqual(info(compact)["decoded_audio_bytes_estimate"], 72000)
                overview = await session.call_tool("video_view", {"source_ref": ref})
                self.assertEqual(info(overview)["sampling"], "adaptive")
                self.assertEqual(len(frames(overview)), 2)
                bad = await session.call_tool("video_view", {"source_ref": ref, "fps": -1})
                self.assertTrue(bad.isError)
                bad = await session.call_tool("get_metadata", {"path": str(Path(tmp) / "wrong.mp4")})
                self.assertTrue(bad.isError)
                self.assertNotIn(tmp, bad.content[0].text)
            proc = await asyncio.create_subprocess_exec(command, *argv[:-3], "--print-config", "--root",
                                                       tmp, stdout=asyncio.subprocess.PIPE)
            stdout, _ = await asyncio.wait_for(proc.communicate(), 15)
            cfg = tomllib.loads(stdout.decode("utf-8"))["mcp_servers"]["sub2"]
            self.assertTrue(cfg["enabled"])
            self.assertEqual(cfg["env_vars"], ["SUB2API_API_KEY", "SUB2API_BASE_URL", "CODEX_HOME"])
            self.assertEqual(Path(cfg["command"]), Path(command))
            self.assertEqual(cfg["args"], argv)


if __name__ == "__main__":
    unittest.main(verbosity=2)
