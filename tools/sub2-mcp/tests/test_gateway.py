"""Synthetic media and an in-memory gateway. No user config or network access."""

import asyncio
import base64
from concurrent.futures import ThreadPoolExecutor
import io
import json
from pathlib import Path
from types import SimpleNamespace
import sys
import tempfile
import time
import unittest
from unittest.mock import AsyncMock, patch

import httpx
from mcp import types

from fixtures import tones, video

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from gateway import BASE_ENV, KEY_ENV, REMOTE_NAMES, SOUND_AUDIO, Binding, Gateway, Staged, VIDEO, catalog_tools, endpoint, resolve
from media import MediaError
from sub2_mcp import Bridge, MediaBudget, decoded_audio_estimate, main

CODEX = types.Implementation(name="codex-mcp-client", version="fixture")
CLAUDE = types.Implementation(name="claude-code", version="fixture")
BASE = "https://sub.klno.top/v1"
KEY = "sk-sub2-fixture"
CURSOR = "pg_" + "a" * 32
FILE = "file-" + "1" * 32
CONFIG = f'''model_provider = "proxy"
[model_providers.proxy]
base_url = "{BASE}"
requires_openai_auth = true
experimental_bearer_token = "{KEY}"
'''


def tool(name, properties=None):
    return {"name": name, "description": "fixture", "_meta": {"foo": "PRIVATE"},
            "inputSchema": {"type": "object", "properties": properties or {}, "additionalProperties": False}}


CATALOG = {"tools": [
    tool("get_metadata"), tool("pets_create"), tool("search_files"), tool("list_my_resources"),
    tool(VIDEO, {"file_id": {}, "modalities": {}, "cursor": {}}),
    tool("sites_get_site", {"project_id": {"type": "string"}}),
    tool("sites_create_site", {"title": {"type": "string"}}),
    tool("sound_generate_audio", {"caption": {}}), tool("sound_get_voice", {"$ref": "https://example.invalid"}),
]}


def approval(accept=True):
    fn = AsyncMock(return_value=types.ElicitResult(action="accept" if accept else "decline",
                                                 content={"allow": accept}))
    params = SimpleNamespace(capabilities=types.ClientCapabilities(elicitation={"form": {}}))
    return SimpleNamespace(request_id=42, session=SimpleNamespace(client_params=params, elicit_form=fn))


class ConfigTest(unittest.TestCase):
    def test_provider_selection(self):
        with tempfile.TemporaryDirectory() as tmp:
            cfg = Path(tmp, "config.toml")
            env = {"CODEX_HOME": tmp, KEY_ENV: "sk-wrong", "OPENAI_API_KEY": "sk-unrelated"}
            Path(tmp, "auth.json").write_text('{"OPENAI_API_KEY": "sk-ignore"}', encoding="utf-8")
            self.assertIsNone(resolve(CODEX, env=env))
            cfg.write_text(CONFIG, encoding="utf-8-sig")
            bound = resolve(CODEX, env=env)
            self.assertEqual(bound, Binding(BASE, KEY))
            self.assertNotIn(KEY, repr(bound))
            self.assertIsNone(resolve(CODEX, env=env, local_only=True))
            self.assertIsNone(resolve(CLAUDE, env=env))
            self.assertIsNone(resolve(None, env=env))
            cfg.write_text(f'profile = "current"\n{CONFIG}\n[profiles.current]\nmodel_provider="cn"\n'
                           '[model_providers.cn]\nbase_url="https://cn.sub.klno.top/"\nenv_key="SUB2API_API_KEY"\n',
                           encoding="utf-8")
            self.assertEqual(resolve(CODEX, env=env), Binding("https://cn.sub.klno.top/v1", "sk-wrong"))
            for bad in (CONFIG + 'env_key="SUB2API_API_KEY"', CONFIG + 'auth_command="invalid"',
                        CONFIG.replace("proxy\"", "other\""), CONFIG.replace(BASE, "https://example.invalid"),
                        CONFIG.split("experimental_")[0], 'base_url = "not closed'):
                cfg.write_text(bad, encoding="utf-8")
                self.assertIsNone(resolve(CODEX, env=env))

    def test_matching_claude_gateway_only(self):
        env = {"ANTHROPIC_BASE_URL": BASE, "ANTHROPIC_AUTH_TOKEN": KEY}
        self.assertEqual(resolve(CLAUDE, env=env), Binding(BASE, KEY))
        self.assertIsNone(resolve(CLAUDE, env={**env, "ANTHROPIC_API_KEY": "different"}))
        self.assertIsNone(resolve(CLAUDE, env={**env, "ANTHROPIC_BASE_URL": "https://api.anthropic.com"}))
        self.assertIsNone(resolve(CLAUDE, gateway=BASE, env=env))

    def test_manual_key_never_falls_back_or_depends_on_host(self):
        env = {"ANTHROPIC_BASE_URL": BASE, "ANTHROPIC_AUTH_TOKEN": "different",
               BASE_ENV: "https://tools.example.org", KEY_ENV: KEY, "DEV_SUB2": "manual"}
        for client in (CODEX, CLAUDE, None):
            self.assertEqual(resolve(client, env=env), Binding("https://tools.example.org/v1", KEY))
            self.assertEqual(resolve(client, BASE, env=env, key_env="DEV_SUB2"), Binding(BASE, "manual"))
            self.assertIsNone(resolve(client, BASE, env=env, key_env="MISSING"))
            self.assertIsNone(resolve(client, env={**env, KEY_ENV: ""}))
            self.assertIsNone(resolve(client, env=env, local_only=True))

    def test_endpoint_is_exact_and_independent_of_tokens(self):
        for bad in (None, "", f"{BASE}?q=x", BASE + "#", BASE + "/mcp", BASE + "/../v1",
                    "https://sub.klno.top@other.example", "https://sub.klno.top\\@bad", "http://sub.klno.top",
                    "https://sub.klno.top%00", "https://sub.klno.top:99999", "https://sub.\nklno.top",
                    "http://127.0.0.1.example.org:9999/v1"):
            self.assertIsNone(endpoint(bad))
            self.assertIsNone(endpoint(bad, explicit=True))
        self.assertIsNone(endpoint("https://sub.klno.top.example.org"))
        self.assertIsNone(endpoint("http://127.0.0.1:1234"))
        self.assertEqual(endpoint("http://127.0.0.1:1234/", explicit=True), "http://127.0.0.1:1234/v1")
        self.assertEqual(resolve(CODEX, "https://example.org", env={KEY_ENV: KEY}),
                         Binding("https://example.org/v1", KEY))
        self.assertIsNone(resolve(CODEX, BASE, env={KEY_ENV: "invalid \n header"}))

    def test_preapproval_needs_root_and_no_key_in_printout(self):
        with patch.object(sys, "argv", ["sub2", "--allow-video-upload", "--print-config"]), \
                patch("sys.stderr", io.StringIO()), self.assertRaises(SystemExit):
            main()
        with patch.object(sys, "argv", ["sub2", "--gateway", BASE, "--print-config"]), \
                patch("os.environ", {KEY_ENV: KEY}), patch("sys.stdout") as stdout:
            main()
            self.assertNotIn(KEY, str(stdout.write.call_args_list))

    def test_catalog_boundary(self):
        allowed = catalog_tools(CATALOG)
        self.assertEqual(set(allowed), {VIDEO, "list_my_resources", "sites_create_site", "sites_get_site",
                                        "sound_generate_audio"})
        self.assertNotIn("PRIVATE", str(allowed))
        self.assertNotIn(VIDEO, catalog_tools({"tools": [tool(VIDEO, {"file_id": {}})]}))
        with self.assertRaises(MediaError):
            catalog_tools({"tools": [tool("list_my_resources")] * 2})


class BridgeTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.path = self.root / "私人视频.mp4"
        video(self.path)
        self.recording = self.root / "voice.wav"
        tones(self.recording, seconds=1)
        self.audio = base64.b64encode(self.recording.read_bytes()).decode("ascii")
        self.catalog = CATALOG
        self.received = []
        self.uploads = []
        self.calls = []
        self.status = 200
        self.target = Binding(BASE, KEY)
        self.options = SimpleNamespace(root=(self.root,), mode="auto", gateway=None, local_only=False,
                                       key_env=KEY_ENV, audio_dir=self.root,
                                       warn_mib=1, allow_video_upload=False)
        self.http = await self.enterAsyncContext(httpx.AsyncClient(transport=httpx.MockTransport(self.fake)))
        self.worker = self.enterContext(ThreadPoolExecutor(max_workers=1))
        self.bridge = Bridge(self.http, self.worker, self.options, CODEX, lambda: self.target)
        self.listed = {t.name: t for t in await self.bridge.list_tools()}
        self.context = approval()
        self.ref = (await self.call("get_metadata", path=str(self.path))).structuredContent["source_ref"]
        self.request = {"source_ref": self.ref, "engine": "official"}

    async def fake(self, request):
        self.assertEqual(request.headers["authorization"], f"Bearer {KEY}")
        self.assertNotIn("cookie", request.headers)
        self.assertEqual(request.url.host, "sub.klno.top")
        self.received.append(request)
        if self.status != 200:
            return httpx.Response(self.status, headers={"Location": "https://example.invalid"},
                                  json={"error": "PRIVATE"})
        if request.url.path == "/v1/mcp/files":
            self.uploads.append(request.content)
            return httpx.Response(200, json={"id": FILE, "expires_at": int(time.time()) + 900,
                                             "bytes": self.path.stat().st_size, "purpose": "user_data"})
        self.assertEqual(request.url.path, "/v1/mcp")
        body = json.loads(request.content)
        if body["method"] == "tools/list":
            out = self.catalog
        else:
            params = body["params"]
            self.calls.append(params)
            args = params["arguments"]
            if params["name"] == VIDEO:
                self.assertEqual(args["file_id"], FILE)
                meta = {"source_ref": "PRIVATE", "file_id": "PRIVATE", "audio_status": "present"}
                if "frames" in args["modalities"]:
                    meta["frame_timestamps_seconds"] = [0.25]
                if "audio" in args["modalities"]:
                    meta["audio_ranges_seconds"] = [[0, 2]]
                if not args.get("cursor"):
                    meta["next_cursor"] = CURSOR
            elif params["name"] in SOUND_AUDIO:
                meta = {"status": "completed", "task_id": "snd_fixture", "seconds": 1,
                        "audio_files": ["PRIVATE"], "save_error": "PRIVATE", "url": "PRIVATE"}
            else:
                meta = {"project_id": "project-1"}
            out = {"structuredContent": meta, "content": [
                {"type": "text", "text": "PRIVATE"}, {"type": "resource_link", "uri": "PRIVATE"},
                {"type": "image", "mimeType": "image/jpeg", "data": "YWJj", "_meta": {"url": "PRIVATE"}},
                {"type": "audio", "mimeType": "audio/wav", "data": self.audio},
            ]}
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": body["id"], "result": out},
                              headers={"Set-Cookie": "example=PRIVATE"})

    async def call(self, name, **args):
        reply = await self.bridge.call(self.context, name, args)
        self.assertNotIn("PRIVATE", reply.model_dump_json())
        self.assertNotIn(KEY, reply.model_dump_json())
        return reply

    async def test_turn_is_per_call_and_never_a_tool_argument(self):
        def turn(thread, number):
            ctx = approval()
            ctx.meta = types.RequestParams.Meta(**{
                "x-codex-turn-metadata": {"thread_id": thread, "turn_id": number, "extra": "PRIVATE"},
                "callId": "PRIVATE",
            })
            return ctx

        self.assertNotIn("x-sub2-turn-id", self.received[0].headers)
        await asyncio.gather(
            self.bridge.call(turn("first", "t1"), "sites_create_site", {"title": "A"}),
            self.bridge.call(turn("second", "t2"), "sites_create_site", {"title": "B"}),
        )
        routed = {}
        for req in self.received[1:]:
            params = json.loads(req.content)["params"]
            self.assertNotIn("_meta", params)
            self.assertNotIn("PRIVATE", str(req.headers))
            routed[params["arguments"]["title"]] = (req.headers["x-sub2-thread-id"], req.headers["x-sub2-turn-id"])
        self.assertEqual(routed, {"A": ("first", "t1"), "B": ("second", "t2")})
        reply = await self.bridge.call(turn("first", "t3"), "video_view", self.request)
        self.assertFalse(reply.isError)
        self.assertEqual([r.url.path for r in self.received[-2:]], ["/v1/mcp/files", "/v1/mcp"])
        for req in self.received[-2:]:
            self.assertEqual(req.headers["x-sub2-thread-id"], "first")
            self.assertEqual(req.headers["x-sub2-turn-id"], "t3")
        self.status = 409
        reply = await self.bridge.call(turn("first", "bad\r\nHeader: x"), "sites_create_site", {"title": "C"})
        self.assertTrue(reply.isError)
        self.assertIn("No matching Codex turn", reply.content[0].text)
        self.assertNotIn("x-sub2-turn-id", self.received[-1].headers)
        self.assertEqual(len(self.received), 6)

    async def test_one_entry_local_first(self):
        self.assertIn("get_metadata", self.listed)
        self.assertIn("sites_get_site", self.listed)
        self.assertIn("audio_read", self.listed)
        self.assertNotIn(VIDEO, self.listed)
        self.assertNotIn("pets_create", self.listed)
        self.assertEqual(len(self.listed), len(set(self.listed)))
        out = await self.call("video_view", source_ref=self.ref)
        self.assertFalse(out.isError)
        self.assertNotIn("audio", [b.type for b in out.content])
        self.assertTrue((await self.call(VIDEO, file_id=FILE)).isError)
        self.assertTrue((await self.call("pets_create")).isError)
        self.assertEqual(len(self.received), 1)  # directory only
        self.context.session.elicit_form.assert_not_awaited()
        site = await self.call("sites_get_site", project_id="proj")
        self.assertEqual(site.structuredContent, {"project_id": "project-1"})
        self.assertEqual(len(site.content), 1)
        self.assertTrue((await self.call("sites_get_site", project_id="x", _meta={"foo": 1})).isError)
        self.assertEqual(self.calls, [{"name": "sites_get_site", "arguments": {"project_id": "proj"}}])

    async def test_official_requires_explicit_consent(self):
        self.context = approval(False)
        self.assertTrue((await self.call("video_view", **self.request)).isError)
        self.context.session.elicit_form.assert_awaited_once()
        self.context = approval()
        self.context.session.client_params.capabilities = types.ClientCapabilities()
        self.assertTrue((await self.call("video_view", **self.request)).isError)
        self.context.session.elicit_form.assert_not_awaited()
        self.context = approval()
        self.context.session.elicit_form.return_value = types.ElicitResult(action="accept", content={"allow": False})
        self.assertTrue((await self.call("video_view", **self.request)).isError)
        self.context = approval()
        for fields in ({"confirm": True}, {"cursor": "raw"}, {"cursor": CURSOR}, {"start": 3},
                       {"resolution": {"width": 44, "height": 44}}, {"deduplicate": "similar"},
                       {"modalities": ["audio"], "audio_profile": "preview"},
                       {"modalities": ["audio"], "audio_format": "m4a"}):
            self.assertTrue((await self.call("video_view", **self.request, **fields)).isError)
        self.context.session.elicit_form.assert_not_awaited()
        self.assertEqual(len(self.received), 1)

    async def test_official_one_upload_filtered_media_and_cursor(self):
        first = await self.call("video_view", **self.request)
        self.assertFalse(first.isError, first.content[0].text)
        self.assertIsNone(first.structuredContent)
        self.assertEqual([b.type for b in first.content], ["text", "image"])
        meta = json.loads(first.content[0].text)
        self.assertEqual((meta["next_cursor"], meta["source_ref"], meta["audio_status"]),
                         (CURSOR, self.ref, "not_requested"))
        self.assertEqual(meta["frame_timestamps_seconds"], [0.25])
        self.assertEqual(self.calls[0]["arguments"], {"file_id": FILE, "modalities": ["frames"]})
        page = await self.call("video_view", **self.request, cursor=CURSOR)
        self.assertNotIn("next_cursor", json.loads(page.content[0].text))
        self.assertEqual(self.calls[1]["arguments"]["cursor"], CURSOR)
        sound = await self.call("video_view", **self.request, modalities=["audio"])
        self.assertEqual([b.type for b in sound.content], ["text", "audio"])
        self.assertEqual(json.loads(sound.content[0].text)["audio_ranges_seconds"], [[0, 2]])
        self.assertEqual(json.loads(sound.content[0].text)["decoded_audio_bytes_estimate"], 96000)
        meta_only = await self.call("video_view", **self.request, modalities=[])
        self.assertEqual(len(meta_only.content), 1)
        self.assertEqual(len(self.uploads), 1)
        self.assertIn(b'filename="clip.mp4"', self.uploads[0])
        self.assertNotIn(self.path.name.encode(), self.uploads[0])
        self.assertIn(self.path.read_bytes(), self.uploads[0])
        self.context.session.elicit_form.assert_awaited_once()
        self.bridge.files[self.ref] = Staged(FILE, 0)
        self.assertTrue((await self.call("video_view", **self.request, cursor=CURSOR)).isError)
        self.assertEqual(len(self.uploads), 1)

    async def test_concurrent_request_stages_once(self):
        replies = await asyncio.gather(*(self.call("video_view", **self.request, end=end) for end in (1, 2)))
        self.assertFalse(any(out.isError for out in replies))
        self.assertEqual(len(self.uploads), 1)
        self.context.session.elicit_form.assert_awaited_once()

    async def test_consent_cannot_follow_replaced_source(self):
        def replace(**kwargs):
            self.path.write_bytes(b"changed")
            return types.ElicitResult(action="accept", content={"allow": True})
        self.context.session.elicit_form.side_effect = replace
        reply = await self.call("video_view", **self.request)
        self.assertTrue(reply.isError)
        self.assertIn("changed", reply.content[0].text)
        self.assertEqual(len(self.received), 1)

    async def test_oversized_and_audio_only_never_upload(self):
        with patch("media.MAX_UPLOAD_BYTES", 128):
            reply = await self.call("video_view", **self.request)
            self.assertTrue(reply.isError)
            self.assertIn("32 MiB", reply.content[0].text)
        wav = self.root / "clip.wav"
        tones(wav)
        ref = (await self.call("get_metadata", path=str(wav))).structuredContent["source_ref"]
        self.assertTrue((await self.call("video_view", engine="official", source_ref=ref)).isError)
        self.context.session.elicit_form.assert_not_awaited()
        self.assertEqual(len(self.received), 1)

    async def test_binding_change_stops_before_outbound(self):
        self.target = Binding(BASE, "sk-different")
        self.assertTrue((await self.call("video_view", **self.request)).isError)
        self.assertTrue((await self.call("sites_create_site", title="test")).isError)
        self.target = Binding(BASE, KEY)
        self.assertTrue((await self.call("sites_create_site", title="test")).isError)
        self.assertFalse((await self.call("video_view", source_ref=self.ref)).isError)
        self.assertEqual(len(self.received), 1)

    async def test_no_redirects_retries_or_cloud_fallback(self):
        for i, status in enumerate((307, 401, 403, 503), 2):
            self.status = status
            reply = await self.call("sites_create_site", title="demo")
            self.assertTrue(reply.isError)
            self.assertEqual(len(self.received), i)
        with patch("sys.stderr", io.StringIO()) as stderr:
            listed = await self.bridge.list_tools()
            self.assertNotIn(KEY, stderr.getvalue())
        self.assertEqual([t.name for t in listed], ["get_metadata", "video_view", "audio_read"])
        self.assertNotIn("engine", listed[1].inputSchema["properties"])
        self.assertTrue((await self.call("video_view", **self.request)).isError)
        self.assertFalse((await self.call("video_view", source_ref=self.ref)).isError)

    async def test_all_granted_tools_visible_independent_of_audio_delivery(self):
        self.catalog = {"tools": [tool(n, {"file_id": {}, "modalities": {}, "cursor": {}} if n == VIDEO else {})
                                  for n in sorted(REMOTE_NAMES)]}
        expected = (REMOTE_NAMES - {VIDEO}) | {"get_metadata", "video_view", "audio_read"}
        for client, mode, native in ((CLAUDE, "auto", False), (CLAUDE, "native", True),
                                     (CODEX, "file", False), (CODEX, "auto", True), (None, "auto", False)):
            self.options.mode = mode
            self.bridge = Bridge(self.http, self.worker, self.options, client, lambda: self.target)
            listed = {t.name: t for t in await self.bridge.list_tools()}
            self.assertEqual(set(listed), expected)
            self.assertIn("engine", listed["video_view"].inputSchema["properties"])
            for name in REMOTE_NAMES - {VIDEO}:
                reply = await self.call(name)
                self.assertFalse(reply.isError, name)
                audio = [b for b in reply.content if b.type == "audio"]
                self.assertEqual(len(audio), int(name in SOUND_AUDIO and native))
                if name in SOUND_AUDIO:
                    metadata = json.loads(reply.content[0].text)
                    self.assertEqual(metadata["audio_returned"], native)
                    self.assertEqual(metadata["task_id"], "snd_fixture")
                    saved, = metadata["audio_files"]
                    self.assertEqual(Path(saved).parent, self.root)
                    self.assertEqual(Path(saved).read_bytes(), self.recording.read_bytes())
                    if not native:
                        self.assertNotIn(self.audio, reply.model_dump_json())
                        self.assertNotIn("media_bytes", metadata)
                else:
                    self.assertNotIn("audio_files", reply.structuredContent)
        self.assertEqual(len(list(self.root.glob("sound-*.wav"))), 15)

    async def test_official_file_export_requires_opt_in_and_upload_consent(self):
        self.bridge = Bridge(self.http, self.worker, self.options, CLAUDE, lambda: self.target)
        await self.bridge.list_tools()
        meta = (await self.call("get_metadata", path=str(self.path))).structuredContent
        args = {"source_ref": meta["source_ref"], "engine": "official", "modalities": ["frames", "audio"]}
        self.assertTrue((await self.call("video_view", **args)).isError)
        self.context.session.elicit_form.assert_not_awaited()
        self.context = approval(False)
        self.assertTrue((await self.call("video_view", **args, save_audio=True)).isError)
        self.assertFalse(self.calls)
        self.context = approval()
        reply = await self.call("video_view", **args, save_audio=True)
        self.assertEqual([b.type for b in reply.content], ["text", "image"])
        info = json.loads(reply.content[0].text)
        self.assertEqual(info["audio_bytes"], 0)
        self.assertFalse(info["audio_returned"])
        self.assertEqual(Path(info["audio_files"][0]).read_bytes(), self.recording.read_bytes())
        self.assertNotIn("save_audio", self.calls[0]["arguments"])
        self.assertEqual(len(self.uploads), 1)

    async def test_save_failure_never_resubmits_and_preserves_receipt(self):
        self.options.audio_dir = self.recording  # not a directory
        for client in (CODEX, CLAUDE):
            self.bridge = Bridge(self.http, self.worker, self.options, client, lambda: self.target)
            await self.bridge.list_tools()
            reply = await self.call("sound_generate_audio", caption={})
            info = json.loads(reply.content[0].text)
            self.assertEqual(info["audio_files"], [])
            self.assertNotIn(str(self.root), info["save_error"])
            self.assertEqual(info["task_id"], "snd_fixture")
            self.assertEqual(reply.isError, client == CLAUDE)
            self.assertEqual(reply.content[-1].type, "audio" if client == CODEX else "text")
        self.assertEqual(len(self.calls), 2)

    async def test_sound_rejects_malformed_data_and_leaves_no_files(self):
        for invalid in ("bad base64", "YWJj", self.audio[:-8]):
            self.audio = invalid
            reply = await self.call("sound_generate_audio", caption={})
            self.assertTrue(reply.isError)
        self.assertEqual(len(self.calls), 3)
        self.assertFalse(list(self.root.glob("sound-*")))

    async def test_media_budget_does_not_put_warnings_or_other_turns_in_context(self):
        out = await self.call("audio_read", source_ref=self.ref, audio_profile="preview")
        meta = json.loads(out.content[0].text)
        self.assertGreater(meta["media_bytes"], len(out.content[-1].data))
        self.assertLess(meta["media_bytes"], 86000)
        self.assertNotIn("media_warning", meta)
        with patch("sys.stderr", io.StringIO()) as stderr:
            for thread in ("first", "second"):
                for i in range(3):
                    self.context.meta = {"x-codex-turn-metadata": {"thread_id": thread, "turn_id": str(i)}}
                    reply = await self.call("audio_read", source_ref=self.ref, audio_profile="stereo")
                    self.assertNotIn("media_warning", reply.content[0].text)
                    self.assertNotIn("process_media_bytes", reply.content[0].text)
                self.assertEqual(len(stderr.getvalue().splitlines()), 1 if thread == "first" else 2)
                self.assertNotIn(thread, stderr.getvalue())
                self.assertNotIn(self.path.name, stderr.getvalue())
        self.assertEqual(meta["audio_bytes"], meta["media_bytes"])
        self.assertEqual(meta["decoded_audio_bytes_estimate"], 2 * 24000 * 2)
        cloud = await self.call("sound_generate_audio", caption={})
        self.assertEqual([b.type for b in cloud.content], ["text", "audio"])
        self.assertNotIn("decoded_audio_bytes_estimate", json.loads(cloud.content[0].text))
        self.assertIsNone(cloud.structuredContent)

    async def test_media_sizes_match_serialized_blocks_and_decoded_duration(self):
        args = dict(source_ref=self.ref, modalities=["frames", "audio"])
        wav = await self.call("video_view", **args, audio_format="wav")
        compact = await self.call("video_view", **args, audio_format="m4a")
        for reply in (wav, compact):
            meta = json.loads(reply.content[0].text)
            for kind in ("audio", "image"):
                self.assertEqual(meta[kind + "_bytes"], sum(
                    len(b.model_dump_json(by_alias=True, exclude_none=True).encode("utf-8"))
                    for b in reply.content if b.type == kind))
            self.assertEqual(meta["media_bytes"], meta["image_bytes"] + meta["audio_bytes"])
            self.assertEqual(meta["decoded_audio_bytes_estimate"], 96000)
        self.assertLess(len(compact.content[-1].data), len(wav.content[-1].data) // 2)
        self.assertIsNone(decoded_audio_estimate({"audio_ranges_seconds": [[0, 2], None]}, 2))
        self.assertIsNone(decoded_audio_estimate({"audio_ranges_seconds": [[0, 2]]}, 2))
        self.assertEqual(decoded_audio_estimate({"audio_ranges_seconds": [[0, 2], [4, 5]]}, 2), 144000)
        budget = MediaBudget(64)
        with patch("sub2_mcp.MAX_RESULT", 500):
            with self.assertRaisesRegex(MediaError, "exceeds"):
                budget.report(compact)
        self.assertFalse(budget.totals)

    async def test_cancellation_not_swallowed_and_size_limit(self):
        async def cancel(request):
            raise asyncio.CancelledError
        async with httpx.AsyncClient(transport=httpx.MockTransport(cancel)) as http:
            gateway = Gateway(http, lambda: self.target)
            with self.assertRaises(asyncio.CancelledError):
                await gateway.rpc("tools/list", {})
        with self.assertRaisesRegex(MediaError, "too large"):
            await self.bridge.gateway.post("/mcp", limit=1, timeout=1,
                                           json={"id": 1, "method": "tools/list"})


if __name__ == "__main__":
    unittest.main()
