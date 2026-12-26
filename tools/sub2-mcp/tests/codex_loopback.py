"""Verify Codex stdio -> Responses media transport, without any real model requests.

Only synthetic data is read. Each run uses a new empty CODEX_HOME and a loopback
Responses stub whose only tool calls are sub2.get_metadata/video_view/audio_read.
"""

import argparse
import base64
import gzip
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import wave

import av
from PIL import Image

from fixtures import tones, video


PROFILES = {
    "astra": ("gpt-6.3-astra", ["text", "image", "audio"], "code_mode_only"),
    "sol": ("gpt-6.2-sol", ["text", "image"], "code_mode_only"),
    "vision": ("fixture-vision", ["text", "image"], "direct"),
    "text": ("fixture-text", ["text"], "direct"),
    "audio": ("fixture-audio", ["text", "audio"], "direct"),
    "av": ("fixture-av", ["text", "image", "audio"], "direct"),
}


def model_catalog(model, modalities, mode):
    return {"models": [{
        "slug": model, "display_name": model, "priority": 1, "visibility": "list",
        "supported_in_api": True, "supported_reasoning_levels": [], "shell_type": "shell_command",
        "base_instructions": "You are a local protocol fixture.", "supports_search_tool": False,
        "supports_reasoning_summary_parameter": False, "default_reasoning_summary": "none",
        "support_verbosity": False, "web_search_tool_type": "text", "tool_mode": mode,
        "supports_parallel_tool_calls": False, "supports_image_detail_original": True,
        "truncation_policy": {"mode": "tokens", "limit": 10000},
        "context_window": 272000, "experimental_supported_tools": [],
        "input_modalities": modalities, "prefer_websockets": False, "use_responses_lite": False,
    }]}


def summarize(block):
    if isinstance(block, str):
        return block[:175]
    return (block.get("type"), block.get("text", "")[:175])


def output_of(body, call_id):
    for item in body["input"]:
        if item.get("type", "").endswith("call_output") and item.get("call_id") == call_id:
            output = item["output"]
            return output if isinstance(output, list) else [output]
    raise AssertionError(f"No output for {call_id}: {[m.get('type') for m in body['input']]}")


def tool_call(mode, name, args):
    call_id = f"call_{name}"
    if mode == "code_mode_only":
        code = (f"const r=await tools.mcp__sub2__{name}({json.dumps(args)});"
                "for(const b of r.content){if(b.type==='text')text(b.text);"
                "else if(b.type==='image')image(b);else if(b.type==='audio')audio(b)}")
        return dict(type="custom_tool_call", name="exec", call_id=call_id, input=code)
    return dict(type="function_call", namespace="mcp__sub2", name=name, call_id=call_id,
                arguments=json.dumps(args))


def serve_fixture(clip, recording, model, mode, requests, errors):
    class Fixture(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_GET(self):
            self.send_error(404)

        def do_POST(self):
            try:
                assert self.path == "/v1/responses", self.path
                assert not self.headers.get("Authorization"), "Expected anonymous loopback"
                data = self.rfile.read(int(self.headers["Content-Length"]))
                if self.headers.get("Content-Encoding") == "gzip":
                    data = gzip.decompress(data)
                req = json.loads(data)
                assert req["model"] == model, req["model"]
                requests.append(req)
                tool_names = [t.get("name", t.get("type")) for t in req.get("tools", [])]
                if len(requests) == 1:
                    expected = "exec" if mode == "code_mode_only" else "mcp__sub2"
                    assert expected in tool_names, ("missing expected tool", expected, tool_names)
                    item = tool_call(mode, "get_metadata", {"path": str(clip)})
                elif len(requests) == 2:
                    blocks = output_of(req, "call_get_metadata")
                    info = next((b if isinstance(b, str) else b.get("text") for b in blocks
                                 if "source_ref" in str(b)), None)
                    assert info, [summarize(b) for b in blocks]
                    ref = json.JSONDecoder().raw_decode(info[info.index("{"):])[0]["source_ref"]
                    item = tool_call(mode, "video_view",
                                     {"source_ref": ref, "start": 0, "end": 2, "fps": 1,
                                      "crop": {"x": 6, "y": 4, "width": 68, "height": 70},
                                      "resolution": {"width": 86, "height": 48},
                                      "modalities": ["frames", "audio"]})
                elif len(requests) == 3:
                    item = tool_call(mode, "audio_read",
                                     {"path": str(recording), "start": 1.0, "end": 5.0})
                else:
                    item = dict(type="message", id="msg_done", role="assistant",
                                content=[dict(type="output_text", text="LOOPBACK_OK")])
                rid = f"resp_{len(requests)}"
                events = [
                    {"type": "response.created", "response": {"id": rid}},
                    {"type": "response.output_item.done", "item": item},
                    {"type": "response.completed", "response": {"id": rid, "usage": {
                        "input_tokens": 1, "output_tokens": 1, "total_tokens": 2}}},
                ]
                wire = "".join(f"event: {e['type']}\ndata: {json.dumps(e)}\n\n" for e in events).encode()
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Content-Length", str(len(wire)))
                self.end_headers()
                self.wfile.write(wire)
            except Exception as exc:
                errors.append(repr(exc)[:650])
                self.send_error(400)
    return Fixture


def verify(reqs, modalities):
    assert len(reqs) == 4, f"Expected four same-endpoint requests, got {len(reqs)}."
    keys = {r.get("prompt_cache_key") for r in reqs}
    assert len(keys) == 1 and None not in keys, "Conversation was not preserved"
    blocks = output_of(reqs[2], "call_video_view")
    images = [b for b in blocks if isinstance(b, dict) and b.get("type") == "input_image"]
    audios = [b for b in blocks if isinstance(b, dict) and b.get("type") == "input_audio"]
    assert len(images) == (2 if "image" in modalities else 0), [summarize(b) for b in blocks]
    assert len(audios) == (1 if "audio" in modalities else 0), [summarize(b) for b in blocks]
    for block, channel in zip(images, (0, 2)):
        data = base64.b64decode(block["image_url"].split(",", 1)[1], validate=True)
        image = Image.open(io.BytesIO(data))
        assert image.size == (86, 48), image.size
        assert image.getpixel((10, 10))[channel] > 215
    for block in audios:
        assert block["audio_url"].startswith("data:audio/wav;base64,")
        data = base64.b64decode(block["audio_url"].split(",", 1)[1], validate=True)
        with wave.open(io.BytesIO(data)) as wav:
            assert wav.getnframes() >= 1.9 * wav.getframerate()
    text = str(blocks) if not images and not audios else " ".join(
        b if isinstance(b, str) else b.get("text", "") for b in blocks)
    assert "duration_seconds" in text and "source_ref" in text
    assert "data:audio/" not in text and "data:image/" not in text
    for kind in ("image", "audio"):
        if kind not in modalities:
            assert f"{kind} content omitted" in text, text[:450]
    sound = output_of(reqs[-1], "call_audio_read")
    audio_files = [b for b in sound if isinstance(b, dict) and b.get("type") == "input_audio"]
    assert len(audio_files) == int("audio" in modalities), [summarize(b) for b in sound]
    for block in audio_files:
        assert block["audio_url"].startswith("data:audio/mp4;base64,"), block["audio_url"][:32]
        data = base64.b64decode(block["audio_url"].split(",", 1)[1], validate=True)
        with av.open(io.BytesIO(data)) as clip:
            stream = clip.streams.audio[0]
            assert stream.cctx.name == "aac"
            assert sum(f.samples for f in clip.decode(stream)) == 4 * 24000
    if "audio" not in modalities:
        assert "audio content omitted" in str(sound) and "data:audio/" not in str(sound)
    return len(images), len(audios), len(audio_files)


def run(codex, exe, profile):
    model, modalities, mode = PROFILES[profile]
    with tempfile.TemporaryDirectory(prefix="media-codex-") as tmp:
        work = Path(tmp)
        home = work / "sandbox-home"
        home.mkdir()
        clip = work / "测试 video.mp4"
        video(clip, split=True)
        recording = work / "独立 声音.wav"
        tones(recording, seconds=5)
        catalog = home / "models.json"
        catalog.write_text(json.dumps(model_catalog(model, modalities, mode)), encoding="utf-8")
        reqs, errors = [], []
        handler = serve_fixture(clip, recording, model, mode, reqs, errors)
        command = str(exe or sys.executable)
        args = [] if exe else [str(Path(__file__).resolve().parents[1] / "sub2_mcp.py")]
        args.extend(["--stdio", "--local-only", "--root", tmp])
        with ThreadingHTTPServer(("127.0.0.1", 0), handler) as http:
            port = http.server_port
            cfg = f"""
model_provider = "offline"
model = "{model}"
model_catalog_json = {json.dumps(str(catalog))}
approval_policy = "never"
sandbox_mode = "read-only"
check_for_update_on_startup = false
web_search = "disabled"
[model_providers.offline]
name = "Loopback"
base_url = "http://127.0.0.1:{port}/v1"
wire_api = "responses"
requires_openai_auth = false
supports_websockets = false
request_max_retries = 0
stream_max_retries = 0
[projects.{json.dumps(tmp)}]
trust_level = "trusted"
[mcp_servers.sub2]
command = {json.dumps(command)}
args = {json.dumps(args)}
enabled = true
required = true
startup_timeout_sec = 12
[analytics]
enabled = false
"""
            (home / "config.toml").write_text(cfg, encoding="utf-8")
            env = {k: os.environ[k] for k in ("SystemRoot", "WINDIR", "COMSPEC", "TEMP", "TMP",
                                              "PATH", "PATHEXT", "PROCESSOR_ARCHITECTURE")
                   if k in os.environ}
            env.update(CODEX_HOME=str(home), USERPROFILE=tmp, HOME=tmp, APPDATA=tmp,
                       LOCALAPPDATA=tmp, NO_PROXY="127.0.0.1,localhost",
                       HTTP_PROXY="http://127.0.0.1:1", HTTPS_PROXY="http://127.0.0.1:1",
                       ALL_PROXY="http://127.0.0.1:1")
            thread = threading.Thread(target=http.serve_forever, daemon=True)
            thread.start()
            try:
                proc = subprocess.run([str(codex), "exec", "--ephemeral", "--skip-git-repo-check",
                                       "--json", "--color", "never", "--cd", tmp, "TEST_ONLY"],
                                      env=env, cwd=tmp, timeout=40, capture_output=True,
                                      stdin=subprocess.DEVNULL)
            finally:
                http.shutdown()
                thread.join()
        if errors or proc.returncode or b"LOOPBACK_OK" not in proc.stdout:
            raise AssertionError((errors, proc.returncode, proc.stderr.decode("utf-8", "replace")[-950:],
                                  proc.stdout.decode("utf-8", "replace")[-750:]))
        images, soundtrack, standalone = verify(reqs, modalities)
        print(f"PASS 127.0.0.1:{port} {model} {mode}: {images} images, {soundtrack} soundtrack, "
              f"{standalone} standalone M4A; same session, 4 anonymous Responses requests")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--codex", type=Path, required=True)
    parser.add_argument("--exe", type=Path)
    parser.add_argument("--profile", choices=PROFILES)
    args = parser.parse_args()
    for name in ([args.profile] if args.profile else PROFILES):
        run(args.codex.resolve(strict=True), args.exe.resolve(strict=True) if args.exe else None, name)
