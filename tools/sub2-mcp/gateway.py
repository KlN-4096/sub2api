"""One pinned Sub2 gateway per stdio process. No upstream credentials or inference."""

import asyncio
from dataclasses import dataclass, field
import itertools
import json
import os
from pathlib import Path
import re
import time
import tomllib
from urllib.parse import urlsplit

import httpx
from mcp import types

from media import MediaError

KEY_ENV = "SUB2API_API_KEY"
BASE_ENV = "SUB2API_BASE_URL"
TRUSTED = {"https://sub.klno.top", "https://cn.sub.klno.top"}
VIDEO = "video_understanding_video_view"
SOUND_AUDIO = frozenset({"sound_generate_audio", "sound_get_audio_result", "sound_extend_audio"})
REMOTE_NAMES = frozenset({
    VIDEO, "list_my_resources",
    "chatgpt_space_create_space", "chatgpt_space_get_space", "chatgpt_space_create_page",
    "chatgpt_space_read_page", "chatgpt_space_patch_page",
    "sites_check_slug_availability", "sites_create_site", "sites_get_site", "sites_update_site_metadata",
    *SOUND_AUDIO, "sound_create_voice", "sound_get_voice",
})
MIB = 1024 * 1024
MAX_RESULT = 20 * MIB
INVALID = "Invalid Sub2 gateway response. Do not automatically retry."
CHANGED = "Gateway settings changed. Reopen the MCP session before using gateway tools."


@dataclass(frozen=True)
class Binding:
    base: str
    key: str = field(repr=False)


def codex_turn(context):
    """Take only the two correlation IDs from this call, never from model arguments."""
    meta = getattr(context, "meta", None)
    if isinstance(meta, types.RequestParams.Meta):
        meta = meta.model_dump(by_alias=True, exclude_none=True)
    entry = meta.get("x-codex-turn-metadata") if isinstance(meta, dict) else None
    if isinstance(entry, str):
        try:
            entry = json.loads(entry)
        except (ValueError, RecursionError):
            return None
    if not isinstance(entry, dict):
        return None
    ids = entry.get("thread_id"), entry.get("turn_id")
    if all(isinstance(x, str) and re.fullmatch(r"[A-Za-z0-9_-]{1,128}", x) for x in ids):
        return ids
    return None


def endpoint(value, explicit=False):
    if not isinstance(value, str) or not value.isascii() or re.search(r"[\x00-\x20\x7f\\%?#@]", value):
        return None
    try:
        u = urlsplit(value)
        port = u.port
    except ValueError:
        return None
    if (u.path not in ("", "/", "/v1", "/v1/") or not u.hostname or port == 0
            or not re.fullmatch(r"[a-zA-Z0-9.-]+(?::[0-9]+)?", u.netloc)):
        return None
    origin = f"{u.scheme}://{u.netloc.lower()}"
    if explicit:
        if u.scheme != "https" and not (u.scheme == "http" and u.hostname == "127.0.0.1" and port):
            return None
    elif origin not in TRUSTED:
        return None
    return origin + "/v1"


def binding(base, key):
    if not base or not isinstance(key, str) or not re.fullmatch(r"[!-~]{1,1024}", key):
        return None
    return Binding(base, key)


def codex_binding(env):
    # Only the selected user provider. Never walk project configs, load auth.json,
    # run auth commands, use the system keychain or search for a working key.
    home = Path(env.get("CODEX_HOME") or Path.home() / ".codex")
    if not home.is_absolute() or (os.name == "nt" and len(home.drive) != 2):
        return None
    try:
        with (home / "config.toml").open("rb") as f:
            data = f.read(4 * MIB + 1)
        if len(data) > 4 * MIB:
            return None
        cfg = tomllib.loads(data.decode("utf-8-sig"))
        selected = cfg.get("model_provider")
        if "profile" in cfg:
            profile = cfg["profiles"][cfg["profile"]]
            if "model_providers" in profile:
                return None
            selected = profile.get("model_provider", selected)
        provider = cfg["model_providers"][selected]
        base = endpoint(provider.get("base_url"))
        if not base or "auth" in provider or "auth_command" in provider:
            return None
        key = provider.get("experimental_bearer_token")
        if "env_key" in provider:
            name = provider["env_key"]
            if key is not None or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
                return None
            key = env.get(name)
        return binding(base, key)
    except (OSError, ValueError, TypeError, KeyError, AttributeError, RecursionError):
        return None


def codex_host(client):
    return bool(re.search(r"(^|[^a-z])codex([^a-z]|$)", getattr(client, "name", ""), re.I))


def resolve(client, gateway=None, local_only=False, env=None, key_env=KEY_ENV):
    """Credential discovery is independent of how the client renders media."""
    if local_only:
        return None
    env = os.environ if env is None else env
    explicit = gateway or env.get(BASE_ENV)
    if explicit:
        return binding(endpoint(explicit, explicit=True), env.get(key_env))
    if key_env != KEY_ENV:
        return None  # never pair a manually selected key with a guessed URL
    labels = (getattr(client, "name", None), getattr(client, "title", None))
    if any(re.search(r"(^|[^a-z])claude(?:code|ai)?($|[^a-z])", label or "", re.I) for label in labels):
        base = endpoint(env.get("ANTHROPIC_BASE_URL"))
        keys = {env[k] for k in ("ANTHROPIC_AUTH_TOKEN", "ANTHROPIC_API_KEY") if env.get(k)}
        return binding(base, keys.pop()) if len(keys) == 1 else None
    if codex_host(client):
        return codex_binding(env)
    return None


def safe_schema(value):
    """The gateway emits inline schemas only. Never resolve server-provided references."""
    if isinstance(value, dict):
        return all(not k.startswith("$") and safe_schema(v) for k, v in value.items())
    if isinstance(value, list):
        return all(safe_schema(item) for item in value)
    return True


def catalog_tools(response):
    entries = response.get("tools")
    if not isinstance(entries, list) or response.get("nextCursor"):
        raise MediaError(INVALID)
    allowed = {}
    for item in entries:
        if not isinstance(item, dict) or not isinstance(name := item.get("name"), str):
            raise MediaError(INVALID)
        if name not in REMOTE_NAMES:
            continue
        if name in allowed:
            raise MediaError(INVALID)
        schema = item.get("inputSchema")
        if (not isinstance(schema, dict) or schema.get("type") != "object"
                or schema.get("additionalProperties") is not False or not safe_schema(schema)):
            continue
        if name == VIDEO:
            props = schema.get("properties") or {}
            if not all(k in props for k in ("file_id", "modalities", "cursor")):
                continue  # do not upload to a gateway without safe modality and paging support
        annotations = item.get("annotations") or {}
        allowed[name] = types.Tool(
            name=name, description=item.get("description"), inputSchema=schema,
            annotations=types.ToolAnnotations(
                readOnlyHint=annotations.get("readOnlyHint") is True,
                destructiveHint=annotations.get("destructiveHint", True) is not False,
                openWorldHint=True,
            ),
        )
    return allowed


@dataclass(frozen=True)
class Staged:
    file_id: str
    expires: float


class Gateway:
    def __init__(self, http, resolve_binding):
        self.http = http
        self.resolve_binding = resolve_binding
        self.bound = resolve_binding()
        self.changed = False
        self.ids = itertools.count(1)

    def current(self):
        if self.changed or self.bound != self.resolve_binding():
            self.changed = True
            raise MediaError(CHANGED)
        if not self.bound:
            raise MediaError("No Sub2 provider configured for this session.")
        return self.bound

    async def post(self, path, *, limit, timeout, turn=None, **body):
        target = self.current()
        # Build a fresh request: no cookies, redirects, proxy variables or
        # caller-controlled headers, including when a server responds Set-Cookie.
        headers = {
            "Authorization": "Bearer " + target.key, "Accept": "application/json, text/event-stream",
            "Accept-Encoding": "identity", "MCP-Protocol-Version": "2025-06-18",
        }
        if turn:
            headers["X-Sub2-Thread-Id"], headers["X-Sub2-Turn-Id"] = turn
        req = httpx.Request("POST", target.base + path, headers=headers, **body)
        if path == "/mcp" and len(req.content) > MIB:
            raise MediaError("Sub2 tool input exceeds 1 MiB. Split the operation.")
        try:
            async with asyncio.timeout(timeout):
                resp = await self.http.send(req, stream=True, follow_redirects=False)
                try:
                    if resp.status_code in (401, 403):
                        raise MediaError("Sub2 denied access. Check the gateway key, group and upstream tool settings.")
                    if resp.status_code == 409:
                        raise MediaError("No matching Codex turn. Use the same Sub2 key as the conversation "
                                         "or ask the administrator to pin a tool upstream for this group.")
                    if resp.status_code != 200:
                        raise MediaError(f"Sub2 returned HTTP {resp.status_code}. Do not automatically retry.")
                    if (resp.headers.get("content-type", "").split(";")[0].strip().lower() != "application/json"
                            or resp.headers.get("content-encoding", "identity") != "identity"):
                        raise MediaError(INVALID)
                    data = bytearray()
                    async for chunk in resp.aiter_bytes():
                        if len(data) + len(chunk) > limit:
                            raise MediaError("Sub2 result too large. Narrow the selection; do not retry a write.")
                        data.extend(chunk)
                finally:
                    await resp.aclose()
            obj = json.loads(data)
            if not isinstance(obj, dict):
                raise MediaError(INVALID)
            return obj
        except (httpx.HTTPError, TimeoutError, OSError):
            raise MediaError("Sub2 connection failed. The operation may have completed; do not retry automatically.") from None
        except (ValueError, RecursionError):
            raise MediaError(INVALID) from None

    async def rpc(self, method, params, turn=None):
        n = next(self.ids)
        listing = method == "tools/list"
        response = await self.post("/mcp", limit=MIB if listing else MAX_RESULT,
                                   timeout=10 if listing else 245, turn=turn,
                                   json={"jsonrpc": "2.0", "id": n, "method": method, "params": params})
        if (response.get("jsonrpc") != "2.0" or response.get("id") != n or "error" in response
                or not isinstance(response.get("result"), dict)):
            raise MediaError(INVALID)
        return response["result"]

    async def upload(self, file, turn=None):
        receipt = await self.post("/mcp/files", limit=8192, timeout=45, turn=turn,
                                  data={"purpose": "user_data"}, files={"file": file})
        file_id = receipt.get("id")
        expires = receipt.get("expires_at")
        if (not isinstance(file_id, str) or not re.fullmatch(r"file-[0-9a-f]{32}", file_id)
                or not isinstance(expires, int) or expires <= time.time()
                or receipt.get("bytes") != len(file[1]) or receipt.get("purpose") != "user_data"):
            raise MediaError(INVALID)
        return Staged(file_id, expires)

    async def call(self, name, args, turn=None):
        if name not in REMOTE_NAMES:
            raise MediaError("Unknown Sub2 tool.")
        reply = await self.rpc("tools/call", {"name": name, "arguments": args}, turn)
        if reply.get("isError"):
            raise MediaError("Sub2 rejected the tool request. Check grant, resource ownership and arguments. "
                             "Do not automatically retry or switch engines.")
        meta = reply.get("structuredContent")
        if not isinstance(meta, dict):
            raise MediaError(INVALID)
        if name in SOUND_AUDIO:
            # Server receipt fields only. In particular, the gateway cannot
            # name a local file, inject a download URL or fake a save result.
            meta = {k:meta[k] for k in (
                "task_id", "status", "seconds", "part", "next_part", "retry_after_seconds",
                "audio_start_seconds", "audio_end_seconds", "retrievable",
            ) if k in meta and isinstance(meta[k], (str, int, float, bool))}
        media = []
        for part in reply.get("content", []):
            kind, mime = part.get("type"), part.get("mimeType")
            # Ignore server-provided text, links, annotations and _meta. Sub2
            # always supplies the public text as structuredContent as well.
            if (kind == "image" and name == VIDEO and "frames" in args["modalities"]
                    and mime in ("image/jpeg", "image/png", "image/webp")):
                media.append(types.ImageContent(type=kind, mimeType=mime, data=part["data"]))
            elif (kind == "audio" and mime in ("audio/wav", "audio/mp4", "audio/mpeg")
                  and (name in SOUND_AUDIO or (name == VIDEO and "audio" in args["modalities"]))):
                media.append(types.AudioContent(type=kind, mimeType=mime, data=part["data"]))
        return meta, media
