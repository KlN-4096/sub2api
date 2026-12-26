"""Check the stable Codex Responses protocol before a local klno build.

Check the fork against the reviewed serialization contract offline, even when
the latest stable tag is unchanged. Compare newer upstream trees without
checking out, executing or downloading upstream blobs.
"""
import ast
import os
from pathlib import Path
import re
import subprocess
import tempfile


UPSTREAM = "https://github.com/openai/codex.git"
BASELINE = "rust-v0.180.0"
BASE_COMMIT = "cc8ab2ea5654c15673ca3095fee461c88429a0c3"
SOURCES = (
    "codex-rs/codex-api/src/common.rs",
    "codex-rs/codex-api/src/requests/headers.rs",
    "codex-rs/codex-api/src/endpoint/responses.rs",
    "codex-rs/codex-api/src/endpoint/responses_websocket.rs",
    "codex-rs/codex-api/src/endpoint/responses_websocket",
    "codex-rs/codex-api/src/responses_headers.rs",
    "codex-rs/codex-api/src/sse/responses.rs",
    "codex-rs/codex-api/src/sse/responses_error.rs",
    "codex-rs/core/src/client.rs",
    "codex-rs/core/src/responses_headers.rs",
    "codex-rs/core/src/responses_metadata.rs",
    "codex-rs/core/src/turn_metadata.rs",
    "codex-rs/core/src/turn_metadata/sampling_lineage.rs",
    "codex-rs/core/src/session/session.rs",
    "codex-rs/core/src/state/auto_compact_window.rs",
    "codex-rs/core/tests/suite/turn_state.rs",
    "codex-rs/protocol/src/turn_input.rs",
)

# Reviewed serde field order from codex-api/src/common.rs, not the Go tables.
# WS includes the enum tag but not #[serde(skip)] tool_results. Legacy compact
# uses a different, retired schema and is deliberately not part of this pin.
ORDER_BASELINE = "rust-v0.180.0"
ORDERS = {
    ("codexResponsesFieldOrder", "RESPONSES_ORDER"): (
        "model stream service_tier input tools tool_choice parallel_tool_calls reasoning store "
        "stream_options include prompt_cache_key prompt_cache_options text client_metadata "
        "access_programs request_country"
    ),
    ("codexWSCreateFieldOrder", "WS_CREATE_ORDER"): (
        "type model stream service_tier previous_response_id input tools tool_choice parallel_tool_calls "
        "reasoning store stream_options include prompt_cache_key prompt_cache_options text generate "
        "client_metadata access_programs request_country"
    ),
}
ROOT = Path(__file__).resolve().parents[2]
GO_TABLES = ROOT / "backend/internal/service/openai_codex_body_order.go"
PROBE = ROOT / "tools/fp_probe.py"


def check_local_orders():
    if BASELINE != ORDER_BASELINE:
        raise RuntimeError(f"Review the Codex field order for {BASELINE} before updating ORDER_BASELINE")
    go = GO_TABLES.read_text(encoding="utf-8")
    # Read only literal assignments: importing the probe would read its runtime environment.
    probe = {node.targets[0].id: node.value for node in ast.parse(PROBE.read_text(encoding="utf-8")).body
             if isinstance(node, ast.Assign) and isinstance(node.targets[0], ast.Name)}
    for (go_name, probe_name), fields in ORDERS.items():
        expected = fields.split()
        # Retain older clients' top-level instructions immediately before input.
        expected.insert(expected.index("input"), "instructions")
        match = re.search(rf'\b{go_name}\s*=\s*\[\]string\s*\{{((?:\s*"[a-z_]+",)+)\s*\}}', go)
        actual = re.findall(r'"([a-z_]+)"', match[1]) if match else None
        if actual != expected:
            raise RuntimeError(f"{go_name} differs from {BASELINE}: expected {expected}, got {actual}")
        if probe_name not in probe or ast.literal_eval(probe[probe_name]) != expected:
            raise RuntimeError(f"{probe_name} in {PROBE.name} differs from {BASELINE}: expected {expected}")


def git(*args, cwd=None):
    return subprocess.check_output(
        ["git", *args], cwd=cwd, text=True, encoding="utf-8", timeout=90,
        env={**os.environ, "GIT_TERMINAL_PROMPT": "0"},
    ).strip()


def stable_refs(output):
    tags, peeled = {}, {}
    for line in output.splitlines():
        match = re.fullmatch(r"([0-9a-f]{40})\s+refs/tags/(rust-v[0-9]+\.[0-9]+\.[0-9]+)(\^\{\})?", line)
        if match:
            commit, tag, annotated = match.groups()
            (peeled if annotated else tags)[tag] = commit
    return {tag: peeled.get(tag, commit) for tag, commit in tags.items()}


def compare(latest, commit):
    with tempfile.TemporaryDirectory(prefix="klno-codex-") as tmp:
        repo = Path(tmp)
        git("init", "--quiet", "--bare", cwd=repo)
        refs = [f"refs/tags/{tag}:refs/tags/{tag}" for tag in (BASELINE, latest)]
        git("fetch", "--quiet", "--no-tags", "--depth=1", "--filter=blob:none", UPSTREAM, *refs, cwd=repo)
        for tag, expected in ((BASELINE, BASE_COMMIT), (latest, commit)):
            if git("rev-parse", tag + "^{commit}", cwd=repo) != expected:
                raise RuntimeError(f"Codex {tag} changed during protocol check")
        return git("diff", "--no-renames", "--name-status", BASE_COMMIT, commit, "--", *SOURCES, cwd=repo)


def check():
    check_local_orders()
    tags = stable_refs(git("ls-remote", "--tags", UPSTREAM, "refs/tags/rust-v*"))
    if tags.get(BASELINE) != BASE_COMMIT:
        raise RuntimeError(f"Codex protocol baseline {BASELINE} is missing or changed")
    latest = max(tags, key=lambda tag: tuple(map(int, tag.removeprefix("rust-v").split("."))))
    if tags[latest] != BASE_COMMIT:
        changes = compare(latest, tags[latest])
        if changes:
            raise RuntimeError(f"Codex protocol drift {BASELINE} -> {latest}; review before updating "
                               f"tools/klno/codex_protocol.py:\n{changes}")
    print(f"Codex protocol OK: {BASELINE} -> {latest} ({len(SOURCES)} paths; HTTP/WS field order OK)", flush=True)


if __name__ == "__main__":
    check()
