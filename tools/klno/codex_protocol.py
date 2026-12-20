"""Check the stable Codex Responses protocol before a local klno build.

Only list refs on the normal path. When upstream releases a newer version,
compare trees without checking out, executing or downloading upstream blobs.
"""
import os
from pathlib import Path
import re
import subprocess
import tempfile


UPSTREAM = "https://github.com/openai/codex.git"
BASELINE = "rust-v0.179.0"
BASE_COMMIT = "def35dcf1e9d26e96d542cbe87d9db15d088cb6b"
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
    "codex-rs/core/src/session/session.rs",
    "codex-rs/core/src/state/auto_compact_window.rs",
    "codex-rs/core/tests/suite/turn_state.rs",
)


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
    tags = stable_refs(git("ls-remote", "--tags", UPSTREAM, "refs/tags/rust-v*"))
    if tags.get(BASELINE) != BASE_COMMIT:
        raise RuntimeError(f"Codex protocol baseline {BASELINE} is missing or changed")
    latest = max(tags, key=lambda tag: tuple(map(int, tag.removeprefix("rust-v").split("."))))
    if tags[latest] != BASE_COMMIT:
        changes = compare(latest, tags[latest])
        if changes:
            raise RuntimeError(f"Codex protocol drift {BASELINE} -> {latest}; review before updating "
                               f"tools/klno/codex_protocol.py:\n{changes}")
    print(f"Codex protocol OK: {BASELINE} -> {latest} ({len(SOURCES)} paths)", flush=True)


if __name__ == "__main__":
    check()
