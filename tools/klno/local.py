"""Build klno on a local Linux Docker engine. Only --publish/--deploy write remotely."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tarfile
import tempfile
import time
import urllib.parse
import urllib.request
import zipfile

import codex_protocol
from deploy import sha

ROOT = Path(__file__).resolve().parents[2]
REPO = "KlN-4096/sub2api"
BRANCH = "refs/heads/klno"
HOSTS = {"lan": "31.108", "byte": "solidvps-la"}
SSH = ["-o", "BatchMode=yes", "-o", "ConnectTimeout=15", "-o", "StrictHostKeyChecking=yes"]
LINE_SSH_CONFIG = Path(__file__).with_name("ssh_config.local")
MCP_ARCHIVE = re.compile(r"sub2-mcp-\d+\.\d+\.\d+-windows-x64\.zip")


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def read(*args):
    return subprocess.check_output(args, cwd=ROOT, encoding="utf-8").strip()


def run(*args, **kwargs):
    subprocess.run(args, cwd=ROOT, check=True, **kwargs)


def git(*args):
    return read("git", *args)


def source():
    require(git("symbolic-ref", "HEAD") == BRANCH, "checkout klno first")
    require(not git("status", "--porcelain", "--untracked-files=no"), "commit tracked changes first")
    for path in ("tools/klno/local.py", "tools/klno/codex_protocol.py", "tools/klno/deploy.py", "tools/klno/check-build.sh",
                 "tools/klno/package_matrix.py", "tools/klno/Dockerfile", "tools/klno/test_local.py"):
        git("ls-files", "--error-unmatch", path)
    commit = git("rev-parse", "HEAD")
    version = git("show", commit + ":backend/cmd/server/VERSION")
    require(re.fullmatch(r"\d+\.\d+\.\d+-klno\.[1-9]\d*", version), "expected X.Y.Z-klno.N in VERSION")
    return commit, version


def archive_name(version):
    return f"sub2api_{version}_linux_amd64.tar.gz"


def release_archives(version):
    # The publisher runs on a Windows host without the builder's PyYAML.
    # Require exactly the five known targets, not whatever is in the directory.
    return [f"sub2api_{version}_{target}" for target in
            ("linux_amd64.tar.gz", "linux_arm64.tar.gz", "darwin_amd64.tar.gz",
             "darwin_arm64.tar.gz", "windows_amd64.zip")]


def release_files(manifest):
    names = release_archives(manifest["version"])
    if "mcp" in manifest:
        name = manifest["mcp"]
        require(MCP_ARCHIVE.fullmatch(name), "invalid MCP asset name")
        names.append(name)
    return names


def check_mcp(bundle, snapshot):
    # Only attach a separately checked Windows build of this commit's MCP.
    # Do not run the binary or extract files from the supplied ZIP.
    with tarfile.open(snapshot) as src, zipfile.ZipFile(bundle) as package:
        prefix = "tools/sub2-mcp/"
        sources = {f.name.removeprefix(prefix): src.extractfile(f).read() for f in src
                   if f.isfile() and f.name.startswith(prefix) and f.name != prefix + ".gitignore"}
        version = re.search(rb'^VERSION = "(\d+\.\d+\.\d+)"$', sources["sub2_mcp.py"], re.M)
        require(version and bundle.name == f"sub2-mcp-{version[1].decode()}-windows-x64.zip",
                "MCP version does not match source")
        names = package.namelist()
        require(len(names) == len({n.casefold() for n in names}) and
                all(n.startswith("sub2-mcp/") and ".." not in n.split("/") and "\\" not in n for n in names),
                "invalid MCP archive paths")
        require(package.getinfo("sub2-mcp/sub2-mcp.exe").file_size > 0 and package.testzip() is None,
                "invalid MCP package")
        for name, expected in sources.items():
            path = name if name == "README.md" or name.startswith("licenses/") else "src/" + name
            require(package.read("sub2-mcp/" + path) == expected, "MCP source mismatch: " + name)


def checksums(digests):
    return "".join(f"{digest}  {name}\n" for name, digest in sorted(digests.items()))


def migration_inventory(snapshot):
    result = {}
    with tarfile.open(snapshot) as src:
        runner = src.extractfile("backend/internal/repository/migrations_runner.go").read().decode()
        rules = {name: re.findall(r'"([a-f0-9]{64})"', values) for name, values in re.findall(
            r'"([^"]+\.sql)":\s*newMigrationChecksumCompatibilityRule\(([^)]*)\)', runner)}
        for file in src:
            if file.isfile() and re.fullmatch(r"backend/migrations/[^/]+\.sql", file.name):
                contents = src.extractfile(file).read().decode("utf-8").strip()
                if contents:
                    result[Path(file.name).name] = hashlib.sha256(contents.encode()).hexdigest()
    require(result, "empty migration inventory")
    return result, rules


def build(commit, version, out, mcp=None):
    require(read("docker", "info", "--format", "{{.OSType}}") == "linux", "start Docker in Linux mode")
    snapshot = out / "source.tar"
    run("git", "-c", "core.autocrlf=false", "archive", "--format=tar", "--output=" + str(snapshot), commit)
    if mcp:
        require(MCP_ARCHIVE.fullmatch(mcp.name), "invalid MCP asset name")
        bundle = out / mcp.name
        shutil.copyfile(mcp, bundle)
        check_mcp(bundle, snapshot)
    go = re.search(r"^go (\d+\.\d+\.\d+)$", git("show", commit + ":backend/go.mod"), re.M)
    require(go, "missing Go version")
    builder = "sub2api-local/checks:" + go[1]
    platform = "--platform=linux/amd64"
    dockerfile = git("show", commit + ":tools/klno/Dockerfile")
    run("docker", "build", platform, "--build-arg", "GO_VERSION=" + go[1], "-t", builder, "-",
        input=dockerfile.encode())
    date = git("show", "-s", "--format=%cI", commit)
    # No Windows node_modules, working tree, SSH keys or GitHub credentials in the container.
    with snapshot.open("rb") as src:
        run("docker", "run", "--rm", "-i", platform, "-v", "/var/run/docker.sock:/var/run/docker.sock",
            "--add-host=host.docker.internal:host-gateway", "-e", "TESTCONTAINERS_HOST_OVERRIDE=host.docker.internal",
            "--mount", f"type=bind,source={out},target=/out", "-e", "VERSION=" + version,
            "-e", "COMMIT=" + commit, "-e", "BUILD_DATE=" + date, builder,
            "bash", "-ec", "tar -xf - && bash tools/klno/check-build.sh", stdin=src)
    archive = out / archive_name(version)
    binary_sha = sha(out / "sub2api")
    with tarfile.open(archive) as tar:
        require(hashlib.file_digest(tar.extractfile("sub2api"), "sha256").hexdigest() == binary_sha,
                "archive does not match checked binary")
    # Build from committed resources; set Linux executable bit even on NTFS.
    context = out / "image-context.tar"
    run("git", "-c", "core.autocrlf=false", "archive", "--format=tar", "--output=" + str(context), commit, "--",
        "Dockerfile.goreleaser", "backend/resources", "deploy/docker-entrypoint.sh")
    with tarfile.open(context, "a") as tar, (out / "sub2api").open("rb") as binary:
        info = tar.gettarinfo(str(out / "sub2api"), arcname="sub2api")
        info.mode = 0o755
        tar.addfile(info, binary)
    image = "sub2api-local/klno:" + version
    with context.open("rb") as src:
        run("docker", "build", platform, "-f", "Dockerfile.goreleaser", "-t", image,
            "--label", "org.opencontainers.image.revision=" + commit,
            "--label", "org.opencontainers.image.version=" + version, "-", stdin=src)
    image_id = read("docker", "image", "inspect", "-f", "{{.Id}}", image)
    actual = read("docker", "run", "--rm", "--network", "none", "--entrypoint", "sha256sum", image_id, "/app/sub2api")
    require(actual.split()[0] == binary_sha, "image binary differs")
    run("docker", "save", "-o", str(out / "image.tar"), image)
    with tarfile.open(snapshot) as tar:
        (out / "deploy.py").write_bytes(tar.extractfile("tools/klno/deploy.py").read())
    migrations, rules = migration_inventory(snapshot)
    digests = {name: sha(out / name) for name in release_archives(version)}
    manifest = dict(version=version, commit=commit, binary_sha256=binary_sha, image_id=image_id, archives=digests,
                    archive_sha256=digests[archive.name], image_sha256=sha(out / "image.tar"),
                    deploy_sha256=sha(out / "deploy.py"), migrations=migrations, compatibility=rules)
    if mcp:
        manifest["mcp"] = bundle.name
        digests[bundle.name] = sha(bundle)
    (out / "checksums.txt").write_bytes(checksums(digests).encode())
    (out / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    return manifest


def validate(out, commit, version):
    m = json.loads((out / "manifest.json").read_bytes())
    require((m["commit"], m["version"]) == (commit, version), "build belongs to another commit")
    digests = m["archives"]
    require(set(digests) == set(release_files(m)), "wrong release matrix")
    require(m["archive_sha256"] == digests[archive_name(version)], "deployment archive mismatch")
    for name, digest in digests.items():
        require(sha(out / name) == digest, "wrong checksum: " + name)
    for name, key in (("image.tar", "image"), ("deploy.py", "deploy")):
        require(sha(out / name) == m[key + "_sha256"], "wrong checksum: " + name)
    require((out / "checksums.txt").read_bytes() == checksums(digests).encode(), "invalid checksums.txt")
    require((out / "deploy.py").read_bytes() == subprocess.check_output(
        ["git", "show", commit + ":tools/klno/deploy.py"], cwd=ROOT), "deploy helper not from release commit")
    return m


def github():
    token = os.environ.get("GH_TOKEN") or os.environ.get("GITHUB_TOKEN")
    if not token:
        result = subprocess.run(["git", "credential", "fill"], cwd=ROOT, capture_output=True, text=True,
                                input="protocol=https\nhost=github.com\n\n", check=True, timeout=30,
                                env={**os.environ, "GIT_TERMINAL_PROMPT": "0", "GCM_INTERACTIVE": "Never"})
        token = dict(s.split("=", 1) for s in result.stdout.splitlines() if "=" in s).get("password")
    require(token, "GitHub credentials unavailable")

    def api(path, method="GET", data=None, upload=False):
        host = "uploads.github.com" if upload else "api.github.com"
        url = f"https://{host}/repos/{REPO}" + ("/" + path if path else "")
        req = urllib.request.Request(url, method=method,
            data=data if upload or data is None else json.dumps(data).encode(),
            headers={"Accept": "application/vnd.github+json", "User-Agent": "klno-local-release",
                     "Content-Type": "application/octet-stream" if upload else "application/json"})
        req.add_unredirected_header("Authorization", "Bearer " + token)
        with urllib.request.urlopen(req, timeout=300) as response:
            return json.load(response)
    return api


def check_origin():
    allowed = {f"https://github.com/{REPO}", f"git@github.com:{REPO}"}
    for opts in ([], ["--push"]):
        require(git("remote", "get-url", "--all", *opts, "origin").removesuffix(".git") in allowed, "wrong origin")


def check_refs(commit, ref):
    require(git("ls-remote", "origin", BRANCH) == f"{commit}\t{BRANCH}", "origin/klno moved")
    require(git("ls-remote", "origin", ref + "^{}") == f"{commit}\t{ref}^{{}}", "wrong remote tag")


def publish(out, m, notes, lease):
    version, commit = m["version"], m["commit"]
    tag = "v" + version
    ref = "refs/tags/" + tag
    require(lease and re.fullmatch(r"[a-f0-9]{40}", lease), "--lease must be the reviewed old origin/klno SHA")
    check_origin()
    require(notes.strip(), "release notes required")
    api = github()
    require(api("")["permissions"]["push"], "GitHub write access required")
    message = f"Sub2API {tag}\n\n{notes.strip()}"
    local_tag = git("tag", "-l", tag)
    if local_tag:
        require(git("cat-file", "-t", ref) == "tag" and git("rev-parse", ref + "^{}") == commit
                and git("for-each-ref", "--format=%(contents)", ref) == message, "conflicting local tag")
    if not git("ls-remote", "origin", ref):
        require(git("ls-remote", "origin", BRANCH) == f"{lease}\t{BRANCH}", "origin/klno moved")
        if not local_tag:
            run("git", "tag", "-a", "--cleanup=verbatim", "-F", "-", tag, commit,
                input=(message + "\n").encode("utf-8"))
        run("git", "push", "--atomic", f"--force-with-lease={BRANCH}:{lease}", "origin",
            f"{commit}:{BRANCH}", f"{ref}:{ref}")
    check_refs(commit, ref)
    require(git("ls-remote", "origin", ref) == f"{git('rev-parse', ref)}\t{ref}", "remote tag object differs")
    matches = [r for r in api("releases?per_page=100") if r["tag_name"] == tag]
    require(len(matches) <= 1, "ambiguous release")
    if matches:
        release = matches[0]
        if not release["draft"]:
            return verify_release(api, out, m, notes)
        require(release["target_commitish"] == commit and release["body"].replace("\r\n", "\n") == notes.strip()
                and not release["prerelease"], "conflicting draft")
    else:
        release = api("releases", "POST", dict(tag_name=tag, target_commitish=commit, name="Sub2API " + tag,
                                             body=notes.strip(), draft=True))
    rid = release["id"]
    assets = [out / name for name in release_files(m) + ["checksums.txt"]]
    existing = {a["name"]: a for a in release["assets"]}
    require(existing.keys() <= {a.name for a in assets}, "unexpected draft assets")
    for asset in assets:
        upload = existing.get(asset.name) or api(f"releases/{rid}/assets?name=" + urllib.parse.quote(asset.name),
                                                 "POST", asset.read_bytes(), True)
        require(upload["state"] == "uploaded" and upload.get("digest") == "sha256:" + sha(asset),
                "GitHub asset mismatch: " + asset.name)
    check_refs(commit, ref)
    api(f"releases/{rid}", "PATCH", {"draft": False})
    verify_release(api, out, m, notes)


def verify_release(api, out, m, notes=None):
    tag = "v" + m["version"]
    release = api("releases/tags/" + tag)
    require(not release["draft"] and not release["prerelease"] and release["tag_name"] == tag, "not published")
    if notes is not None:
        require(release["body"].replace("\r\n", "\n") == notes.strip(), "release notes mismatch")
    check_origin()
    check_refs(m["commit"], "refs/tags/" + tag)
    assets = {a["name"]: a["digest"] for a in release["assets"] if a["state"] == "uploaded"}
    expected = release_files(m) + ["checksums.txt"]
    require(set(assets) == set(expected), "unexpected published assets")
    for name in expected:
        require(assets.get(name) == "sha256:" + sha(out / name), "published checksum mismatch: " + name)
    print("Verified:", release["html_url"], flush=True)


def ssh_options(alias):
    if alias == HOSTS["byte"] and LINE_SSH_CONFIG.is_file():
        return [*SSH, "-F", str(LINE_SSH_CONFIG)]
    return SSH


def ssh(alias, command):
    return subprocess.check_output(["ssh", *ssh_options(alias), alias, command], cwd=ROOT, encoding="utf-8", timeout=60).strip()


def deploy(out, m, old_sha, targets):
    require(re.fullmatch(r"[0-9a-f]{64}", old_sha or ""), "--old-sha must be the current binary SHA256")
    work = "/root/release-" + m["version"] + "-" + m["commit"][:9]
    manifest_sha = sha(out / "manifest.json")
    for host in targets:
        alias = HOSTS[host]
        files = ["deploy.py", "manifest.json", archive_name(m["version"])]
        if host == "lan":
            files.append("image.tar")
        required = sum((out / name).stat().st_size for name in files) + 2 * 1024**3
        stage = ssh(alias, f"umask 077; if test -d {work}; then cd {work} && "
                    f"echo '{manifest_sha}  manifest.json' | sha256sum -c --status - && echo resume; "
                    f"else test $(df -B1 --output=avail /root | tail -1) -gt {required} && "
                    f"mktemp -d {work}.stage.XXXXXXXX; fi")
        if stage != "resume":
            require(re.fullmatch(re.escape(work) + r"\.stage\.[a-zA-Z0-9]{8}", stage), "invalid stage path")
            run("scp", *ssh_options(alias), *(str(out / name) for name in files), alias + ":" + stage + "/", timeout=1800)
            ssh(alias, f"mv -Tn {stage} {work} && test ! -d {stage}")
        verify = f"printf '%s  %s\\n' {m['deploy_sha256']} deploy.py {manifest_sha} manifest.json | sha256sum -c -"
        ssh(alias, f"cd {work} && {verify} && if test ! -f {host}.started; then "
            f"nohup setsid python3 -I -u ./deploy.py {host} {manifest_sha} {old_sha} "
            "</dev/null >>dispatch.log 2>&1 & fi")
        print(f"{host}: {work}/dispatch.log", flush=True)
        deadline = time.monotonic() + 4800
        while time.monotonic() < deadline:
            raw = ssh(alias, f"cd {work} && if test -f result.json; then cat result.json; fi")
            if raw:
                result = json.loads(raw)
                require(result.get("success") and result.get("commit") == m["commit"]
                        and result.get("binary_sha256") == m["binary_sha256"] and result.get("host") == host,
                        f"{alias}: check {work}/dispatch.log; do not repeat the switch blindly")
                print(raw, flush=True)
                break
            time.sleep(15)
        else:
            raise TimeoutError(f"inspect {alias}:{work}/dispatch.log before retrying")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--publish", action="store_true", help="push klno + annotated tag and publish GitHub Release")
    parser.add_argument("--notes", type=Path, help="UTF-8 release notes file")
    parser.add_argument("--lease", help="reviewed current origin/klno commit; required for publication")
    parser.add_argument("--deploy", action="store_true", help="deploy verified published artifacts to both hosts")
    parser.add_argument("--host", choices=HOSTS, help="only deploy this host")
    parser.add_argument("--old-sha", help="expected SHA256 of the currently installed binary")
    parser.add_argument("--reuse", type=Path, help="reuse an existing local build for this commit")
    parser.add_argument("--mcp-zip", type=Path, help="attach a tested Windows Sub2 MCP ZIP to a new build")
    args = parser.parse_args()
    if args.mcp_zip and (args.reuse or not args.mcp_zip.is_file()):
        parser.error("--mcp-zip requires an existing bundle and cannot change a reused manifest")
    if args.publish and not (args.notes and args.lease):
        parser.error("--publish requires --notes and --lease")
    if args.deploy and not re.fullmatch(r"[a-f0-9]{64}", args.old_sha or ""):
        parser.error("--deploy requires --old-sha")
    if args.host and not args.deploy:
        parser.error("--host requires --deploy")
    if args.deploy and not (args.publish or args.reuse):
        parser.error("--deploy without --publish requires --reuse")
    commit, version = source()
    if not args.reuse or args.publish:
        codex_protocol.check()
    if args.reuse:
        out = args.reuse.resolve()
    else:
        (ROOT / "output").mkdir(exist_ok=True)
        out = Path(tempfile.mkdtemp(prefix=f"{version}-{commit[:9]}-", dir=ROOT / "output"))
        build(commit, version, out, args.mcp_zip)
    m = validate(out, commit, version)
    print("Local build:", out, flush=True)
    if args.publish:
        publish(out, m, args.notes.read_text(encoding="utf-8-sig"), args.lease)
    if args.deploy:
        if not args.publish:
            verify_release(github(), out, m)
        deploy(out, m, args.old_sha, [args.host] if args.host else HOSTS)


if __name__ == "__main__":
    main()
