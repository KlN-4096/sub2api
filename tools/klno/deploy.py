"""One-shot Sub2API rollout with private backups and no rehearsal."""
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tarfile
import time
import urllib.error
import urllib.request

HTTP = urllib.request.build_opener(urllib.request.ProxyHandler({}))
HEALTH_WAIT_SECONDS = 600
DISK_RESERVE = 2 * 1024**3


def run(args, *, input=None, timeout=30, cwd=None, merged=False):
    result = subprocess.run(args, input=input, text=True, capture_output=True,
                            check=True, timeout=timeout, cwd=cwd)
    return (result.stdout + (result.stderr if merged else "")).strip()


def sha(path):
    h = hashlib.sha256()
    with Path(path).open("rb") as source:
        for block in iter(lambda: source.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def atomic_write(path, data):
    path = Path(path)
    stat = path.stat()
    temp = path.with_name(path.name + ".release-next")
    with temp.open("xb") as output:
        output.write(data)
        output.flush()
        os.fsync(output.fileno())
    os.chown(temp, stat.st_uid, stat.st_gid)
    os.chmod(temp, stat.st_mode & 0o7777)
    os.replace(temp, path)


def compose_update(text, old_image, image):
    old = "    image: " + old_image
    assert text.count(old + "\n") == 1, "unexpected compose image"
    return text.replace(old + "\n", "    image: " + image + "\n", 1)


def db(host, sql):
    prefix = ["runuser", "-u", "postgres", "--"] if host == "byte" else ["docker", "exec", "-i", "sub2api-postgres"]
    user = "postgres" if host == "byte" else "sub2api"
    query = ("BEGIN READ ONLY; SET LOCAL statement_timeout='8s'; SET LOCAL lock_timeout='2s';\n"
             + sql + "\nROLLBACK;")
    return run(prefix + ["psql", "-XqAt", "-U", user, "-d", "sub2api", "-v", "ON_ERROR_STOP=1"],
               input=query, timeout=20)


def migrations(host):
    return json.loads(db(host, "SELECT COALESCE(json_object_agg(filename,checksum),'{}'::json) FROM schema_migrations;"))


def pending_migrations(before, manifest):
    files = manifest["migrations"]
    for name in before.keys() & files.keys():
        accepted = manifest["compatibility"].get(name, [])
        assert before[name] == files[name] or (before[name] in accepted and files[name] in accepted), \
            "incompatible migration: " + name
    return {k: v for k, v in files.items() if k not in before}


def activate(host, port, path, saved, before, pending, binary_sha, old_id=None, old_image=None):
    def restart():
        if host == "lan":
            run(["docker", "compose", "up", "-d", "--pull", "never", "--no-deps", "--force-recreate", "sub2api"],
                cwd=path.parent, timeout=180)
        else:
            run(["systemctl", "restart", "sub2api"], timeout=90)

    installed = sha(path)
    try:
        restart()
        healthy(port)
        assert status(f"http://127.0.0.1:{port}/api/v1/admin/settings") == 401
        if host == "lan":
            assert run(["docker", "exec", "sub2api", "sha256sum", "/app/sub2api"]).split()[0] == binary_sha
        else:
            pid = run(["systemctl", "show", "sub2api", "-p", "MainPID", "--value"])
            assert sha(Path("/proc") / pid / "exe") == binary_sha
    except Exception:
        # Even an unrecorded, non-transactional migration may have changed the DB.
        if pending or migrations(host) != before or sha(path) != installed:
            print("Automatic rollback unsafe; inspect backup and database", flush=True)
            raise
        if host == "lan":
            assert run(["docker", "image", "inspect", "-f", "{{.Id}}", old_image]) == old_id
        atomic_write(path, saved.read_bytes())
        restart()
        healthy(port)
        (saved.parent / "restored").touch(exist_ok=False)
        print("Previous application restored; database untouched", flush=True)
        raise


def containers(host):
    if host == "byte" and shutil.which("docker") is None:
        return None
    ids = run(["docker", "ps", "-aq", "--no-trunc"]).splitlines()
    result = {}
    if ids:
        for item in json.loads(run(["docker", "inspect"] + ids)):
            if item["Name"] != "/sub2api":
                state = item["State"]
                result[item["Name"]] = {
                    "id": item["Id"], "started_at": state["StartedAt"],
                    "finished_at": state["FinishedAt"], "status": state["Status"],
                    "running": state["Running"], "paused": state["Paused"],
                }
    return result


def units(host):
    names = ["caddy", "postgresql@16-main", "redis-server"] if host == "byte" else []
    result = {}
    for name in names:
        fields = run(["systemctl", "show", name, "-p", "InvocationID,ActiveState,SubState"])
        result[name] = dict(line.split("=", 1) for line in fields.splitlines())
        assert result[name]["ActiveState"] == "active", "required existing service is not active: " + name
    return result


def byte_startup_log(started):
    # The switch timestamp also covers the old worker draining its queries.
    # Match the whole new invocation (supervisor and workers), not just MainPID.
    state = run(["systemctl", "show", "sub2api", "-p", "InvocationID,ActiveState,NRestarts"])
    fields = dict(line.split("=", 1) for line in state.splitlines())
    invocation = fields.get("InvocationID", "")
    assert re.fullmatch(r"[0-9a-f]{32}", invocation), "missing sub2api invocation ID"
    assert fields.get("ActiveState") == "active" and fields.get("NRestarts") == "0", \
        "sub2api inactive or restarted during deployment"
    log = run(["journalctl", "-u", "sub2api", "_SYSTEMD_INVOCATION_ID=" + invocation,
               "--since", "@" + started, "--no-pager", "-o", "cat"])
    assert "Server started on " in log or "is READY and serving" in log, "missing startup journal"
    return log


def artifact(work, manifest):
    version, commit = manifest["version"], manifest["commit"]
    archive_name = f"sub2api_{version}_linux_amd64.tar.gz"
    archive = work / archive_name
    binary = work / "sub2api"
    assert sha(archive) == manifest["archive_sha256"], "release archive digest mismatch"
    with tarfile.open(archive) as source:
        members = [m for m in source.getmembers() if m.name == "sub2api"]
        assert len(members) == 1 and members[0].isfile(), "invalid release binary member"
        assert shutil.disk_usage(work).free > DISK_RESERVE + members[0].size, "insufficient extraction space"
        with source.extractfile(members[0]) as inp, binary.open("xb") as output:
            shutil.copyfileobj(inp, output)
    assert sha(binary) == manifest["binary_sha256"], "unexpected binary"
    binary.chmod(0o755)
    output = run([str(binary), "--version"], merged=True)
    assert f"Sub2API {version} (commit: {commit}," in output, output
    return binary, sha(binary)


def status(url):
    try:
        with HTTP.open(url, timeout=6) as response:
            return response.status
    except urllib.error.HTTPError as exc:
        return exc.code
    except OSError:
        return 0


def healthy(port):
    deadline = time.monotonic() + HEALTH_WAIT_SECONDS
    while time.monotonic() < deadline:
        if status(f"http://127.0.0.1:{port}/health") == 200 and status(f"http://127.0.0.1:{port}/") == 200:
            return
        time.sleep(2)
    raise TimeoutError("Sub2API health/root did not become ready")


def backup(host, work, rollback_file):
    db_size = int(db(host, "SELECT pg_database_size(current_database());"))
    assert shutil.disk_usage(work).free > DISK_RESERVE + rollback_file.stat().st_size + db_size, \
        "insufficient backup space"
    saved = work / (rollback_file.name + ".before")
    with saved.open("xb") as target, rollback_file.open("rb") as src:
        shutil.copyfileobj(src, target)
    os.chmod(saved, rollback_file.stat().st_mode & 0o777)
    assert sha(saved) == sha(rollback_file)
    prefix = ["runuser", "-u", "postgres", "--"] if host == "byte" else ["docker", "exec", "sub2api-postgres"]
    user = "postgres" if host == "byte" else "sub2api"
    dump = work / "sub2api-before.dump"
    with dump.open("xb") as output:
        limit = (shutil.disk_usage(work).free - DISK_RESERVE) // 1024
        assert limit > 0
        subprocess.run(["bash", "-ec", 'ulimit -f "$1"; shift; exec "$@"', "backup", str(limit)] +
                       prefix + ["pg_dump", "-U", user, "-Fc", "--lock-wait-timeout=5s", "sub2api"],
                       stdout=output, check=True, timeout=1200)
    with dump.open("rb") as source:
        restore_prefix = prefix if host == "byte" else ["docker", "exec", "-i", "sub2api-postgres"]
        subprocess.run(restore_prefix + ["pg_restore", "-l"], stdin=source, stdout=subprocess.DEVNULL,
                       check=True, timeout=30)
    assert dump.stat().st_size > 0
    return saved


def rollout(host, work, manifest, old_sha):
    version, commit = manifest["version"], manifest["commit"]
    binary, binary_sha = artifact(work, manifest)
    if host == "lan":
        current = json.loads(run(["docker", "inspect", "sub2api"]))[0]
        old_image = current["Config"]["Image"]
        deploy = Path(current["Config"]["Labels"]["com.docker.compose.project.working_dir"])
        compose = deploy / "docker-compose.yml"
        image_name = "sub2api-local/klno:" + version
        assert old_image != image_name and deploy.is_absolute()
        assert run(["docker", "exec", "sub2api", "sha256sum", "/app/sub2api"]).split()[0] == old_sha
        compose_update(compose.read_text(), old_image, image_name)
        image_file = work / "image.tar"
        assert sha(image_file) == manifest["image_sha256"]
        docker_root = run(["docker", "info", "--format", "{{.DockerRootDir}}"])
        assert shutil.disk_usage(docker_root).free > DISK_RESERVE + 2 * image_file.stat().st_size
        run(["docker", "load", "-i", str(image_file)], timeout=600)
        image = json.loads(run(["docker", "image", "inspect", image_name]))[0]
        assert image["Id"] == manifest["image_id"]
        labels = image["Config"]["Labels"]
        assert labels["org.opencontainers.image.revision"] == commit
        assert labels["org.opencontainers.image.version"] == version
        actual = run(["docker", "run", "--rm", "--network", "none", "--entrypoint", "sha256sum", image["Id"], "/app/sub2api"])
        assert actual.split()[0] == binary_sha, "image and release binary differ"
        config = deploy / "data/config.yaml"
        port = 50013
    else:
        live = Path("/opt/sub2api/sub2api")
        assert sha(live) == old_sha, "live binary changed since approval"
        config = Path("/opt/sub2api/config.yaml")
        port = 8080

    before_migrations = migrations(host)
    pending = pending_migrations(before_migrations, manifest)
    before_containers, before_units = containers(host), units(host)
    config_sha = sha(config)
    baseline = {"migrations": before_migrations, "containers": before_containers, "units": before_units,
                "config_sha256": config_sha, "old_binary_sha256": old_sha}
    if host == "lan":
        baseline.update(old_image=old_image, old_image_id=current["Image"])
    (work / "before-metadata.json").write_text(json.dumps(baseline, indent=2) + "\n")
    rollback_file = backup(host, work, compose if host == "lan" else live)
    print(json.dumps({"phase": "backup_verified", "host": host}), flush=True)
    if host == "lan":
        print(run(["python3", "/root/wait-idle-klno7.py", "docker", "exec", "sub2api-redis", "env",
                   "-u", "REDISCLI_AUTH", "redis-cli"], timeout=930), flush=True)
    started = str(int(time.time()))
    print(json.dumps({"phase": "switch", "host": host, "version": version}), flush=True)
    if host == "lan":
        assert sha(compose) == sha(rollback_file), "compose changed since backup"
        assert run(["docker", "inspect", "-f", "{{.Id}}", "sub2api"]) == current["Id"]
        assert run(["docker", "image", "inspect", "-f", "{{.Id}}", image_name]) == image["Id"]
        run(["docker", "tag", current["Image"], "sub2api-local/rollback:before-" + version])
        atomic_write(compose, compose_update(compose.read_text(), old_image, image_name).encode())
        activate(host, port, compose, rollback_file, before_migrations, pending, binary_sha, current["Image"], old_image)
    else:
        assert sha(live) == old_sha, "binary changed since backup"
        assert shutil.disk_usage(live.parent).free > DISK_RESERVE + binary.stat().st_size
        stat = live.stat()
        temp = live.with_name("sub2api.next-" + version)
        with binary.open("rb") as source, temp.open("xb") as output:
            shutil.copyfileobj(source, output)
            output.flush()
            os.fsync(output.fileno())
        os.chmod(temp, stat.st_mode & 0o7777)
        os.chown(temp, stat.st_uid, stat.st_gid)
        assert sha(temp) == binary_sha
        os.replace(temp, live)
        activate(host, port, live, rollback_file, before_migrations, pending, binary_sha)

    (work / "activated").touch(exist_ok=False)
    after_migrations = migrations(host)
    assert after_migrations == {**before_migrations, **pending}, "unexpected migration inventory"
    assert sha(config) == config_sha, "application config changed"
    assert containers(host) == before_containers, "unrelated container identity changed"
    assert units(host) == before_units, "unrelated service invocation changed"
    if host == "lan":
        current = json.loads(run(["docker", "inspect", "sub2api"]))[0]
        assert current["Image"] == image["Id"]
        run(["docker", "exec", "sub2api-postgres", "pg_isready", "-U", "sub2api"])
        log = run(["docker", "logs", "sub2api"], timeout=30, merged=True)
    else:
        assert sha(live) == binary_sha
        run(["runuser", "-u", "postgres", "--", "pg_isready"])
        log = byte_startup_log(started)
    assert shutil.disk_usage(work).free > DISK_RESERVE
    startup_errors = sum(bool(re.search(r'(?i)(?:^panic:|\tERROR\t|"level"\s*:\s*"error")', line))
                         for line in log.splitlines())
    assert not startup_errors, "startup ERROR/panic recorded"
    return {
        "host": host, "version": version, "commit": commit, "binary_sha256": binary_sha,
        "archive_sha256": manifest["archive_sha256"], "health": 200, "root": 200, "anonymous_admin": 401,
        "migrations_before": len(before_migrations), "migrations_after": len(after_migrations),
        "new_migrations": sorted(pending), "old_checksums_unchanged": True,
        "config_unchanged": True, "other_services_unchanged": True, "startup_errors": startup_errors,
        "backups_created": True, "backup_dir": str(work), "rehearsal_performed": False,
    }


def execute(host, manifest_sha, old_sha, work):
    assert host in ("lan", "byte")
    assert re.fullmatch(r"[0-9a-f]{64}", old_sha)
    path = work / "manifest.json"
    assert sha(path) == manifest_sha
    manifest = json.loads(path.read_text())
    assert re.fullmatch(r"\d+\.\d+\.\d+-klno\.\d+", manifest["version"])
    assert re.fullmatch(r"[0-9a-f]{40}", manifest["commit"])
    assert sha(__file__) == manifest["deploy_sha256"]
    return rollout(host, work, manifest, old_sha)


def receipt(work, result):
    temp = work / "result.json.tmp"
    temp.write_text(json.dumps(result, indent=2) + "\n")
    os.replace(temp, work / "result.json")
    print(json.dumps(result), flush=True)


def main():
    if not __debug__:
        raise RuntimeError("deployment requires Python assertions")
    host, manifest_sha, old_sha = sys.argv[1:]
    assert host in ("lan", "byte")
    work = Path(__file__).resolve().parent
    os.umask(0o077)
    with (work / (host + ".started")).open("x") as output:
        output.write(time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()) + "\n")
    try:
        result = execute(host, manifest_sha, old_sha, work)
    except Exception as exc:
        result = {"host": host, "success": False, "error_type": type(exc).__name__, "error": str(exc)}
        if (work / "activated").exists():
            result["phase"] = "post-switch verification failed; new application not rolled back"
        elif (work / "restored").exists():
            result["phase"] = "previous application restored"
        receipt(work, result)
        raise
    result["success"] = True
    receipt(work, result)


if __name__ == "__main__":
    main()
