"""Offline tests: no Docker, credentials, GitHub or SSH required."""
import hashlib
import io
import json
from pathlib import Path
import tarfile
import tempfile
import unittest
from unittest.mock import patch
import zipfile

import deploy
import local


class ReleaseTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.out = Path(temp.name)
        self.commit = "a" * 40
        self.version = "1.2.3-klno.1"
        self.tag = "v" + self.version
        self.ref = "refs/tags/" + self.tag
        self.archive = local.archive_name(self.version)
        self.m = dict(commit=self.commit, version=self.version, binary_sha256="b" * 64)
        for name, key in ((self.archive, "archive"), ("deploy.py", "deploy"), ("image.tar", "image")):
            (self.out / name).write_bytes(name.encode())
            self.m[key + "_sha256"] = deploy.sha(self.out / name)
        self.names = local.release_archives(self.version)
        for name in self.names:
            (self.out / name).write_bytes(name.encode())
        self.m["archives"] = {name: deploy.sha(self.out / name) for name in self.names}
        (self.out / "checksums.txt").write_bytes(local.checksums(self.m["archives"]).encode())
        (self.out / "manifest.json").write_text(json.dumps(self.m))
        self.draft = dict(id=12, tag_name=self.tag, target_commitish=self.commit, body="notes", draft=True,
                          prerelease=False, assets=[], html_url="offline")

    def git(self, *args):
        if args[0] == "tag":
            return self.tag
        if args[0] == "cat-file":
            return "tag"
        if args[0] == "rev-parse":
            return self.commit
        if args[0] == "for-each-ref":
            return f"Sub2API {self.tag}\n\nnotes"
        if args[0] == "remote":
            return "https://github.com/" + local.REPO
        self.assertEqual(args[0], "ls-remote")
        return self.commit + "\t" + args[-1]

    def api(self, path, method="GET", data=None, upload=False):
        if not path:
            return {"permissions": {"push": True}}
        if path.startswith("releases?"):
            return [self.draft]
        if upload:
            asset = dict(name=path.split("=")[1], digest="sha256:" + hashlib.sha256(data).hexdigest(),
                         state="uploaded")
            self.draft["assets"].append(asset)
            return asset
        if method == "PATCH":
            self.draft.update(data)
        return self.draft

    def publish(self):
        with patch.object(local, "github", return_value=self.api), patch.object(local, "git", self.git), \
                patch.object(local, "run", side_effect=AssertionError("unexpected push")):
            local.publish(self.out, self.m, "notes", "c" * 40)

    def test_resume_partial_draft_then_verify_published(self):
        self.api("assets?name=" + self.archive, data=(self.out / self.archive).read_bytes(), upload=True)
        self.publish()
        self.publish()
        self.assertFalse(self.draft["draft"])
        self.assertEqual([a["name"] for a in self.draft["assets"]], self.names + ["checksums.txt"])
        self.assertEqual(len(self.names), 5)
        self.assertEqual(len((self.out / "checksums.txt").read_text().splitlines()), 5)

    def test_non_deployment_asset_also_verified(self):
        self.publish()
        self.draft["assets"][4]["digest"] = "sha256:" + "0" * 64
        with self.assertRaisesRegex(RuntimeError, "published checksum mismatch"):
            self.publish()
        (self.out / self.names[-1]).write_bytes(b"changed")
        with self.assertRaisesRegex(RuntimeError, "wrong checksum"):
            local.validate(self.out, self.commit, self.version)

    def test_mcp_is_checked_against_commit_and_published_but_not_deployed(self):
        bundle = self.out / "sub2-mcp-2.0.0-windows-x64.zip"
        snapshot = self.out / "source.tar"
        code = b'VERSION = "2.0.0"\n'
        with tarfile.open(snapshot, "w") as src:
            info = tarfile.TarInfo("tools/sub2-mcp/sub2_mcp.py")
            info.size = len(code)
            src.addfile(info, io.BytesIO(code))
        for body in (code + b"# changed\n", code):
            with zipfile.ZipFile(bundle, "w") as package:
                package.writestr("sub2-mcp/src/sub2_mcp.py", body)
                package.writestr("sub2-mcp/sub2-mcp.exe", b"mock")
            if body != code:
                with self.assertRaisesRegex(RuntimeError, "source mismatch"):
                    local.check_mcp(bundle, snapshot)
        local.check_mcp(bundle, snapshot)
        self.m["mcp"] = bundle.name
        self.m["archives"][bundle.name] = deploy.sha(bundle)
        (self.out / "checksums.txt").write_bytes(local.checksums(self.m["archives"]).encode())
        (self.out / "manifest.json").write_text(json.dumps(self.m))
        with patch.object(local.subprocess, "check_output", return_value=b"deploy.py"):
            local.validate(self.out, self.commit, self.version)
        self.publish()
        self.assertEqual([a["name"] for a in self.draft["assets"]], self.names + [bundle.name, "checksums.txt"])
        self.assertIn(bundle.name, (self.out / "checksums.txt").read_text())
        self.check_deployment_files()
        self.draft["assets"][-2]["digest"] = "sha256:" + "0" * 64
        with self.assertRaisesRegex(RuntimeError, "published checksum mismatch"):
            self.publish()
        bundle.write_bytes(b"changed")
        with self.assertRaisesRegex(RuntimeError, "wrong checksum"):
            local.validate(self.out, self.commit, self.version)

    def test_conflicting_draft_never_published(self):
        self.api("assets?name=" + self.archive, data=b"unrelated", upload=True)
        with self.assertRaisesRegex(RuntimeError, "asset mismatch"):
            self.publish()
        self.assertTrue(self.draft["draft"])

    def test_wrong_remote_tag(self):
        with patch.object(local, "git", side_effect=[f"{self.commit}\t{local.BRANCH}", "wrong"]):
            with self.assertRaisesRegex(RuntimeError, "wrong remote tag"):
                local.check_refs(self.commit, self.ref)

    def test_atomic_push_uses_exact_lease(self):
        old = "c" * 40
        def git(*args):
            if args[0] == "tag" or (args[-1] == self.ref and not run.called):
                return ""
            if args[-1] == local.BRANCH and not run.called:
                return old + "\t" + local.BRANCH
            return self.git(*args)

        with patch.object(local, "github", return_value=self.api), patch.object(local, "git", git), \
                patch.object(local, "run") as run:
            local.publish(self.out, self.m, "notes", old)
            run.assert_called_with("git", "push", "--atomic", f"--force-with-lease={local.BRANCH}:{old}",
                                   "origin", f"{self.commit}:{local.BRANCH}", f"{self.ref}:{self.ref}")

    def test_wrong_archive_rejected_before_deploy(self):
        (self.out / self.archive).write_bytes(b"changed")
        with self.assertRaisesRegex(RuntimeError, "wrong checksum"):
            local.validate(self.out, self.commit, self.version)

    def test_build_failure_stops_publication(self):
        with patch.object(local, "ROOT", self.out), patch.object(local, "source", return_value=(self.commit, self.version)), \
                patch.object(local.codex_protocol, "check"), \
                patch.object(local, "build", side_effect=RuntimeError("CI failed")), patch.object(local, "publish") as publish, \
                patch("sys.argv", ["local", "--publish", "--notes", "notes", "--lease", self.commit]):
            with self.assertRaisesRegex(RuntimeError, "CI failed"):
                local.main()
            publish.assert_not_called()

    def test_protocol_drift_stops_build_and_reused_publication(self):
        for reuse in ([], ["--reuse", str(self.out)]):
            with patch.object(local, "source", return_value=(self.commit, self.version)), \
                    patch.object(local.codex_protocol, "check", side_effect=RuntimeError("drift")), \
                    patch.object(local, "build") as build, patch.object(local, "publish") as publish, \
                    patch("sys.argv", ["local", "--publish", "--notes", "notes", "--lease", self.commit, *reuse]):
                with self.assertRaisesRegex(RuntimeError, "drift"):
                    local.main()
                build.assert_not_called()
                publish.assert_not_called()

    def test_failed_first_host_stops_second(self):
        with patch.object(local, "ssh", side_effect=["resume", "", '{"success":false}']) as ssh, \
                patch.object(local, "run") as run:
            with self.assertRaisesRegex(RuntimeError, "dispatch.log"):
                local.deploy(self.out, self.m, "e" * 64, local.HOSTS)
            self.assertEqual({c.args[0] for c in ssh.call_args_list}, {local.HOSTS["lan"]})
            run.assert_not_called()

    def test_same_release_both_hosts_image_only_on_lan(self):
        self.check_deployment_files()

    def test_line_host_uses_same_ssh_config_for_transfer_and_dispatch(self):
        config = self.out / "ssh_config.local"
        alias = "solidvps-la"
        stage = f"/root/release-{self.version}-{self.commit[:9]}.stage.12345678"
        result = json.dumps(dict(self.m, host="byte", success=True))
        with patch.object(local, "LINE_SSH_CONFIG", config), patch.object(local, "run") as run, \
                patch.object(local.subprocess, "check_output", side_effect=[stage, "", "", result]) as ssh:
            self.assertEqual(local.ssh_options(alias), local.SSH)
            config.touch()
            self.assertEqual(local.ssh_options(local.HOSTS["lan"]), local.SSH)
            local.deploy(self.out, self.m, "e" * 64, ["byte"])
            options = [*local.SSH, "-F", str(config)]
            self.assertIn("StrictHostKeyChecking=yes", options)
            for call in ssh.call_args_list:
                self.assertEqual(call.args[0][:-1], ["ssh", *options, alias])
            run.assert_called_once()
            self.assertEqual(list(run.call_args.args[:1 + len(options)]), ["scp", *options])
            self.assertEqual(run.call_args.args[-1], alias + ":" + stage + "/")

    def test_only_systemd_host_can_lack_docker(self):
        with patch.object(deploy.shutil, "which", return_value=None) as which, \
                patch.object(deploy, "run", side_effect=RuntimeError("docker failed")) as run:
            self.assertIsNone(deploy.containers("byte"))
            run.assert_not_called()
            with self.assertRaisesRegex(RuntimeError, "docker failed"):
                deploy.containers("lan")
            which.return_value = "/usr/bin/docker"
            with self.assertRaisesRegex(RuntimeError, "docker failed"):
                deploy.containers("byte")

    def check_deployment_files(self):
        stage = f"/root/release-{self.version}-{self.commit[:9]}.stage.12345678"
        responses = []
        for host in local.HOSTS:
            responses.extend([stage, "", "", json.dumps(dict(self.m, host=host, success=True))])
        with patch.object(local, "ssh", side_effect=responses), patch.object(local, "run") as run:
            local.deploy(self.out, self.m, "e" * 64, local.HOSTS)
            lan, byte = [c.args for c in run.call_args_list]
            for args in (lan, byte):
                self.assertIn(str(self.out / self.archive), args)
            if "mcp" in self.m:
                self.assertNotIn(str(self.out / self.m["mcp"]), args)
            self.assertIn(str(self.out / "image.tar"), lan)
            self.assertNotIn(str(self.out / "image.tar"), byte)

    def test_migration_compatibility_is_per_file_and_both_hashes(self):
        before = {"old": "1", "legacy": "x"}
        manifest = {"migrations": {"old": "2", "new": "3"}, "compatibility": {"old": ["1", "2"]}}
        self.assertEqual(deploy.pending_migrations(before, manifest), {"new": "3"})
        for invalid in (["1"], ["2"]):
            manifest["compatibility"]["old"] = invalid
            with self.assertRaises(AssertionError):
                deploy.pending_migrations(before, manifest)

    def test_restart_failure_only_restores_without_migration_risk(self):
        live = self.out / "live"
        live.write_bytes(b"new")
        saved = self.out / "before"
        saved.write_bytes(b"old")
        for pending in ({}, {"new": "3"}):
            with patch.object(deploy, "run", side_effect=[TimeoutError(), ""]), \
                    patch.object(deploy, "healthy"), patch.object(deploy, "migrations", return_value={}), \
                    patch.object(deploy, "atomic_write") as restore:
                with self.assertRaises(TimeoutError):
                    deploy.activate("byte", 8080, live, saved, {}, pending, "sha")
                self.assertEqual(restore.called, not pending)

    def test_byte_startup_excludes_old_worker_but_keeps_new_worker_errors(self):
        invocation = "a" * 32
        current = "INFO\tServer started on 127.0.0.1:8080\nworker\tERROR\tnew failure"

        def read(args):
            if args[0] == "systemctl":
                return f"ActiveState=active\nNRestarts=0\nInvocationID={invocation}"
            self.assertIn("@123", args)
            if "_SYSTEMD_INVOCATION_ID=" + invocation not in args:
                return "old\tERROR\tcanceling statement due to user request\n" + current
            return current

        with patch.object(deploy, "run", side_effect=read):
            self.assertEqual(deploy.byte_startup_log("123"), current)

    def test_byte_startup_rejects_missing_evidence_or_automatic_restart(self):
        for invocation, restarts in (("", 0), ("a" * 32, 1), ("b" * 32, 0)):
            state = f"ActiveState=active\nInvocationID={invocation}\nNRestarts={restarts}"
            with self.subTest(invocation=invocation), patch.object(deploy, "run", side_effect=[state, "-- No entries --"]):
                with self.assertRaises(AssertionError):
                    deploy.byte_startup_log("123")

    def test_compose_only_one_match(self):
        text = "    image: old\n    image: db\n"
        self.assertEqual(deploy.compose_update(text, "old", "new"), "    image: new\n    image: db\n")
        with self.assertRaises(AssertionError):
            deploy.compose_update(text * 2, "old", "new")
