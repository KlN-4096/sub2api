"""No network: exercise the stable-tag and change detection gates."""
import unittest
from unittest.mock import patch

import codex_protocol as protocol


def ref(tag, commit):
    return f"{commit}\trefs/tags/{tag}\n"


class CodexProtocolTests(unittest.TestCase):
    def setUp(self):
        self.refs = (ref(protocol.BASELINE + "^{}", protocol.BASE_COMMIT)
                     + ref(protocol.BASELINE, "a" * 40)
                     + ref("rust-v0.0.2508241142", "f" * 40)
                     + ref("rust-v99.0.0-alpha.1", "f" * 40))

    def test_annotated_stable_not_prerelease(self):
        with patch.object(protocol, "git", return_value=self.refs), patch.object(protocol, "compare") as diff:
            protocol.check()
            diff.assert_not_called()

    def test_local_drift_blocks_build_even_with_no_new_tag(self):
        for path, name, old, new in (
            ("GO_TABLES", "codexResponsesFieldOrder", '"model", "stream"', '"stream", "model"'),
            ("GO_TABLES", "codexWSCreateFieldOrder", '"previous_response_id",', ''),
            ("PROBE", "RESPONSES_ORDER", '"prompt_cache_options",', ''),
            ("PROBE", "WS_CREATE_ORDER", '"generate",', '"tool_results", "generate",'),
        ):
            source = getattr(protocol, path).read_text(encoding="utf-8")
            start = source.index(name + " =")
            modified = source[:start] + source[start:].replace(old, new, 1)
            self.assertNotEqual(source, modified)
            with self.subTest(name=name), patch.object(protocol, path) as file, \
                    patch.object(protocol, "git", return_value=self.refs) as git, \
                    self.assertRaisesRegex(RuntimeError, name):
                file.read_text.return_value = modified
                protocol.check()
            git.assert_not_called()

    def test_bumping_tag_requires_reviewing_field_order(self):
        with patch.object(protocol, "BASELINE", "rust-v1.0.0"), self.assertRaisesRegex(RuntimeError, "ORDER_BASELINE"):
            protocol.check_local_orders()

    def test_missing_or_moved_baseline(self):
        for refs in ("", ref(protocol.BASELINE, "b" * 40)):
            with patch.object(protocol, "git", return_value=refs), self.assertRaisesRegex(RuntimeError, "baseline"):
                protocol.check()

    def test_newer_stable_compares_only_reviewed_sources(self):
        self.assertIn("codex-rs/protocol/src/turn_input.rs", protocol.SOURCES)
        self.assertIn("codex-rs/core/src/turn_metadata/sampling_lineage.rs", protocol.SOURCES)
        refs = self.refs + ref("rust-v1.9.0", "b" * 40) + ref("rust-v1.10.0", "c" * 40)
        replies = [refs, "", "", protocol.BASE_COMMIT, "c" * 40, ""]
        with patch.object(protocol, "git", side_effect=replies) as git:
            protocol.check()
            self.assertEqual(git.call_args.args, ("diff", "--no-renames", "--name-status",
                             protocol.BASE_COMMIT, "c" * 40, "--", *protocol.SOURCES))

    def test_changed_or_deleted_file_blocks_build(self):
        refs = self.refs + ref("rust-v1.0.0", "d" * 40)
        with patch.object(protocol, "git", return_value=refs), \
                patch.object(protocol, "compare", return_value="D\tcodex-rs/core/src/client.rs"), \
                self.assertRaisesRegex(RuntimeError, "client.rs"):
            protocol.check()

    def test_tag_move_during_fetch_is_not_a_clean_comparison(self):
        replies = ["", "", protocol.BASE_COMMIT, "e" * 40]
        with patch.object(protocol, "git", side_effect=replies), self.assertRaisesRegex(RuntimeError, "changed"):
            protocol.compare("rust-v1.0.0", "c" * 40)
