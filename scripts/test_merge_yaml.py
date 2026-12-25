"""Regression tests for the sample YAML merger."""

import datetime
import unittest

import merge_yaml
import yaml


class MergeYAMLTests(unittest.TestCase):
    def test_list_comments_from_config_are_preserved(self):
        source = "allow_networks:\n  - '0.0.0.0/0' # IPv4\n  - '::/0' # IPv6\n"
        merged, _ = merge_yaml.merge(
            ["allow_networks:\n", "  - old\n"],
            yaml.safe_load(source), merge_yaml.list_blocks(source),
        )
        self.assertEqual("".join(merged), source)

    def test_configured_list_replaces_commented_example(self):
        source = "rtc_foci:\n  - type: livekit\n    url: https://example.org\n"
        sample = ["rtc_foci:\n", "#  - type: livekit\n", "#    url: https://sample.org\n", "\n", "# Next setting\n", "next: true\n"]
        merged, _ = merge_yaml.merge(sample, yaml.safe_load(source), merge_yaml.list_blocks(source))
        self.assertEqual("".join(merged), source + "\n# Next setting\nnext: true\n")

    def test_list_does_not_capture_following_section(self):
        source = "section:\n  values:\n    - name: one\n      url: example\n\n  # Following setting\n  next: true\n"
        blocks = merge_yaml.list_blocks(source)
        self.assertEqual("".join(blocks[("section", "values")]), "    - name: one\n      url: example\n")

    def test_empty_mapping_replaces_sample_section(self):
        merged, _ = merge_yaml.merge(
            ["global:\n", "  a: 1\n", "  b: 2\n"], {"global": {}}
        )
        self.assertEqual(merged, ["global: {}\n"])

    def test_indentationless_list_is_replaced(self):
        merged, _ = merge_yaml.merge(
            ["values:\n", "- old\n", "next: true\n"], {"values": ["new"]}
        )
        self.assertEqual("".join(merged), 'values:\n  - new\nnext: true\n')

    def test_replaced_key_keeps_sample_comment(self):
        merged, _ = merge_yaml.merge(["enabled: true # keep this note\n"], {"enabled": False})
        self.assertEqual(merged, ["enabled: false # keep this note\n"])

    def test_hash_inside_quoted_scalar_is_not_a_comment(self):
        merged, _ = merge_yaml.merge(
            ['value: "before # literal"\n'], {"value": "after"}
        )
        self.assertEqual(merged, ['value: "after"\n'])

    def test_date_scalar_is_serialized_as_string(self):
        self.assertEqual(
            merge_yaml.scalar(datetime.date(2026, 11, 15)), '"2026-11-15"'
        )


if __name__ == "__main__":
    unittest.main()
