"""Regression tests for the sample YAML merger."""

import datetime
import unittest

import merge_yaml
import yaml


class MergeYAMLTests(unittest.TestCase):
    def test_list_source_boundaries_and_aliases(self):
        cases = [
            ("base: &base hello\nvalues:\n  - *base\n", ["values:\n", "  - old\n"]),
            ("values: &items\n  - one\n", ["values:\n", "  - old\n"]),
            ("values:\n- one\nnext: value\n", ["values:\n", "- old\n", "next: old\n"]),
            ("values:\n  - one", ["values:\n", "  - old\n", "next: true\n"]),
            ("values:\n  - one\n\n  - two\n", ["values:\n", "  - old\n"]),
            ("values:\n  - |+\n    hello\n    # literal\n\n\nnext: true\n", ["values:\n", "  - old\n", "next: false\n"]),
        ]
        for source, sample in cases:
            with self.subTest(source=source):
                user = yaml.safe_load(source)
                merged, _ = merge_yaml.merge(sample, user, merge_yaml.list_blocks(source))
                self.assertEqual(yaml.safe_load("".join(merged))["values"], user["values"])

    def test_list_items_with_declared_tags(self):
        directive = "%TAG !e! tag:yaml.org,2002:\n---\n"
        for items in (
            "  - !e!str 5\n",
            "  - name: x\n    ids:\n      - !e!str 5\n",
            "  - - 1\n    - !e!str 5\n",
            "  - {id: !e!str 5}\n",
        ):
            with self.subTest(items=items):
                source = directive + "values:\n" + items
                user = yaml.safe_load(source)
                merged, _ = merge_yaml.merge(
                    ["values:\n", "  - old\n"], user, merge_yaml.list_blocks(source)
                )
                self.assertEqual(yaml.safe_load("".join(merged)), user)

    def test_multiline_quoted_list_items(self):
        for quote in ('"', "'"):
            source = f"values:\n  - {quote}first\n  continuation{quote}\nnext: true\n"
            with self.subTest(quote=quote):
                user = yaml.safe_load(source)
                merged, _ = merge_yaml.merge(
                    ["values:\n", "  - old\n", "next: false\n"],
                    user, merge_yaml.list_blocks(source),
                )
                self.assertEqual(yaml.safe_load("".join(merged)), user)

    def test_multiline_flow_list_items(self):
        for item in ("[first,\n  second]", "{first: one,\n  second: two}"):
            source = f"values:\n  - {item}\nnext: true\n"
            with self.subTest(item=item):
                user = yaml.safe_load(source)
                merged, _ = merge_yaml.merge(
                    ["values:\n", "  - old\n", "next: false\n"],
                    user, merge_yaml.list_blocks(source),
                )
                self.assertEqual(yaml.safe_load("".join(merged)), user)

    def test_whitespace_only_scalar_lines_keep_content_and_terminators(self):
        cases = [
            "values:\n  - |\n    first\n      \n    last\n",
            "values:\r\n  - |\r\n    first\r\n      \r\n    last\r\n",
        ]
        for source in cases:
            with self.subTest(source=source):
                user = yaml.safe_load(source)
                merged, _ = merge_yaml.merge(
                    ["values:\n", "  - old\n"],
                    user,
                    merge_yaml.list_blocks(source),
                )
                self.assertEqual(yaml.safe_load("".join(merged))["values"], user["values"])
                if "\r\n" in source:
                    for line in merged[1:]:
                        self.assertTrue(line.endswith("\r\n"), repr(line))
                else:
                    self.assertEqual("".join(merged), source)

    def test_less_indented_comment_in_list_keeps_its_text(self):
        source = "values:\n    - one\n# - example\n    - two\n"
        self.assertEqual(
            merge_yaml.list_blocks(source)[("values",)],
            ["    - one\n", "# - example\n", "    - two\n"],
        )
        merged, _ = merge_yaml.merge(
            ["values:\n", "  - old\n"],
            yaml.safe_load(source),
            merge_yaml.list_blocks(source),
        )
        self.assertEqual(
            "".join(merged),
            "values:\n  - one\n  # - example\n  - two\n",
        )
        self.assertEqual(yaml.safe_load("".join(merged))["values"], ["one", "two"])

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

    def test_less_indented_comment_in_list_stays_a_comment(self):
        source = "values:\n    - first\n  # - commented example\n    - second\n"
        user = yaml.safe_load(source)
        merged, _ = merge_yaml.merge(
            ["values:\n", "  - old\n"], user, merge_yaml.list_blocks(source)
        )
        self.assertEqual(yaml.safe_load("".join(merged))["values"], user["values"])
        self.assertIn("# - commented example", "".join(merged))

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
