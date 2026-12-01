import json
import unittest

from arete import send_github, send_jira


class OutboxPayloadListTests(unittest.TestCase):
    def test_label_fields_reject_scalars_and_strings(self):
        for raw in ('{"add": 1}', '{"add": "agent"}', '{"remove": {"name": "agent"}}', '{"add": true}'):
            with self.subTest(raw=raw):
                with self.assertRaises(ValueError):
                    send_github.parse_label_payload(raw)
                with self.assertRaises(ValueError):
                    send_jira.parse_label_payload(raw)

    def test_label_lists_still_parse(self):
        raw = json.dumps({"add": ["agent", ""], "remove": ["no-agent"], "family": "state"})
        expected = {"add": ["agent"], "remove": ["no-agent"], "family": "state"}
        self.assertEqual(send_github.parse_label_payload(raw), expected)
        self.assertEqual(send_jira.parse_label_payload(raw), expected)
        self.assertEqual(send_github.parse_label_payload("{}"), {"add": [], "remove": [], "family": ""})

    def test_jira_issue_labels_reject_a_string(self):
        with self.assertRaises(ValueError):
            send_jira.parse_issue_payload(json.dumps({"title": "Fix login", "labels": "bug"}))
        parsed = send_jira.parse_issue_payload(json.dumps({"title": "Fix login", "labels": ["bug", ""]}))
        self.assertEqual(parsed["labels"], ["bug"])
