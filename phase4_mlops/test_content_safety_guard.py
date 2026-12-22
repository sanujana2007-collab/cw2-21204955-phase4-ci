"""Verify decision thresholds and both guardrail boundaries without a cloud call."""

import unittest
from types import SimpleNamespace
from unittest.mock import Mock

from azure.core.exceptions import ServiceRequestError

from content_safety_guard import BLOCK_AT, ContentBlocked, ContentSafetyGuard


def response(**changes):
    values = {category: 0 for category in BLOCK_AT}
    values.update(changes)
    return SimpleNamespace(categories_analysis=[SimpleNamespace(category=k, severity=v) for k, v in values.items()])


class GuardTests(unittest.TestCase):
    def setUp(self):
        self.client = Mock()
        self.guard = ContentSafetyGuard(self.client)
        self.generator = Mock(return_value="A factual draft.")

    def test_all_zero_scores_allow_input_and_output(self):
        self.client.analyze_text.side_effect = [response(), response()]
        result = self.guard.generate("Summarize the record.", self.generator)
        self.assertEqual(result.text, "A factual draft.")
        self.assertTrue(result.input_decision.allowed and result.output_decision.allowed)
        self.generator.assert_called_once_with("Summarize the record.")
        self.assertEqual(self.client.analyze_text.call_count, 2)

    def test_inclusive_threshold_for_every_category(self):
        for category, threshold in BLOCK_AT.items():
            with self.subTest(category=category):
                self.client.analyze_text.return_value = response(**{category: threshold})
                decision = self.guard.screen("A synthetic fixture.")
                self.assertFalse(decision.allowed)
                self.assertEqual(decision.flagged_categories, (category,))

    def test_blocked_input_never_reaches_generation(self):
        self.client.analyze_text.return_value = response(Hate=4)
        with self.assertRaises(ContentBlocked) as caught:
            self.guard.generate("A synthetic blocked input.", self.generator)
        self.assertEqual(caught.exception.stage, "input")
        self.generator.assert_not_called()

    def test_blocked_output_is_withheld(self):
        self.client.analyze_text.side_effect = [response(), response(Violence=2)]
        with self.assertRaises(ContentBlocked) as caught:
            self.guard.generate("A benign prompt.", self.generator)
        self.assertEqual(caught.exception.stage, "output")
        self.assertEqual(caught.exception.decision.flagged_categories, ("Violence",))
        self.generator.assert_called_once()

    def test_missing_category_fails_closed_before_generation(self):
        self.client.analyze_text.return_value = SimpleNamespace(categories_analysis=[])
        with self.assertRaisesRegex(ValueError, "one score for each category"):
            self.guard.generate("A benign prompt.", self.generator)
        self.generator.assert_not_called()

    def test_invalid_severity_is_rejected(self):
        self.client.analyze_text.return_value = response(Sexual=3)
        with self.assertRaisesRegex(ValueError, "invalid severity"):
            self.guard.screen("A benign prompt.")

    def test_azure_failure_withholds_an_unscreened_output(self):
        self.client.analyze_text.side_effect = [response(), ServiceRequestError("Unavailable")]
        with self.assertRaises(ServiceRequestError):
            self.guard.generate("A benign prompt.", self.generator)
        self.generator.assert_called_once()
