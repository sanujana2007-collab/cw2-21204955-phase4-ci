"""Local regression tests for the source projection and grounded output checks."""

import unittest
from pathlib import Path

from pydantic import ValidationError

from llm_inference import TOPIC_FIELDS, ProductSummary, build_context, read_cohort, validate_summary


class SummaryTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        source = Path(__file__).resolve().parents[1] / "data/raw/consumer_electronics_sales_data.csv"
        cls.records = read_cohort(source, "5875")
        cls.context, cls.evidence = build_context(cls.records, "5875")

    def valid_payload(self):
        return {
            "key_findings": [{
                "topic": topic,
                "summary": f"The {topic.replace('_', ' ')} finding covers the selected sample.",
                "evidence_fields": sorted(fields),
            } for topic, fields in TOPIC_FIELDS.items()],
            "evidence_fields": self.evidence.model_dump(),
            "recommended_action": {
                "action": "Compare the recorded intent with a broader sample.",
                "evidence_fields": ["record_count", "intent_positive_rate"],
            },
        }

    def test_cohort_is_anchor_plus_nine_distinct_peers(self):
        self.assertEqual(self.records[0]["ProductID"], "5875")
        self.assertEqual(len({row["ProductID"] for row in self.records}), 10)
        self.assertEqual({row["ProductBrand"] for row in self.records}, {"Samsung"})
        self.assertEqual({row["ProductCategory"] for row in self.records}, {"Smart Watches"})
        self.assertEqual(self.evidence.intent_positive_count, sum(row["PurchaseIntent"] for row in self.records))

    def test_valid_grounded_output(self):
        validate_summary(ProductSummary.model_validate(self.valid_payload()), self.evidence)

    def test_changed_aggregate_is_rejected(self):
        payload = self.valid_payload()
        payload["evidence_fields"]["price_min"] += 1
        with self.assertRaisesRegex(ValueError, "evidence differs"):
            validate_summary(ProductSummary.model_validate(payload), self.evidence)

    def test_unknown_action_reference_is_rejected(self):
        payload = self.valid_payload()
        payload["recommended_action"]["evidence_fields"] = ["review_text"]
        with self.assertRaisesRegex(ValueError, "known evidence fields"):
            validate_summary(ProductSummary.model_validate(payload), self.evidence)

    def test_unsupported_review_quote_is_rejected(self):
        payload = self.valid_payload()
        payload["key_findings"][1]["summary"] = "Someone said 'great battery life'."
        with self.assertRaisesRegex(ValueError, "quotation marks"):
            validate_summary(ProductSummary.model_validate(payload), self.evidence)

    def test_additional_json_field_is_rejected(self):
        payload = self.valid_payload()
        payload["new_field"] = "unrequested text"
        with self.assertRaises(ValidationError):
            ProductSummary.model_validate(payload)
