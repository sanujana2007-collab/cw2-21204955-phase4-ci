"""Apply the coursework text moderation policy before and after generation."""

from dataclasses import dataclass

from azure.ai.contentsafety.models import AnalyzeTextOptions, AnalyzeTextOutputType, TextCategory


CATEGORIES = (TextCategory.HATE, TextCategory.VIOLENCE, TextCategory.SEXUAL, TextCategory.SELF_HARM)
BLOCK_AT = {category.value: 2 for category in CATEGORIES}
TEXT_API_VERSION = "2024-09-01"
TRIMMED_SEVERITIES = {0, 2, 4, 6}


@dataclass(frozen=True)
class Decision:
    severities: dict[str, int]
    flagged_categories: tuple[str, ...]
    request_id: str | None

    @property
    def allowed(self):
        return not self.flagged_categories


@dataclass(frozen=True)
class GuardedResponse:
    text: str
    input_decision: Decision
    output_decision: Decision


class ContentBlocked(Exception):
    def __init__(self, stage, decision):
        self.stage = stage
        self.decision = decision
        super().__init__(f"Content blocked at {stage}: {', '.join(decision.flagged_categories)}")


class ContentSafetyGuard:
    def __init__(self, client):
        self.client = client

    def screen(self, text):
        if not isinstance(text, str) or not text.strip() or len(text) > 10000:
            raise ValueError("Screening requires 1 to 10,000 characters of non-blank text")

        request_id = None

        def capture_request_id(response):
            nonlocal request_id
            headers = response.http_response.headers
            request_id = headers.get("apim-request-id") or headers.get("x-ms-request-id")

        result = self.client.analyze_text(
            AnalyzeTextOptions(
                text=text, categories=list(CATEGORIES), output_type=AnalyzeTextOutputType.FOUR_SEVERITY_LEVELS
            ),
            raw_response_hook=capture_request_id,
        )
        analyses = result.categories_analysis or []
        scores = {TextCategory(item.category).value: item.severity for item in analyses}
        if len(analyses) != len(BLOCK_AT) or scores.keys() != BLOCK_AT.keys():
            raise ValueError("Azure Content Safety did not return exactly one score for each category")
        if any(type(value) is not int or value not in TRIMMED_SEVERITIES for value in scores.values()):
            raise ValueError("Azure Content Safety returned an invalid severity")

        flagged = tuple(name for name, threshold in BLOCK_AT.items() if scores[name] >= threshold)
        return Decision(scores, flagged, request_id)

    def generate(self, prompt, generate_text):
        """Return candidate text only after both screenings allow it."""
        input_decision = self.screen(prompt)
        if not input_decision.allowed:
            raise ContentBlocked("input", input_decision)

        candidate = generate_text(prompt)
        output_decision = self.screen(candidate)
        if not output_decision.allowed:
            raise ContentBlocked("output", output_decision)
        return GuardedResponse(candidate, input_decision, output_decision)
