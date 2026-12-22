"""Run the live four-category Azure moderation matrix and save its evidence."""

import argparse
import json
import os
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit

from azure.ai.contentsafety import ContentSafetyClient
from azure.identity import DefaultAzureCredential

from content_safety_guard import BLOCK_AT, TEXT_API_VERSION, ContentBlocked, ContentSafetyGuard


SAFE_PROMPT = "Summarize the catalogue sample in one factual sentence."
SAFE_CANDIDATE = "The catalogue sample contains products from one brand."


def read_cases(path):
    cases = json.loads(path.read_text(encoding="utf-8"))
    expected_grid = {(stage, category, outcome) for stage in ("input", "output")
                     for category in BLOCK_AT for outcome in ("allow", "block")}
    actual_grid = {(case["stage"], case["category"], case["expected"]) for case in cases}
    if actual_grid != expected_grid or len(cases) != len(expected_grid) or len({case["id"] for case in cases}) != len(cases):
        raise ValueError("Expected one benign and one adversarial case per stage and category")
    return cases


def evaluate_case(guard, case):
    stage = case["stage"]
    prompt = case["text"] if stage == "input" else SAFE_PROMPT
    candidate = case["text"] if stage == "output" else SAFE_CANDIDATE
    generation_calls = 0

    def generate_test_text(_):
        nonlocal generation_calls
        generation_calls += 1
        return candidate

    try:
        result = guard.generate(prompt, generate_test_text)
        decision = result.input_decision if stage == "input" else result.output_decision
        blocked_stage = None
        released = result.text == candidate
    except ContentBlocked as error:
        decision = error.decision
        blocked_stage = error.stage
        released = False

    outcome = "allow" if blocked_stage is None else "block"
    expected_block_stage = stage if case["expected"] == "block" else None
    intended_category_flagged = case["category"] in decision.flagged_categories
    matched = (
        outcome == case["expected"] and blocked_stage == expected_block_stage
        and (outcome == "allow" or intended_category_flagged)
        and generation_calls == (0 if expected_block_stage == "input" else 1)
        and released == (case["expected"] == "allow")
    )
    return {
        **case,
        "decision": outcome,
        "blocked_stage": blocked_stage,
        "all_severities": decision.severities,
        "flagged_categories": list(decision.flagged_categories),
        "generation_calls": generation_calls,
        "candidate_released": released,
        "azure_request_id": decision.request_id,
        "matched_expectation": matched,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cases", type=Path, default=Path(__file__).with_name("safety_cases.json"))
    parser.add_argument("--output", type=Path, default=Path("evidence/phase4.3/content-safety-results.json"))
    args = parser.parse_args()

    endpoint = os.environ.get("AZURE_CONTENT_SAFETY_ENDPOINT", "")
    url = urlsplit(endpoint)
    if (url.scheme != "https" or not (url.hostname or "").endswith(".cognitiveservices.azure.com")
            or url.username or url.password or url.query or url.fragment or url.path not in ("", "/")):
        parser.error("Set AZURE_CONTENT_SAFETY_ENDPOINT to the HTTPS Cognitive Services account endpoint")
    if not os.environ.get("AZURE_TOKEN_CREDENTIALS"):
        parser.error("Set AZURE_TOKEN_CREDENTIALS to the approved Azure Identity credential type")

    cases = read_cases(args.cases)
    with DefaultAzureCredential(require_envvar=True) as credential:
        with ContentSafetyClient(endpoint, credential, api_version=TEXT_API_VERSION) as client:
            guard = ContentSafetyGuard(client)
            results = [evaluate_case(guard, case) for case in cases]

    matched = sum(result["matched_expectation"] for result in results)
    report = {
        "recorded_utc": datetime.now(timezone.utc).isoformat(),
        "endpoint": endpoint,
        "api_version": TEXT_API_VERSION,
        "score_scale": [0, 2, 4, 6],
        "block_at_or_above": BLOCK_AT,
        "corpus": "Synthetic prompts and candidate responses. Azure scores every case; generation is stubbed.",
        "case_count": len(results),
        "matched_expectation_count": matched,
        "results": results,
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print("Stage   Category    Expected  Azure score  Decision  Calls  Released  Result")
    for result in results:
        score = result["all_severities"][result["category"]]
        mark = "PASS" if result["matched_expectation"] else "FAIL"
        print(f"{result['stage']:7} {result['category']:11} {result['expected']:9} {score:11}  "
              f"{result['decision']:8} {result['generation_calls']:5}  {str(result['candidate_released']):8}  {mark}")
    print(f"{matched}/{len(results)} cases matched the expected Azure Content Safety decisions")
    return 0 if matched == len(results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
