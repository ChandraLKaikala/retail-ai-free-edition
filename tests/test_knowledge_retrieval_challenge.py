"""Fixed offline comparative scenarios for procedural guide retrieval."""

from pathlib import Path
import re
import runpy

ROOT = Path(__file__).resolve().parents[1] / "RetailAI_EndToEnd_Lakehouse"
guides = runpy.run_path(str(ROOT / "retail_knowledge_guides.py"))
BASELINE = {
    "DEMO-RETURNS": r"\b(?:return|returns|refund|refunds|damaged goods)\b",
    "DEMO-SHIPPING": r"\b(?:shipment delays?|shipping delays?|late deliver(?:y|ies)|delayed shipment|delayed delivery)\b",
    "DEMO-INVENTORY": r"\b(?:inventory management|inventory (?:risk|guidance|best practices)|stock (?:review|risk))\b",
    "DEMO-SUPPORT": r"\b(?:escalat\w*\s+(?:a\s+)?(?:support\s+)?tickets?|support escalation|customer complaints?|complaint polic(?:y|ies))\b",
}
CASES = (
    ("Check whether a return was approved", "DEMO-RETURNS"),
    ("Determine if a parcel arrived past its estimate", "DEMO-SHIPPING"),
    ("My delivery is overdue, which fields do I check?", "DEMO-SHIPPING"),
    ("Explain low-stock thresholds by warehouse", "DEMO-INVENTORY"),
    ("Where do I see the stock reorder flag?", "DEMO-INVENTORY"),
    ("How do I review an unresolved complaint?", "DEMO-SUPPORT"),
    ("Can I see which tickets are marked escalated?", "DEMO-SUPPORT"),
    ("Review stock risk controls", "DEMO-INVENTORY"),
    ("Explain how to escalate tickets", "DEMO-SUPPORT"),
    ("Show guidance for a shipment delay", "DEMO-SHIPPING"),
    ("How do we handle returns?", "DEMO-RETURNS"),
    ("Check an approved refund", "DEMO-RETURNS"),
    ("How can I compare return on investment?", None),
    ("Which competitor has the biggest inventory?", None),
    ("What is tomorrow's weather?", None),
    ("Can the app send an email?", None),
    ("What is our maximum warranty period?", None),
    ("Compare a refund with a shipment delay", None),
    ("Compare stock risk with complaint policies", None),
    ("Help me configure the Python package", None),
)


def baseline(query):
    matches = [guide for guide, pattern in BASELINE.items() if re.search(pattern, query, re.I)]
    return matches[0] if len(matches) == 1 else None


def test_reviewed_aliases_improve_retrieval_without_worse_abstention():
    def candidate(query):
        guide = guides["reviewed_guide"](query)
        return guide[0] if guide is not None else None

    old_predictions = [baseline(question) for question, _ in CASES]
    predictions = [candidate(question) for question, _ in CASES]
    expected = [guide for _, guide in CASES]
    assert sum(a == b for a, b in zip(old_predictions, expected)) == 13
    assert predictions == expected
