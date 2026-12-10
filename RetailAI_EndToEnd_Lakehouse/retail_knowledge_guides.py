"""Repository-owned operational guides for the synthetic Retail demo."""

import re


GUIDES = (
    (
        "DEMO-RETURNS", "Returns and refunds",
        r"\b(?:returns?|refunds?|damaged goods)\b(?!\s+on\s+investment)",
        "Find the original order and item in the demo returns data, then review the return status. "
        "Only Approved returns contribute to approved refunds. Do not treat a requested or rejected "
        "return as money refunded. The demo has no authority to approve a return or issue a refund.",
    ),
    (
        "DEMO-SHIPPING", "Shipment delay triage",
        r"\b(?:shipment delays?|shipping delays?|late deliver(?:y|ies)|delayed shipment|delayed delivery|delivery is overdue|parcel arrived past its estimate)\b",
        "Compare actual delivery with estimated delivery in the shipment facts. If actual delivery "
        "is missing, timeliness is unknown. Review the shipment status and link the order to an "
        "open shipping support ticket when investigating. The demo does not contact carriers.",
    ),
    (
        "DEMO-INVENTORY", "Inventory risk review",
        r"\b(?:inventory management|inventory (?:risk|guidance|best practices)|stock (?:review|risk|reorder flags?)|low[- ]stock thresholds?)\b",
        "Review stock by product and warehouse in inventory_health. Stock at zero or below is out "
        "of stock, stock at 10 or below is critical, and stock through 50 is low. Review reorder "
        "flags alongside signed inventory movements before deciding what changed. The demo does "
        "not submit replenishment orders.",
    ),
    (
        "DEMO-SUPPORT", "Ticket escalation and complaints",
        r"\b(?:escalat\w*\s+(?:a\s+)?(?:support\s+)?tickets?|support escalation|customer complaints?|unresolved complaints?|complaint polic(?:y|ies)|tickets? (?:are )?marked escalated)\b",
        "Review the demo ticket category, priority, and status. Use escalated status to identify "
        "tickets flagged for follow-up. Keep unresolved complaints separate from resolved tickets, "
        "using resolved_date as evidence of closure. The demo does not define a customer SLA or send messages.",
    ),
)


def reviewed_guide(query):
    """Return one cited guide or decline ambiguous and uncovered requests."""
    if not isinstance(query, str) or len(query) > 2000:
        return None
    matches = [guide for guide in GUIDES if re.search(guide[2], query, re.IGNORECASE)]
    return matches[0] if len(matches) == 1 else None


def render_guide(guide):
    guide_id, title, _, body = guide
    return f"Retail demo guide [{guide_id}] {title}: {body}"


def verified_guide_response(guide_id, response):
    """Validate both the stable citation and the complete source text."""
    return any(guide[0] == guide_id and response == render_guide(guide) for guide in GUIDES)
