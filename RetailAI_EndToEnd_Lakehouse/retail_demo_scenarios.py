"""Versioned retail fixtures for explicitly selected isolated scenario catalogs."""

from datetime import date, timedelta
import re
from decimal import Decimal, ROUND_HALF_UP

EXPANDED_V1_COUNTS = {
    "orders": 3,
    "order_items": 5,
    "payments": 3,
    "returns": 1,
    "customers": 1,
    "products": 1,
}


def require_isolated_scenario(catalog, requested_date, catch_up):
    # Require an actual isolated catalog identifier and an explicitly disabled replay flag.
    if (not isinstance(catalog, str) or not re.fullmatch(r"retail_demo_[A-Za-z0-9_]+", catalog)
            or not requested_date or catch_up is not False):
        raise ValueError("Expanded scenarios require a retail_demo_* catalog, an explicit date and catch_up=false.")
    if not isinstance(requested_date, str):
        raise ValueError("Expanded scenario date must be an ISO calendar date")
    try:
        parsed = date.fromisoformat(requested_date)
    except ValueError as exc:
        raise ValueError("Expanded scenario date must be an ISO calendar date") from exc
    if parsed.isoformat() != requested_date or parsed <= date.min:
        raise ValueError("Expanded scenario date must be canonical and have a preceding day")


def cents(amount):
    return amount.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def expanded_v1(day, revision=1):
    if type(day) is not date or day <= date.min:
        raise ValueError("Expanded scenario requires a calendar date with a preceding day.")
    if type(revision) is not int or revision not in (1, 2):
        raise ValueError("Expanded scenario revision must be 1 or 2.")
    stamp = day.strftime("%Y%m%d")
    prior = day - timedelta(days=1)
    customer = f"CX{stamp}"
    product = f"PRDX{stamp}"
    result = {table: [] for table in EXPANDED_V1_COUNTS}
    result["customers"].append(dict(
        customer_id=customer, first_name="Casey", last_name="Revision" if revision == 2 else "Sample",
        email=f"sample-{stamp}@example.com", phone="555-0100000",
        date_of_birth=str(date(1990, 1, 1)), customer_segment="Premium" if revision == 2 else "Standard",
        registration_date=str(prior), country="US", city="Chicago", status="Active",
        loyalty_points=300 if revision == 2 else 100,
    ))
    result["products"].append(dict(
        product_id=product, name="Demo Kit Revised" if revision == 2 else "Demo Kit",
        category_id="CAT001", supplier_id="SUP0001", price=22.0 if revision == 2 else 20.0,
        cost=9.0, sku=f"DEMOSKU{stamp}", weight_kg=1.0, status="Active", created_date=str(prior),
    ))
    orders = (
        ("completed", day, "Completed", "web", (product, "PRD00001")),
        ("cancelled", day, "Cancelled", "mobile", (product,)),
        ("returned", prior, "Returned", "store", (product, "PRD00002")),
    )
    for suffix, event_date, status, channel, products in orders:
        order_id = f"ORDX{stamp}_{suffix}"
        gross = Decimal(0)
        discounts = Decimal(0)
        for line_number, product_id in enumerate(products, 1):
            price = Decimal("20.00") if product_id == product else Decimal("12.50")
            line = price * line_number
            gross += line
            discounts += line * Decimal("0.05")
            result["order_items"].append(dict(
                item_id=f"ITMX{stamp}_{suffix}_{line_number}", order_id=order_id,
                product_id=product_id, quantity=line_number, unit_price=float(price),
                line_total=float(line), discount_pct=0.05,
            ))
        discount = cents(discounts)
        tax = cents((gross - discount) * Decimal("0.08"))
        result["orders"].append(dict(
            order_id=order_id, customer_id=customer, store_id="STR0001", order_date=str(event_date),
            status=status, channel=channel, order_total=float(gross), discount_amount=float(discount),
            tax_amount=float(tax), currency="USD",
        ))
        result["payments"].append(dict(
            payment_id=f"PAYX{stamp}_{suffix}", order_id=order_id, amount=float(gross - discount + tax),
            method="credit_card", status="Refunded" if status == "Cancelled" else "Completed",
            payment_date=str(event_date), currency="USD", transaction_ref=f"TXNX{stamp}_{suffix}",
        ))
        if status == "Returned":
            result["returns"].append(dict(
                return_id=f"RETX{stamp}", order_id=order_id, product_id=product, reason="Demo return",
                return_date=str(day), refund_amount=9.5, status="Approved",
            ))
    return result
