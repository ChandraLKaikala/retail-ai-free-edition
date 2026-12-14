"""Versioned USD candidate contract; existing tables/readers are not changed.

Historical DOUBLE values are interpreted through Spark's decimal string rendering.
This preserves the observed representation, not an unknowable original amount.
Only candidate paths import these expressions. No Spark dependency is needed to
inspect the policy or validate generated examples on the driver.
"""

from decimal import Decimal, InvalidOperation, ROUND_HALF_UP, localcontext
import re

CONTRACT_VERSION = "retail-usd-decimal-v2"
CURRENCY = "USD"
AMOUNT_SQL_TYPE = "DECIMAL(12,2)"
AGGREGATE_SQL_TYPE = "DECIMAL(22,2)"
RATE_SQL_TYPE = "DECIMAL(3,2)"
OBSERVED_SQL_TYPE = "DECIMAL(38,18)"
MAX_AMOUNT = Decimal("9999999999.99")
MAX_AGGREGATE = Decimal("99999999999999999999.99")
CENT = Decimal("0.01")
# Source envelope: 75,000 initial lines * quantity <=10 * price <=999.99.
# Even the entire snapshot's gross (749,992,500.00), plus 8% tax, fits
# nine integer digits. Amounts retain one spare integer digit. SUM adds
# ten precision digits for this input type in the documented SUM contract;
# outputs are explicitly cast and checked rather than relying on inference.
# This is a reviewed source envelope, not a claim about unseen live history.
SOURCE_GROSS_ENVELOPE = Decimal("749992500.00")
SOURCE_PAYABLE_ENVELOPE = Decimal("809991900.00")


def _column(value):
    if not isinstance(value, str) or not re.fullmatch(
            r"[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)?", value):
        raise ValueError("Expected a simple qualified monetary column")
    return value


def observed_decimal_sql(column):
    """Conversion boundary only; all subsequent arithmetic remains DECIMAL."""
    column = _column(column)
    return f"TRY_CAST(CAST({column} AS STRING) AS {OBSERVED_SQL_TYPE})"


def _representation_valid_sql(column):
    column = _column(column)
    text = f"TRIM(CAST({column} AS STRING))"
    # Reject representations requiring more fractional digits than the
    # intermediate, rather than silently double-rounding a near-half cent.
    fraction = f"LENGTH(REGEXP_EXTRACT({text}, '[.]([0-9]+)', 1))"
    digits = f"REGEXP_REPLACE(REGEXP_EXTRACT({text}, '^[+-]?([0-9]+([.][0-9]+)?)', 1), '[.]', '')"
    trailing_zeroes = f"(LENGTH({digits}) - LENGTH(REGEXP_REPLACE({digits}, '0+$', '')))"
    exponent = f"COALESCE(TRY_CAST(NULLIF(REGEXP_EXTRACT({text}, '[eE]([+-]?[0-9]+)$', 1), '') AS INT), 0)"
    return (f"({text} RLIKE '^[+-]?[0-9]+([.][0-9]+)?([eE][+-]?[0-9]+)?$' "
            f"AND (REGEXP_REPLACE({digits}, '0', '') = '' OR {fraction} - ({exponent}) - {trailing_zeroes} <= 18))")


def money_sql(column):
    """Round the observed representation HALF_UP to cents; invalid/overflow -> NULL.

    Callers must evaluate money_is_valid_sql and fail the candidate if any input
    is invalid. NULL is a rejection signal, never an implied zero amount.
    """
    return f"TRY_CAST(ROUND({observed_decimal_sql(column)}, 2) AS {AMOUNT_SQL_TYPE})"


def money_is_valid_sql(column, positive=False):
    observed = observed_decimal_sql(column)
    amount = money_sql(column)
    operator = ">" if positive else ">="
    return (f"COALESCE(({_representation_valid_sql(column)} AND {observed} >= 0 "
            f"AND {amount} IS NOT NULL AND {amount} {operator} 0), FALSE)")


def rate_sql(column):
    return f"TRY_CAST({observed_decimal_sql(column)} AS {RATE_SQL_TYPE})"


def rate_is_valid_sql(column):
    observed = observed_decimal_sql(column)
    return (f"COALESCE(({_representation_valid_sql(column)} AND {observed} BETWEEN 0 AND 1 "
            f"AND {rate_sql(column)} = {observed}), FALSE)")


def decimal_zero_sql(aggregate=False):
    return f"CAST(0 AS {AGGREGATE_SQL_TYPE if aggregate else AMOUNT_SQL_TYPE})"


def round_money_sql(expression, aggregate=False):
    """For trusted, already-decimal SQL expressions built by candidate modules.

    This argument is SQL source, not an operator widget or external input.
    Output overflow remains NULL and must fail candidate validation.
    """
    target = AGGREGATE_SQL_TYPE if aggregate else AMOUNT_SQL_TYPE
    return f"TRY_CAST(ROUND(({expression}), 2) AS {target})"


def money_ratio_sql(total, count):
    """Round an exact nonnegative cent total / integral count once, HALF_UP.

    Both arguments are trusted SQL expressions from the candidate modules.
    AVG(DECIMAL(p,2)) first rounds to scale 6; dividing decimals can also round
    before the final cent boundary. Instead split integer cents into quotient
    and remainder, then increment the quotient exactly when 2*r >= count.
    The divisible quotient uses DECIMAL arithmetic, never DOUBLE or BIGINT.
    Totals fit the aggregate contract (22 cent digits); denominators fit 20
    integer digits. NULL, negative, fractional or overflowing operands and a
    zero denominator return NULL for the caller's declared empty/error policy.
    """
    amount = f"TRY_CAST(({total}) AS {AGGREGATE_SQL_TYPE})"
    divisor = f"TRY_CAST(({count}) AS DECIMAL(20,0))"
    cents = f"TRY_CAST({amount} * CAST(100 AS DECIMAL(3,0)) AS DECIMAL(22,0))"
    safe_divisor = f"NULLIF({divisor}, CAST(0 AS DECIMAL(20,0)))"
    remainder = f"PMOD({cents}, {safe_divisor})"
    # Widen the divisible numerator before division: Spark's alternate
    # precision-loss policy can otherwise allocate too few integer digits for
    # a 22-digit cent quotient, even though the final currency value fits.
    divisible = f"TRY_CAST(({cents} - {remainder}) AS DECIMAL(38,0))"
    quotient = f"TRY_CAST({divisible} / {safe_divisor} AS DECIMAL(22,0))"
    increment = (f"CASE WHEN {remainder} * CAST(2 AS DECIMAL(1,0)) >= {divisor} "
                 "THEN CAST(1 AS DECIMAL(1,0)) ELSE CAST(0 AS DECIMAL(1,0)) END")
    return (f"CASE WHEN ({total}) = {amount} AND {amount} >= 0 "
            f"AND ({count}) = {divisor} AND {divisor} > 0 THEN "
            f"TRY_CAST(({quotient} + ({increment})) * CAST(0.01 AS DECIMAL(3,2)) AS {AGGREGATE_SQL_TYPE}) "
            f"ELSE CAST(NULL AS {AGGREGATE_SQL_TYPE}) END")


def money_from_observed(value, positive=False):
    """Driver oracle for fixtures/profile metadata; never binary-float arithmetic."""
    if isinstance(value, bool) or value is None or not isinstance(value, (str, int, float, Decimal)):
        raise ValueError("A finite non-null monetary value is required")
    try:
        representation = str(value).strip()
        if not re.fullmatch(r"[+-]?[0-9]+(?:[.][0-9]+)?(?:[eE][+-]?[0-9]+)?", representation):
            raise ValueError("Invalid monetary representation")
        observed = Decimal(representation)
        if not observed.is_finite() or observed < 0:
            raise ValueError("Negative, nonfinite or over-precision monetary input")
        # Inspect the exact coefficient before any context-limited operation.
        # normalize() can round a long input before the scale guard sees it.
        if observed:
            parts = observed.as_tuple()
            trailing_zeroes = 0
            for digit in reversed(parts.digits):
                if digit != 0:
                    break
                trailing_zeroes += 1
            if parts.exponent + trailing_zeroes < -18:
                raise ValueError("Monetary representation exceeds 18 fractional digits")
        with localcontext() as context:
            context.prec = 60
            amount = observed.quantize(CENT, rounding=ROUND_HALF_UP)
        if amount > MAX_AMOUNT or (positive and amount <= 0):
            raise ValueError("Monetary amount is outside the candidate range")
        return amount
    except (InvalidOperation, OverflowError) as exc:
        raise ValueError("Invalid or overflowing monetary input") from exc
