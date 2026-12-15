"""Reconcile aggregate benchmark CSVs at the promotion grain.

Read the report contract, normalize timestamp and decimal representations,
and compare each campaign and metric independently of CSV row or column order.
Exit nonzero on a malformed report, missing promotion, or unequal measure.
"""

import argparse
import csv
from datetime import UTC, datetime
from decimal import ROUND_HALF_EVEN, Decimal, InvalidOperation
from pathlib import Path


COUNTS = ("views", "cart_adds", "purchases", "orders")
FIELDS = ("promo_code", "category", "starts_at", *COUNTS, "revenue_ghs", "view_to_buy")
CENT = Decimal("0.01")
RATIO_UNIT = Decimal("0.0001")
type Measure = str | datetime | int | Decimal | None
type Report = dict[str, dict[str, Measure]]


def read_decimal(value: str, scale: Decimal) -> Decimal:
    """Accept alternate decimal representations at the declared output precision."""
    amount = Decimal(value)
    if not amount.is_finite() or amount != amount.quantize(scale):
        raise ValueError(f"Expected a finite decimal at precision {scale}, got {value!r}")
    return amount


def read_report(path: Path, expected_promotions: int) -> Report:
    """Validate each aggregate record and index it by unique promotion code."""
    rows: Report = {}
    with path.open(encoding="utf-8", newline="") as stream:
        reader = csv.reader(stream, strict=True)
        fields = next(reader, None)
        if fields is None or len(fields) != len(FIELDS) or set(fields) != set(FIELDS):
            raise ValueError(f"{path}: expected one column for each of {', '.join(FIELDS)}")
        for values in reader:
            if len(values) != len(fields):
                raise ValueError(f"{path}:{reader.line_num}: wrong number of fields")
            source = dict(zip(fields, values, strict=True))
            code = source["promo_code"]
            category = source["category"]
            if not code.strip() or code in rows or not category.strip():
                raise ValueError(
                    f"{path}:{reader.line_num}: blank dimension or repeated code {code!r}"
                )
            try:
                start = datetime.fromisoformat(source["starts_at"])
                # Pandas emits a wall clock. Ghana local time and UTC coincide
                # for this export, so explicitly zoned output uses the same instant.
                if start.tzinfo is None:
                    start = start.replace(tzinfo=UTC)
                start = start.astimezone(UTC)
                counts = {field: int(source[field]) for field in COUNTS}
                if min(counts.values()) < 0:
                    raise ValueError("counts must be nonnegative")
                views = counts["views"]
                revenue = read_decimal(source["revenue_ghs"], CENT)
                ratio_text = source["view_to_buy"]
                ratio = read_decimal(ratio_text, RATIO_UNIT) if ratio_text else None
                expected_ratio = (
                    (Decimal(counts["purchases"]) / views).quantize(
                        RATIO_UNIT, rounding=ROUND_HALF_EVEN
                    )
                    if views else None
                )
                if ratio != expected_ratio:
                    raise ValueError(f"expected view_to_buy {expected_ratio}, got {ratio}")
            except (ValueError, InvalidOperation) as error:
                raise ValueError(f"{path}:{reader.line_num} ({code}): {error}") from error
            rows[code] = {
                "category": category, "starts_at": start, **counts,
                "revenue_ghs": revenue, "view_to_buy": ratio,
            }
    if len(rows) != expected_promotions:
        raise ValueError(f"{path}: expected {expected_promotions} promotions, found {len(rows)}")
    return rows


def differences(reference: Report, candidate: Report, scale_factor: int = 1) -> list[str]:
    """Report unequal keys and fields, even when the report totals agree."""
    changes = [f"Missing promotion {code}" for code in sorted(reference.keys() - candidate.keys())]
    changes.extend(
        f"Unexpected promotion {code}" for code in sorted(candidate.keys() - reference.keys())
    )
    for code in sorted(reference.keys() & candidate.keys()):
        original = reference[code]
        updated = candidate[code]
        for field, value in original.items():
            expected = value
            # Key dimensions and the rate remain stable between derived
            # volumes. Their additive amounts and counts scale with copies.
            if field in (*COUNTS, "revenue_ghs") and isinstance(value, (int, Decimal)):
                expected = value * scale_factor
            if updated[field] != expected:
                changes.append(f"{code}.{field}: reference={expected!r}, candidate={updated[field]!r}")
    return changes


def main() -> int:
    """Verify two reports and print a concise list of mismatches."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("reference", type=Path)
    parser.add_argument("candidate", type=Path)
    parser.add_argument("--expected-promotions", type=int, default=74)
    parser.add_argument("--scale-factor", type=int, default=1)
    args = parser.parse_args()
    expected: int = args.expected_promotions
    factor: int = args.scale_factor
    if expected < 1 or factor < 1:
        parser.error("expected-promotions and scale-factor must be positive")
    try:
        reference = read_report(args.reference, expected)
        candidate = read_report(args.candidate, expected)
    except (OSError, ValueError, csv.Error) as error:
        parser.exit(1, f"{error}\n")
    changes = differences(reference, candidate, factor)
    if changes:
        print(f"{len(changes)} report differences. First 20:")
        for change in changes[:20]:
            print(change)
        return 1
    print(f"Verified {expected} promotions, including revenue to the cent and view_to_buy.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
