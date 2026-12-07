"""
Post-parse normalization so downstream Polars/SQL code never has to special-case
per-retailer quirks: consistent currency, discount-code extraction, and
variant attributes (size/color/pack-count) folded into a uniform shape
regardless of how each site names its options.
"""
import re
from models import NormalizedRecord

# Maps assorted retailer-specific variant labels to a canonical attribute name.
VARIANT_KEY_ALIASES = {
    "colour": "color",
    "clr": "color",
    "sz": "size",
    "count": "pack_count",
    "qty": "pack_count",
}

DISCOUNT_CODE_RE = re.compile(r"\b(code|coupon)[:\s]+([A-Z0-9]{4,15})\b", re.IGNORECASE)


def normalize_variant_attributes(raw_attrs: dict) -> dict:
    normalized = {}
    for key, value in raw_attrs.items():
        canonical_key = VARIANT_KEY_ALIASES.get(key.lower(), key.lower())
        normalized[canonical_key] = str(value).strip().lower()
    return normalized


def extract_discount_code(page_text: str) -> str | None:
    match = DISCOUNT_CODE_RE.search(page_text)
    return match.group(2).upper() if match else None


def normalize_record(record: NormalizedRecord, page_text: str = "") -> NormalizedRecord:
    """Apply all normalization steps and return a cleaned copy."""
    record.variant_attributes = normalize_variant_attributes(record.variant_attributes)

    if record.discount_code is None and page_text:
        record.discount_code = extract_discount_code(page_text)

    # Guard against parsers occasionally picking up a price in cents-as-dollars
    # or vice versa — sanity bound; tune per catalog.
    if record.price <= 0 or record.price > 50_000:
        raise ValueError(f"implausible price {record.price} for {record.sku_id}")

    return record
