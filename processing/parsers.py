"""
Retailer-specific extraction. Each site renders price/stock/seller data
differently (and changes its markup periodically — expect to maintain
these selectors), so parsing is dispatched by retailer rather than using
one generic scraper.

NOTE: the CSS selectors below are illustrative placeholders. Real selectors
must be derived from and kept in sync with each site's actual current markup,
and some sites expose the same data more reliably via an embedded JSON blob
(e.g. a `__NEXT_DATA__` or `application/ld+json` script tag) rather than
scraping rendered DOM text — prefer that when available since it's far more
stable across markup changes.
"""
import json
import re
from datetime import datetime, timezone
from typing import Optional

from bs4 import BeautifulSoup

from models import RawPage, NormalizedRecord, Retailer, StockStatus

PRICE_RE = re.compile(r"[\d,]+\.\d{2}")


def _to_float(price_str: str) -> Optional[float]:
    match = PRICE_RE.search(price_str.replace("\xa0", " "))
    if not match:
        return None
    return float(match.group(0).replace(",", ""))


def parse_amazon(raw: RawPage) -> NormalizedRecord:
    soup = BeautifulSoup(raw.body, "lxml")

    title_el = soup.select_one("#productTitle")
    price_el = soup.select_one(".a-price .a-offscreen") or soup.select_one("#priceblock_ourprice")
    list_price_el = soup.select_one(".a-text-price .a-offscreen")
    stock_el = soup.select_one("#availability span")
    seller_el = soup.select_one("#sellerProfileTriggerId") or soup.select_one("#merchant-info")

    stock_text = (stock_el.get_text(strip=True) if stock_el else "").lower()
    if "in stock" in stock_text:
        stock = StockStatus.IN_STOCK
    elif "out of stock" in stock_text or "unavailable" in stock_text:
        stock = StockStatus.OUT_OF_STOCK
    elif "only" in stock_text and "left" in stock_text:
        stock = StockStatus.LIMITED
    else:
        stock = StockStatus.UNKNOWN

    price = _to_float(price_el.get_text()) if price_el else None
    if price is None:
        raise ValueError(f"could not extract price for {raw.sku_id}")

    return NormalizedRecord(
        sku_id=raw.sku_id,
        retailer=Retailer.AMAZON,
        observed_at=raw.fetched_at,
        title=title_el.get_text(strip=True) if title_el else "",
        price=price,
        list_price=_to_float(list_price_el.get_text()) if list_price_el else None,
        stock_status=stock,
        seller_name=seller_el.get_text(strip=True) if seller_el else "Amazon",
        seller_is_buybox=seller_el is not None,
        raw_source_url=raw.url,
    )


def parse_walmart(raw: RawPage) -> NormalizedRecord:
    # Walmart product pages embed a JSON blob with structured product data —
    # prefer parsing that over scraping rendered text where possible.
    soup = BeautifulSoup(raw.body, "lxml")
    script = soup.select_one('script[id="__NEXT_DATA__"]')
    if script:
        data = json.loads(script.string)
        product = _dig(data, ["props", "pageProps", "initialData", "data", "product"]) or {}
        price = _dig(product, ["priceInfo", "currentPrice", "price"])
        stock_raw = _dig(product, ["availabilityStatus"])
        title = product.get("name", "")
        seller = _dig(product, ["sellerName"]) or "Walmart.com"
    else:
        price, stock_raw, title, seller = None, None, "", None

    if price is None:
        price_el = soup.select_one('[itemprop="price"]')
        price = _to_float(price_el.get_text()) if price_el else None
    if price is None:
        raise ValueError(f"could not extract price for {raw.sku_id}")

    stock_map = {
        "IN_STOCK": StockStatus.IN_STOCK,
        "OUT_OF_STOCK": StockStatus.OUT_OF_STOCK,
        "LIMITED_STOCK": StockStatus.LIMITED,
    }
    stock = stock_map.get(stock_raw, StockStatus.UNKNOWN)

    return NormalizedRecord(
        sku_id=raw.sku_id,
        retailer=Retailer.WALMART,
        observed_at=raw.fetched_at,
        title=title,
        price=float(price),
        stock_status=stock,
        seller_name=seller,
        raw_source_url=raw.url,
    )


def parse_target(raw: RawPage) -> NormalizedRecord:
    soup = BeautifulSoup(raw.body, "lxml")
    ld_json = soup.select_one('script[type="application/ld+json"]')
    if not ld_json:
        raise ValueError(f"no ld+json block for {raw.sku_id}")

    data = json.loads(ld_json.string)
    offers = data.get("offers", {})
    price = offers.get("price")
    availability = (offers.get("availability") or "").lower()

    if "instock" in availability:
        stock = StockStatus.IN_STOCK
    elif "outofstock" in availability:
        stock = StockStatus.OUT_OF_STOCK
    else:
        stock = StockStatus.UNKNOWN

    if price is None:
        raise ValueError(f"could not extract price for {raw.sku_id}")

    return NormalizedRecord(
        sku_id=raw.sku_id,
        retailer=Retailer.TARGET,
        observed_at=raw.fetched_at,
        title=data.get("name", ""),
        price=float(price),
        stock_status=stock,
        seller_name=offers.get("seller", {}).get("name", "Target"),
        raw_source_url=raw.url,
    )


def parse_generic(raw: RawPage) -> NormalizedRecord:
    """Fallback for local/regional platforms without a dedicated parser:
    look for common schema.org Product/Offer markup first, then fall back
    to a best-effort text scan for a currency-formatted price."""
    soup = BeautifulSoup(raw.body, "lxml")
    ld_json = soup.select_one('script[type="application/ld+json"]')
    if ld_json:
        try:
            data = json.loads(ld_json.string)
            if isinstance(data, list):
                data = next((d for d in data if d.get("@type") == "Product"), {})
            offers = data.get("offers", {})
            price = offers.get("price")
            if price is not None:
                return NormalizedRecord(
                    sku_id=raw.sku_id,
                    retailer=Retailer.OTHER,
                    observed_at=raw.fetched_at,
                    title=data.get("name", ""),
                    price=float(price),
                    stock_status=StockStatus.UNKNOWN,
                    raw_source_url=raw.url,
                )
        except (json.JSONDecodeError, TypeError, ValueError):
            pass

    price_match = PRICE_RE.search(soup.get_text())
    if not price_match:
        raise ValueError(f"no price found for {raw.sku_id}")
    return NormalizedRecord(
        sku_id=raw.sku_id,
        retailer=Retailer.OTHER,
        observed_at=raw.fetched_at,
        title=soup.title.get_text(strip=True) if soup.title else "",
        price=float(price_match.group(0).replace(",", "")),
        stock_status=StockStatus.UNKNOWN,
        raw_source_url=raw.url,
    )


def _dig(d: dict, path: list[str]):
    cur = d
    for key in path:
        if not isinstance(cur, dict):
            return None
        cur = cur.get(key)
    return cur


PARSER_DISPATCH = {
    Retailer.AMAZON: parse_amazon,
    Retailer.WALMART: parse_walmart,
    Retailer.TARGET: parse_target,
    Retailer.OTHER: parse_generic,
}


def parse_raw_page(raw: RawPage) -> NormalizedRecord:
    parser = PARSER_DISPATCH.get(raw.retailer, parse_generic)
    return parser(raw)
