-- Current-state table: one row per SKU, always the latest known observation.
-- This is the OLTP hot path — dashboards and APIs query this directly.
CREATE TABLE IF NOT EXISTS current_prices (
    sku_id              TEXT PRIMARY KEY,
    retailer            TEXT NOT NULL,
    title               TEXT,
    price               NUMERIC(12, 2) NOT NULL,
    currency            TEXT NOT NULL DEFAULT 'USD',
    list_price          NUMERIC(12, 2),
    discount_code       TEXT,
    stock_status        TEXT NOT NULL,
    seller_name         TEXT,
    seller_is_buybox    BOOLEAN,
    variant_attributes  JSONB NOT NULL DEFAULT '{}'::jsonb,
    observed_at         TIMESTAMPTZ NOT NULL,
    raw_source_url      TEXT NOT NULL,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_current_prices_retailer ON current_prices (retailer);
CREATE INDEX IF NOT EXISTS idx_current_prices_observed_at ON current_prices (observed_at);
-- Speeds up "find everything with an active discount code" type queries
CREATE INDEX IF NOT EXISTS idx_current_prices_discount ON current_prices (discount_code)
    WHERE discount_code IS NOT NULL;

-- Append-only alert log — never updated in place, just grows.
CREATE TABLE IF NOT EXISTS price_alerts (
    id              BIGSERIAL PRIMARY KEY,
    sku_id          TEXT NOT NULL,
    retailer        TEXT NOT NULL,
    alert_type      TEXT NOT NULL,   -- price_drop | price_rise | stock_change | seller_change
    previous_value  TEXT NOT NULL,
    new_value       TEXT NOT NULL,
    detected_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    acknowledged    BOOLEAN NOT NULL DEFAULT false
);

CREATE INDEX IF NOT EXISTS idx_price_alerts_sku ON price_alerts (sku_id);
CREATE INDEX IF NOT EXISTS idx_price_alerts_detected_at ON price_alerts (detected_at DESC);
CREATE INDEX IF NOT EXISTS idx_price_alerts_unacked ON price_alerts (acknowledged)
    WHERE acknowledged = false;

-- Trigger to keep updated_at current on every upsert.
CREATE OR REPLACE FUNCTION set_updated_at() RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = now();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_current_prices_updated_at ON current_prices;
CREATE TRIGGER trg_current_prices_updated_at
    BEFORE UPDATE ON current_prices
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();
