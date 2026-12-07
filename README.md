# Multi-Retailer Price & Competitor Intelligence Monitor

Async pipeline that tracks price, discount, stock, and seller changes across
50,000+ SKU URLs on Amazon, Walmart, Target, and local e-commerce sites,
re-crawling the full catalog on a 15-minute cycle.

## Why this shape

A synchronous crawler doing 50,000 requests at ~1s/request serially takes
~14 hours per cycle — useless for a 15-minute SLA. The fix is concurrency,
but naive concurrency (fire 50,000 requests at once) gets every IP banned by
Cloudflare/Akamai within seconds. So the design has three separate concerns
that must not be coupled:

1. **Fetching** is I/O-bound and bursty-but-polite: bounded concurrency,
   *per-domain* token buckets, proxy rotation, jittered backoff.
2. **Parsing/normalization** is CPU-bound and site-specific (Amazon's DOM
   differs completely from Target's): decoupled via a queue so slow/bursty
   parsing never blocks the crawler, and a parser bug never drops a fetch.
3. **Storage** has two very different access patterns: point-lookups on
   "current price for SKU X" (OLTP → Postgres) and bulk analytical scans
   over "price history for the last 90 days" (OLAP → partitioned Parquet).
   Polars is the glue that computes deltas/aggregates in-memory before
   either sink.

## Architecture

```
                    ┌─────────────────────────────────────────────┐
                    │              Scheduler (every 15m)           │
                    │  loads 50k SKU URLs, shards by domain,       │
                    │  enqueues fetch jobs to an asyncio.Queue      │
                    └───────────────────┬───────────────────────────┘
                                        │
        ┌───────────────────────────────┼───────────────────────────────┐
        │                               │                               │
        ▼                               ▼                               ▼
 ┌─────────────┐               ┌─────────────┐               ┌─────────────┐
 │ httpx worker │  ...N=300...  │ httpx worker │               │ httpx worker │
 │ + per-domain │               │ + per-domain │               │ + per-domain │
 │ token bucket │               │ token bucket │               │ token bucket │
 │ + proxy pool │               │ + proxy pool │               │ + proxy pool │
 └──────┬───────┘               └──────┬───────┘               └──────┬───────┘
        │  raw HTML/JSON + metadata            (fire-and-forget push)
        └───────────────────────────────┬───────────────────────────────┘
                                        ▼
                         ┌───────────────────────────┐
                         │  Redis Stream (raw_pages)  │  <- durable buffer,
                         │  consumer group "parsers"  │     decouples I/O
                         └─────────────┬─────────────┘     from CPU work
                                       ▼
        ┌───────────────────────────────────────────────────────────┐
        │            Processing workers (N processes)                │
        │  XREADGROUP → dispatch by retailer → parser → normalize     │
        │  variant schema → push to Polars micro-batch buffer         │
        └───────────────────────┬─────────────────────────────────────┘
                                ▼
                 ┌─────────────────────────────────┐
                 │   Polars micro-batch aggregator  │
                 │  - dedupes, computes price delta │
                 │  - flags alerts (price/stock/seller)│
                 └───────────┬───────────┬───────────┘
                             │           │
             raw micro-batch │           │ current-state upsert
                (append)     ▼           ▼   (latest row per SKU)
                 ┌───────────────┐   ┌──────────────┐
                 │ Parquet on    │   │  PostgreSQL   │
                 │ S3 / MinIO    │   │ current_prices│
                 │ (partitioned  │   │ + alerts table│
                 │ by date/site) │   └──────────────┘
                 └───────────────┘
```

## Directory layout

```
price_monitor/
├── config.py              # settings, per-domain rate limits, retailer registry
├── models.py               # pydantic schemas for the normalized record
├── rate_limiter.py         # async token-bucket, one instance per domain
├── proxy_manager.py         # rotating proxy pool with health tracking
├── ingestion/
│   ├── fetcher.py           # httpx worker pool
│   └── scheduler.py          # 15-minute cycle driver, shards SKUs by domain
├── queue/
│   └── redis_queue.py        # Redis Streams producer/consumer helpers
├── processing/
│   ├── parsers.py            # per-retailer HTML/JSON extraction
│   ├── normalizer.py         # variant/currency/unit normalization
│   └── worker.py             # consumer group worker loop
├── storage/
│   ├── polars_pipeline.py    # micro-batch aggregation + delta/alert logic
│   ├── parquet_writer.py     # partitioned Parquet flush to S3/MinIO
│   └── postgres_writer.py    # upsert current_prices, insert alerts
├── db/
│   └── schema.sql            # Postgres DDL
├── main.py                  # process entrypoint / orchestration
├── docker-compose.yml         # redis, postgres, minio for local dev
└── requirements.txt
```

## Scaling numbers this design targets

- 50,000 SKUs / 15 min = ~56 requests/sec sustained average, but retailers
  are crawled in bursts then idle, so real concurrency needs headroom:
  target **200–400 concurrent in-flight requests**, capped per-domain by
  token buckets (e.g. Amazon 5 req/s/IP, Walmart 3 req/s/IP — tune against
  observed block rates).
- Each fetch worker is a coroutine, not a thread/process, so 300 concurrent
  fetches costs a few hundred KB of memory, not 300 OS threads.
- Redis Streams (not a plain list) is used so processing is durable and
  resumable: if a parser worker crashes mid-batch, `XPENDING` + `XCLAIM`
  recovers unacked messages instead of losing them.
- Processing workers scale horizontally by consumer group — add more
  processes/pods and Redis distributes messages automatically.
- Polars, not pandas, because the micro-batch aggregation (group-by SKU,
  compute delta vs. last-known price, window over the last N observations)
  runs on tens of thousands of rows every few seconds; Polars' Rust/Arrow
  core keeps this off the GIL and an order of magnitude faster than pandas
  at this batch size.

## Anti-bot / anti-ban notes (read before pointing this at real sites)

- Respect each site's `robots.txt` and Terms of Service; scraping some
  retailers' product pages may be restricted contractually even where
  technically possible. Have legal review the target list.
- Rotate proxies **and** correlate them with realistic header sets
  (User-Agent, Accept-Language, sec-ch-ua) — mismatched TLS/JA3 fingerprints
  vs. headers is a common Cloudflare/Akamai tell.
- Randomize inter-request delay (jitter) even within the token bucket;
  perfectly uniform timing is itself a bot signal.
- Prefer official/partner APIs where they exist (Amazon Product Advertising
  API, retailer affiliate feeds) over scraping — cheaper, more stable, and
  contractually sanctioned.
- Build in circuit breakers per domain: if error/CAPTCHA rate exceeds a
  threshold, back off that whole domain for a cooldown period rather than
  hammering it.

## Run locally

```bash
docker compose up -d           # redis, postgres, minio
pip install -r requirements.txt
psql -h localhost -U postgres -f db/schema.sql
python main.py --skus skus.csv
```
