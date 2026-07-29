# Resilient Web Scraper Toolkit

> Production-grade BeautifulSoup scraper with **rotating proxies**, **user-agent rotation**, **exponential backoff retry**, **SQLite checkpoint/resume**, and **parallel category workers**. Built for long-running scraping jobs where failures, rate limits, and interruptions are expected.

---

## Features

| Feature | Implementation |
|---------|---------------|
| Proxy rotation | Random selection from a supplied proxy list per request |
| User-agent rotation | Pool of 5 real browser UA strings, randomly selected |
| Exponential backoff | `2^attempt` seconds + random jitter on 429/503 or connection error |
| SQLite checkpoint | Every scraped URL is logged — re-running resumes from where it stopped |
| Parallel workers | `ThreadPoolExecutor` across categories — configurable worker count |
| Rate limiting | Random delay (`0.8s–2.5s`) between requests per worker |
| Structured output | CSV + JSON, with dataclass-enforced schema |

---

## Architecture

```
[1] Fetch category list from homepage sidebar
[2] Dispatch each category to a thread pool worker
    ├── Per category:
    │   ├── Scrape listing pages (with pagination)
    │   └── Enrich each book via its detail page (UPC, description)
    │       └── Skip if URL already in SQLite checkpoint
[3] Merge all results → output/results.csv + output/results.json
```

---

## Anti-Bot Defenses Demonstrated

**Rotating user agents** — each request picks a different browser UA from a pool. A single consistent UA string triggers bot-detection on most modern sites.

**Exponential backoff with jitter** — on HTTP 429 (rate limited) or 503 (server overload), the scraper waits `2^attempt ± jitter` seconds before retrying. The jitter prevents "thundering herd" where many workers all retry at the same moment.

**Proxy rotation** — if a proxy list is supplied, each request routes through a randomly chosen proxy. This distributes the request fingerprint across multiple IPs.

**Polite random delay** — even without rate limiting responses, a random delay between requests mimics human browsing patterns and avoids triggering heuristic bot-detection.

---

## Usage

```bash
pip install -r requirements.txt

# Scrape all books (all categories, all pages)
python scraper.py

# Limit to 3 pages per category (faster, good for testing)
python scraper.py --max-pages 3

# Use rotating proxies
python scraper.py --proxies proxies.txt

# proxies.txt format (one per line):
# http://user:pass@proxy1.example.com:8080
# http://proxy2.example.com:3128

# Run with 4 parallel workers
python scraper.py --workers 4

# Reset checkpoint and start fresh
python scraper.py --reset

# Custom output stem
python scraper.py --out books_export
```

---

## Checkpoint / Resume

The scraper maintains `scraper_cache.db` (SQLite). Every successfully scraped book URL is recorded. If the script crashes or is interrupted:

```bash
# Just re-run — it picks up where it left off
python scraper.py
```

To start from scratch: `python scraper.py --reset` or delete `scraper_cache.db`.

---

## Output Schema

| Field | Type | Description |
|-------|------|-------------|
| `title` | str | Book title |
| `price` | float | Price in GBP |
| `rating` | int | Star rating (1–5) |
| `availability` | str | In stock / Out of stock |
| `category` | str | Category name |
| `url` | str | Book detail page URL |
| `upc` | str | Universal Product Code |
| `description` | str | First 300 chars of description |

---

## Requirements

- Python 3.10+
- `requests`, `beautifulsoup4`, `lxml`

No API keys required. Targets [books.toscrape.com](https://books.toscrape.com) — a public sandbox site for scraping practice.
