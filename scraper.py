#!/usr/bin/env python3
"""
resilient_scraper.py
====================
Production-grade BeautifulSoup scraper with:
  - Rotating user agents
  - Proxy rotation (plug in your proxy list)
  - Exponential backoff retry with jitter
  - SQLite deduplication checkpoint (resume after crash)
  - Structured output: CSV + JSON
  - Configurable rate limiting

Target (demo): https://books.toscrape.com
Scrapes book title, price, rating, availability, category, and detail URL.

Usage:
    pip install -r requirements.txt

    python scraper.py                          # scrape all categories
    python scraper.py --max-pages 5            # limit pages per category
    python scraper.py --proxies proxies.txt    # use proxy list (one per line)
    python scraper.py --workers 4              # parallel workers
    python scraper.py --out results            # output filename stem

Output:
    output/results.csv
    output/results.json
    scraper_cache.db   (SQLite checkpoint — delete to start fresh)
"""

import argparse
import csv
import json
import logging
import random
import re
import sqlite3
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, asdict, field
from pathlib import Path
from typing import Optional
from urllib.parse import urljoin

import requests
from bs4 import BeautifulSoup

# ── Logging ────────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-7s  %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("resilient-scraper")

# ── Config ─────────────────────────────────────────────────────────────────────
BASE_URL        = "https://books.toscrape.com/"
OUTPUT_DIR      = Path("output")
DB_PATH         = Path("scraper_cache.db")
DEFAULT_WORKERS = 2
MIN_DELAY       = 0.8    # seconds between requests (per worker)
MAX_DELAY       = 2.5
MAX_RETRIES     = 5
BACKOFF_BASE    = 2.0    # exponential backoff: 2^attempt seconds
BACKOFF_JITTER  = 0.5    # ± random jitter added to backoff

RATING_MAP = {"One": 1, "Two": 2, "Three": 3, "Four": 4, "Five": 5}

USER_AGENTS = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",

    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/123.0.0.0 Safari/537.36",

    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:125.0) "
    "Gecko/20100101 Firefox/125.0",

    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36",

    "Mozilla/5.0 (Macintosh; Intel Mac OS X 14_4) AppleWebKit/605.1.15 "
    "(KHTML, like Gecko) Version/17.4 Safari/605.1.15",
]


# ── Data model ─────────────────────────────────────────────────────────────────

@dataclass
class Book:
    title:        str
    price:        float
    rating:       int           # 1–5
    availability: str
    category:     str
    url:          str
    upc:          str = ""
    description:  str = ""


# ── SQLite checkpoint ──────────────────────────────────────────────────────────

class CheckpointDB:
    """
    Tracks which URLs have already been scraped.
    Re-running the scraper skips completed URLs — safe to interrupt at any time.
    """

    def __init__(self, path: Path) -> None:
        self.conn = sqlite3.connect(str(path), check_same_thread=False)
        self.conn.execute(
            "CREATE TABLE IF NOT EXISTS scraped ("
            "  url TEXT PRIMARY KEY,"
            "  scraped_at TEXT"
            ")"
        )
        self.conn.commit()

    def is_done(self, url: str) -> bool:
        cur = self.conn.execute("SELECT 1 FROM scraped WHERE url = ?", (url,))
        return cur.fetchone() is not None

    def mark_done(self, url: str) -> None:
        self.conn.execute(
            "INSERT OR IGNORE INTO scraped (url, scraped_at) VALUES (?, datetime('now'))",
            (url,)
        )
        self.conn.commit()

    def close(self) -> None:
        self.conn.close()


# ── HTTP helpers ───────────────────────────────────────────────────────────────

def build_session(proxy_list: list[str]) -> requests.Session:
    session = requests.Session()
    session.headers.update({"Accept-Language": "en-US,en;q=0.9"})
    # Store proxy list on the session for rotation
    session._proxy_list = proxy_list  # type: ignore[attr-defined]
    return session


def get_with_retry(
    session: requests.Session,
    url: str,
    max_retries: int = MAX_RETRIES,
) -> Optional[requests.Response]:
    """
    GET with rotating user-agent + proxy, exponential backoff retry.
    Returns None if all retries fail.
    """
    proxy_list: list[str] = getattr(session, "_proxy_list", [])

    for attempt in range(max_retries):
        headers = {"User-Agent": random.choice(USER_AGENTS)}
        proxies = {}
        if proxy_list:
            proxy = random.choice(proxy_list)
            proxies = {"http": proxy, "https": proxy}

        try:
            resp = session.get(
                url,
                headers=headers,
                proxies=proxies or None,
                timeout=15,
            )
            if resp.status_code == 200:
                # Polite delay after every successful request
                time.sleep(random.uniform(MIN_DELAY, MAX_DELAY))
                return resp

            if resp.status_code in (429, 503):
                wait = BACKOFF_BASE ** attempt + random.uniform(0, BACKOFF_JITTER)
                log.warning("HTTP %d on %s — backing off %.1fs (attempt %d/%d)",
                            resp.status_code, url, wait, attempt + 1, max_retries)
                time.sleep(wait)
                continue

            log.warning("HTTP %d on %s — skipping.", resp.status_code, url)
            return None

        except requests.RequestException as exc:
            wait = BACKOFF_BASE ** attempt + random.uniform(0, BACKOFF_JITTER)
            log.warning("Request error on %s: %s — retry in %.1fs", url, exc, wait)
            time.sleep(wait)

    log.error("All %d retries failed for %s", max_retries, url)
    return None


# ── Parsers ────────────────────────────────────────────────────────────────────

def parse_catalogue_page(html: str, base: str, category: str) -> tuple[list[dict], Optional[str]]:
    """
    Parse one page of book listings.
    Returns (list of partial book dicts, next_page_url or None).
    """
    soup = BeautifulSoup(html, "html.parser")
    books = []

    for article in soup.select("article.product_pod"):
        a_tag   = article.select_one("h3 > a")
        title   = a_tag["title"] if a_tag else ""
        rel_url = a_tag["href"] if a_tag else ""
        book_url = urljoin(base, rel_url)

        price_text = article.select_one(".price_color")
        price = float(
            re.sub(r"[^\d.]", "", price_text.text)
        ) if price_text else 0.0

        rating_el = article.select_one("p.star-rating")
        rating_cls = rating_el["class"][1] if rating_el else "Zero"
        rating = RATING_MAP.get(rating_cls, 0)

        avail_el = article.select_one(".availability")
        availability = avail_el.text.strip() if avail_el else ""

        books.append({
            "title":        title,
            "price":        price,
            "rating":       rating,
            "availability": availability,
            "category":     category,
            "url":          book_url,
        })

    next_btn = soup.select_one("li.next > a")
    next_url = urljoin(base, next_btn["href"]) if next_btn else None
    return books, next_url


def enrich_book_detail(html: str, book: dict) -> Book:
    """Fetch UPC and description from the book's detail page."""
    soup = BeautifulSoup(html, "html.parser")

    upc = ""
    table = soup.select("table.table tr")
    for row in table:
        if "UPC" in row.th.text:
            upc = row.td.text.strip()
            break

    desc_el = soup.select_one("#product_description ~ p")
    description = desc_el.text.strip() if desc_el else ""

    return Book(
        **{**book, "upc": upc, "description": description[:300]}
    )


# ── Category scrapers ──────────────────────────────────────────────────────────

def get_categories(session: requests.Session) -> list[tuple[str, str]]:
    """Returns list of (category_name, category_url) from the homepage sidebar."""
    resp = get_with_retry(session, BASE_URL)
    if not resp:
        return []
    soup = BeautifulSoup(resp.text, "html.parser")
    cats = []
    for a in soup.select("ul.nav-list ul li a"):
        name = a.text.strip()
        url  = urljoin(BASE_URL, a["href"])
        cats.append((name, url))
    return cats


def scrape_category(
    session: requests.Session,
    db: CheckpointDB,
    category: str,
    start_url: str,
    max_pages: int,
) -> list[Book]:
    """Scrape all pages of one category, enrich each book via detail page."""
    books: list[Book] = []
    url = start_url
    page_num = 1

    while url:
        if max_pages and page_num > max_pages:
            break

        resp = get_with_retry(session, url)
        if not resp:
            break

        partial_books, next_url = parse_catalogue_page(resp.text, url, category)
        log.info("[%s] page %d → %d books", category, page_num, len(partial_books))

        for pb in partial_books:
            if db.is_done(pb["url"]):
                log.debug("Skip (cached): %s", pb["url"])
                continue

            detail_resp = get_with_retry(session, pb["url"])
            if detail_resp:
                book = enrich_book_detail(detail_resp.text, pb)
                books.append(book)
                db.mark_done(pb["url"])

        url = next_url
        page_num += 1

    return books


# ── Output ─────────────────────────────────────────────────────────────────────

def save_csv(records: list[Book], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if not records:
        return
    rows = [asdict(r) for r in records]
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)
    log.info("CSV → %s (%d rows)", path, len(rows))


def save_json(records: list[Book], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump([asdict(r) for r in records], f, ensure_ascii=False, indent=2)
    log.info("JSON → %s (%d records)", path, len(records))


# ── Main ───────────────────────────────────────────────────────────────────────

def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Resilient BeautifulSoup book scraper.")
    p.add_argument("--max-pages", type=int, default=0,
                   help="Max pages per category (0 = all)")
    p.add_argument("--workers", type=int, default=DEFAULT_WORKERS,
                   help="Parallel category workers (default: 2)")
    p.add_argument("--proxies", type=str, default="",
                   help="Path to proxy list file (one proxy per line, optional)")
    p.add_argument("--out", type=str, default="results",
                   help="Output filename stem (default: results)")
    p.add_argument("--reset", action="store_true",
                   help="Delete checkpoint DB and start from scratch")
    return p.parse_args()


def main() -> None:
    args = parse_args()

    if args.reset and DB_PATH.exists():
        DB_PATH.unlink()
        log.info("Checkpoint DB deleted — starting fresh.")

    proxy_list: list[str] = []
    if args.proxies:
        proxy_path = Path(args.proxies)
        if proxy_path.exists():
            proxy_list = [
                line.strip() for line in proxy_path.read_text().splitlines()
                if line.strip()
            ]
            log.info("Loaded %d proxies from %s", len(proxy_list), args.proxies)
        else:
            log.warning("Proxy file not found: %s — running without proxies.", args.proxies)

    session = build_session(proxy_list)
    db      = CheckpointDB(DB_PATH)

    log.info("Fetching category list from %s", BASE_URL)
    categories = get_categories(session)
    log.info("Found %d categories.", len(categories))

    all_books: list[Book] = []

    def scrape_one(cat_name: str, cat_url: str) -> list[Book]:
        return scrape_category(session, db, cat_name, cat_url, args.max_pages)

    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        futures = {
            pool.submit(scrape_one, name, url): name
            for name, url in categories
        }
        for future in as_completed(futures):
            cat_name = futures[future]
            try:
                books = future.result()
                all_books.extend(books)
                log.info("Category '%s' done — %d books", cat_name, len(books))
            except Exception as exc:
                log.error("Category '%s' failed: %s", cat_name, exc)

    db.close()

    csv_path  = OUTPUT_DIR / f"{args.out}.csv"
    json_path = OUTPUT_DIR / f"{args.out}.json"
    save_csv(all_books, csv_path)
    save_json(all_books, json_path)

    print(f"\nDone. {len(all_books)} books scraped across {len(categories)} categories.")
    print(f"  CSV  → {csv_path}")
    print(f"  JSON → {json_path}")


if __name__ == "__main__":
    main()
