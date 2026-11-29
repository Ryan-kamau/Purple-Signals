"""
scrapers/rss_news.py

RSS/Atom scraper. Pipeline position:  RSS feed -> RSSNewsScraper -> FetchResult

Responsibility: HTTP fetch, feedparser parsing, feed validation, normalising
entries into NewsAPI-shaped dicts (title/description/content/url/publishedAt/
source), source resolution, Nairobi timestamp parsing, text cleaning, and the
default feed registry.

Deliberately NOT handled: database access, hashing/dedup, company detection,
keyword enrichment, relevance filtering, ORM mapping, IngestionResponse.
Usable on its own, with no SQLAlchemy session.
"""

import logging
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo

import feedparser
import requests

logger = logging.getLogger(__name__)

_FEED_HEADERS = {
    "User-Agent": "KPLCIntelligenceEngine/1.0",
    "Accept": "application/rss+xml, application/xml, text/xml",
}

NAIROBI_TZ = ZoneInfo("Africa/Nairobi")

# ---------------------------------------------------------------------------
# Default feed registry (unchanged). `label` becomes the article source.
# region="kenya" -> RelevanceFilter trusts the Kenya anchor; "global" -> strict gate.
# ---------------------------------------------------------------------------
DEFAULT_FEEDS: List[Dict[str, str]] = [
    # ── Local Kenya ─────────────────────────────────────────────────────────
    {
        "label": "Business Daily Africa",
        "region": "kenya",
        "url": "https://news.google.com/rss/search?q=site:businessdailyafrica.com&hl=en-KE&gl=KE&ceid=KE:en",
    },
    {
        "label": "The Standard Business",
        "region": "kenya",
        "url": "https://www.standardmedia.co.ke/rss/business.php",
    },
    {
        "label": "Nation Business",
        "region": "kenya",
        "url": "https://news.google.com/rss/search?q=site:nation.africa+business&hl=en-KE&gl=KE&ceid=KE:en",
    },
    {
        "label": "Capital FM Business",
        "region": "kenya",
        "url": "https://www.capitalfm.co.ke/business/feed/",
    },
    # ── Global ───────────────────────────────────────────────────────────────
    {
        "label": "CNBC Markets",
        "region": "global",
        "url": "https://search.cnbc.com/rs/search/combinedcms/view.xml?partnerId=wrss01&id=15839135",
    },
    {
        "label": "IMF News",
        "region": "global",
        "url": "https://www.imf.org/en/News/rss?language=eng",
    },
    {
        "label": "World Bank News",
        "region": "global",
        "url": "https://news.google.com/rss/search?q=%22World+Bank%22+Kenya&hl=en-KE&gl=KE&ceid=KE:en",
    },
    {
        "label": "Oil Markets",
        "region": "global",
        "url": "https://news.google.com/rss/search?q=Brent+crude+OR+OPEC+OR+Hormuz&hl=en-KE&gl=KE&ceid=KE:en",
    },
]

STATUS_SUCCESS = "success"
STATUS_EMPTY = "empty"
STATUS_FAILED = "failed"


@dataclass
class FetchResult:
    """
    Outcome of fetching one feed.

    status: "success" (>=1 entry), "empty" (valid feed, 0 entries; not an
    error) or "failed" (network/parse failure). `fetched` counts raw entries;
    `invalid` counts entries that could not be normalised (missing title/url),
    so len(articles) == fetched - invalid.
    """

    feed_url: str
    source: str
    region: str
    status: str
    articles: List[Dict[str, Any]] = field(default_factory=list)
    fetched: int = 0
    invalid: int = 0
    errors: List[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return self.status != STATUS_FAILED


class RSSNewsScraper:
    """Stateless RSS client; one instance can be reused across feeds."""

    def __init__(self, request_timeout: int = 15) -> None:
        self._timeout = request_timeout

    # ------------------------------------------------------------------
    # Public
    # ------------------------------------------------------------------

    def fetch_feed(
        self,
        feed_url: str,
        source_label: Optional[str] = None,
        region: str = "kenya",
    ) -> FetchResult:
        """
        Fetch, parse and normalise one feed. Never raises for network/parse
        problems; they come back as status="failed" with `errors` populated.
        Source resolution: source_label -> feed title -> feed URL.
        """
        logger.info("RSS fetch started: url=%s", feed_url)

        try:
            content = self._download(feed_url)
        except requests.RequestException as exc:
            msg = f"RSS request failed for {feed_url}: {exc}"
            logger.error(msg)
            return FetchResult(feed_url, source_label or feed_url, region, STATUS_FAILED, errors=[msg])

        feed, parse_error = self._parse(content, feed_url)
        if feed is None:
            logger.error("RSS parse failed: %s", parse_error)
            return FetchResult(feed_url, source_label or feed_url, region, STATUS_FAILED, errors=[parse_error or "parse failure"])

        source = source_label or feed.get("feed", {}).get("title") or feed_url
        entries = feed.get("entries") or []

        if not entries:
            logger.warning("RSS feed returned 0 entries: url=%s", feed_url)
            return FetchResult(feed_url, source, region, STATUS_EMPTY)

        articles, invalid, errors = self._normalize_entries(entries, source)
        logger.info(
            "RSS fetch succeeded: source=%s entries=%d valid=%d invalid=%d",
            source, len(entries), len(articles), invalid,
        )
        return FetchResult(
            feed_url, source, region, STATUS_SUCCESS,
            articles=articles, fetched=len(entries), invalid=invalid, errors=errors,
        )

    # ------------------------------------------------------------------
    # HTTP + parsing
    # ------------------------------------------------------------------

    def _download(self, feed_url: str) -> bytes:
        """GET the feed. (5s connect, self._timeout read). Overridable in tests."""
        resp = requests.get(feed_url, headers=_FEED_HEADERS, timeout=(5, self._timeout))
        resp.raise_for_status()
        return resp.content

    @staticmethod
    def _parse(content: bytes, feed_url: str) -> Tuple[Optional[Any], Optional[str]]:
        """feedparser marks malformed feeds 'bozo' but keeps partial data; only fatal with no entries."""
        try:
            parsed = feedparser.parse(content)
        except Exception as exc:  # noqa: BLE001
            return None, f"feedparser raised for {feed_url}: {exc}"

        entries = parsed.get("entries", [])
        if parsed.get("bozo"):
            bozo = parsed.get("bozo_exception")
            if not entries:
                return None, f"feedparser could not parse {feed_url}: {bozo}"
            logger.warning("RSS feed partially parsed: url=%s error=%s entries=%d", feed_url, bozo, len(entries))
        return parsed, None

    # ------------------------------------------------------------------
    # Normalisation (NewsAPI-compatible shape)
    # ------------------------------------------------------------------

    def _normalize_entries(
        self, entries: list, source: str
    ) -> Tuple[List[Dict[str, Any]], int, List[str]]:
        articles: List[Dict[str, Any]] = []
        errors: List[str] = []
        invalid = 0

        for entry in entries:
            try:
                article = self._normalize_entry(entry, source)
            except Exception as exc:  # noqa: BLE001
                errors.append(f"Normalisation error for entry in source={source}: {exc}")
                invalid += 1
                continue
            if article is None:
                invalid += 1
                continue
            articles.append(article)

        return articles, invalid, errors

    def _normalize_entry(self, entry: Any, source: str) -> Optional[Dict[str, Any]]:
        """Return a NewsAPI-shaped dict, or None when title or URL is missing."""
        title = self._clean_str(entry.get("title") or entry.get("summary", ""))
        url = self._clean_str(entry.get("link") or entry.get("id", ""))
        if not title or not url:
            return None

        description = self._clean_str(entry.get("summary") or entry.get("description", ""))
        if description == title:
            description = None

        content_raw = entry.get("content")
        content: Optional[str] = None
        if content_raw and isinstance(content_raw, list):
            content = self._clean_str(content_raw[0].get("value", ""))

        published_at = self._parse_published(entry)

        return {
            "title": title,
            "description": description,
            "content": content,
            "url": url,
            "publishedAt": published_at.isoformat() if published_at else None,
            "source": {"id": None, "name": source},
        }

    @staticmethod
    def _parse_published(entry: Any) -> Optional[datetime]:
        """feedparser's published_parsed is UTC; convert to Nairobi-aware."""
        struct = entry.get("published_parsed") or entry.get("updated_parsed")
        if struct is None:
            return None
        try:
            return datetime(*struct[:6], tzinfo=timezone.utc).astimezone(NAIROBI_TZ)
        except Exception as exc:  # noqa: BLE001
            logger.debug("Could not parse published date: %s", exc)
            return None

    @staticmethod
    def _clean_str(value: object) -> Optional[str]:
        if not value:
            return None
        cleaned = (
            str(value).replace("\xa0", " ").replace("\u200b", "").replace("\ufeff", "").strip()
        )
        return cleaned or None