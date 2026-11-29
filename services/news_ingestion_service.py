"""
services/news_ingestion_service.py

Orchestrates news ingestion.
Pipeline:  RSSNewsScraper -> [validate, hash, dedup] -> company detection ->
           KeywordEngine -> RelevanceFilter -> HeadlineRepository -> IngestionResponse

Order matters: duplicates are removed BEFORE any intelligence work, so
already-stored articles cost one hash + one set lookup. Company detection runs
before keyword enrichment so ticker context exists when enrichment runs.

Source-independent core: process_articles() takes NewsAPI-shaped dicts, so
NewsAPI or any other provider can reuse it. ingest_feed() is just
scrape + process_articles().

Dependencies are injected; engines/scraper/repository are built once per
service instance and reused across all feeds in a run. The caller owns the
Session lifecycle.

Early dedup uses first-occurrence semantics: a later edit of an already-stored
URL is skipped. No semantic/fuzzy dedup here; no sentiment (sentiment_score
stays NULL).

Accounting (mutually exclusive):
    fetched == invalid + duplicates + rejected + saved + failed
"""

import logging
import time
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo

from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from intelligence.keywords_engine import KeywordEngine
from intelligence.relevance_filter import RelevanceFilter
from schemas.headline import IngestionResponse
from scrapers.rss_news import DEFAULT_FEEDS, STATUS_FAILED, RSSNewsScraper
from services.headline_repository import HeadlineRepository, SaveResult

logger = logging.getLogger(__name__)

NAIROBI_TZ = ZoneInfo("Africa/Nairobi")


class NewsIngestionService:
    def __init__(
        self,
        session: Optional[Session] = None,
        scraper: Optional[RSSNewsScraper] = None,
        keyword_engine: Optional[KeywordEngine] = None,
        relevance_filter: Optional[RelevanceFilter] = None,
        repository: Optional[HeadlineRepository] = None,
        request_timeout: int = 15,
    ) -> None:
        """`session` is only needed when no `repository` is injected."""
        self._scraper = scraper or RSSNewsScraper(request_timeout=request_timeout)
        self._keywords = keyword_engine or KeywordEngine()
        self._relevance = relevance_filter or RelevanceFilter()
        self._repo = repository or HeadlineRepository(session)

    # ------------------------------------------------------------------
    # Public
    # ------------------------------------------------------------------

    def ingest_feed(
        self, feed_url: str, source_label: Optional[str] = None, region: str = "kenya"
    ) -> IngestionResponse:
        """Fetch and process one feed. Fetch failure -> success=False with zero counts."""
        fetch = self._scraper.fetch_feed(feed_url, source_label, region)

        if fetch.status == STATUS_FAILED:
            return self._response(feed_url, ok=False, errors=fetch.errors)

        return self.process_articles(
            fetch.articles,
            endpoint=feed_url,
            is_local=(region == "kenya"),
            fetched=fetch.fetched,
            invalid=fetch.invalid,
            errors=fetch.errors,
        )

    def ingest_all_feeds(self, feeds: Optional[List[Dict[str, str]]] = None) -> List[IngestionResponse]:
        """
        Ingest every feed (default registry unless given), sequentially. One
        feed failing never stops the rest; the session is rolled back so the
        next feed starts clean.
        """
        results: List[IngestionResponse] = []
        for feed in feeds or DEFAULT_FEEDS:
            url = feed.get("url", "")
            if not url:
                logger.warning("Skipping feed with missing URL: %s", feed)
                continue
            try:
                results.append(self.ingest_feed(url, feed.get("label"), feed.get("region", "kenya")))
            except Exception as exc:  # noqa: BLE001
                logger.exception("Unexpected failure ingesting %s", url)
                self._repo.rollback_safely()
                results.append(self._response(url, ok=False, errors=[f"Unexpected error: {exc}"]))

        logger.info(
            "All feeds complete: feeds=%d fetched=%d saved=%d",
            len(results), sum(r.fetched for r in results), sum(r.saved for r in results),
        )
        return results

    def process_articles(
        self,
        articles: List[Dict[str, Any]],
        *,
        endpoint: str,
        is_local: bool,
        fetched: Optional[int] = None,
        invalid: int = 0,
        errors: Optional[List[str]] = None,
    ) -> IngestionResponse:
        """
        Source-independent pipeline over NewsAPI-shaped article dicts.

        Args:
            articles: normalised articles (mutated: url_hash etc. are added).
            endpoint: label echoed in the response.
            is_local: passed to RelevanceFilter (local vs global gate).
            fetched:  raw count received; defaults to len(articles) + invalid.
            invalid:  articles already rejected upstream (normalisation).
            errors:   upstream non-fatal messages.

        Returns an IngestionResponse; never raises for DB/enrichment failures.
        Counts already known (fetched/invalid/duplicates) survive later failures.
        """
        start = time.monotonic()
        errors = list(errors or [])
        fetched = len(articles) + invalid if fetched is None else fetched

        # 1-3. required fields + hash once
        valid: List[Dict[str, Any]] = []
        for article in articles:
            if isinstance(article, dict) and article.get("title") and article.get("url"):
                article["url_hash"] = self._repo.hash_url(article["url"])
                valid.append(article)
            else:
                invalid += 1

        # 4. in-batch dedup (set)
        unique, batch_dups = self._repo.drop_batch_duplicates(valid)

        # 5. DB dedup (chunked IN)
        try:
            new, db_dups = self._repo.drop_existing(unique)
        except SQLAlchemyError as exc:
            self._repo.rollback_safely()
            msg = f"Dedup lookup failed: {exc}"
            logger.error(msg)
            return self._response(
                endpoint, ok=False, fetched=fetched, invalid=invalid,
                duplicates=batch_dups, failed=len(unique), errors=errors + [msg],
            )
        duplicates = batch_dups + db_dups

        if not new:
            return self._finish(endpoint, start, True, fetched, invalid, duplicates, 0, SaveResult(), errors)

        # 6-9. company context -> enrichment -> relevance -> ORM-ready records
        try:
            records, rejected = self._enrich_and_filter(new, is_local)
        except Exception as exc:  # noqa: BLE001
            msg = f"Enrichment/filtering failed: {exc}"
            logger.exception(msg)
            return self._response(
                endpoint, ok=False, fetched=fetched, invalid=invalid,
                duplicates=duplicates, failed=len(new), errors=errors + [msg],
            )

        # 10. persist
        save = self._repo.save(records)
        duplicates += save.duplicates
        errors.extend(save.errors)
        return self._finish(endpoint, start, save.failed == 0, fetched, invalid, duplicates, rejected, save, errors)

    # ------------------------------------------------------------------
    # Internals
    # ------------------------------------------------------------------

    def _enrich_and_filter(
        self, articles: List[Dict[str, Any]], is_local: bool
    ) -> Tuple[List[Dict[str, Any]], int]:
        """
        Ticker context is stored on each article dict (`detected_tickers`)
        BEFORE enrichment, so alignment survives batching by construction
        (it travels with the dict, not in a parallel list). The supplied
        KeywordEngine does not read this key yet; RelevanceFilter stays the
        authority for `matched_tickers`.
        """
        for article in articles:
            scope = f"{article['title']} {article.get('description') or ''}"
            article["detected_tickers"] = self._relevance.find_tickers(scope)

        enriched = self._keywords.enrich_articles(articles)
        if len(enriched) != len(articles):
            raise RuntimeError("KeywordEngine changed batch length; company context would misalign.")

        records: List[Dict[str, Any]] = []
        rejected = 0
        for article in enriched:
            decision = self._relevance.evaluate(article, is_local=is_local)
            if not decision.keep:
                rejected += 1
                continue
            article["relevance_tier"] = decision.tier
            article["matched_tickers"] = decision.tickers
            records.append(self._repo.build_headline_dict(article))
        return records, rejected

    def _finish(self, endpoint, start, ok, fetched, invalid, duplicates, rejected, save: SaveResult, errors):
        logger.info(
            "Ingest complete: url=%s fetched=%d saved=%d duplicates=%d invalid=%d rejected=%d failed=%d (%.3fs)",
            endpoint, fetched, save.saved, duplicates, invalid, rejected, save.failed, time.monotonic() - start,
        )
        return self._response(
            endpoint, ok=ok, fetched=fetched, saved=save.saved, duplicates=duplicates,
            invalid=invalid, rejected=rejected, failed=save.failed,
            stored_ids=save.stored_ids, errors=errors,
        )

    @staticmethod
    def _response(
        endpoint: str, *, ok: bool, fetched: int = 0, saved: int = 0, duplicates: int = 0,
        invalid: int = 0, rejected: int = 0, failed: int = 0,
        stored_ids: Optional[List[int]] = None, errors: Optional[List[str]] = None,
    ) -> IngestionResponse:
        errors = errors or []
        if fetched != invalid + duplicates + rejected + saved + failed:
            logger.warning(
                "Accounting mismatch for %s: fetched=%d invalid=%d dup=%d rejected=%d saved=%d failed=%d",
                endpoint, fetched, invalid, duplicates, rejected, saved, failed,
            )
        return IngestionResponse(
            success=ok,
            endpoint=endpoint,
            fetched=fetched,
            saved=saved,
            duplicates=duplicates,
            invalid=invalid,
            rejected=rejected,
            failed=failed,
            errors=errors,
            fallback_used=False,
            processed_at=datetime.now(NAIROBI_TZ),
            stored_ids=stored_ids or [],
            error=None if ok else (errors[0] if errors else "Ingestion failed."),
        )