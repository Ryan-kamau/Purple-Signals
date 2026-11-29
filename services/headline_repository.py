"""
services/headline_repository.py

Persistence for Headline + ArticleSecurity rows.

Architectural position: NewsIngestionService -> HeadlineRepository -> MySQL.

Responsibility: URL hashing, duplicate detection (in-batch and against the DB),
mapping an enriched article dict to Headline columns, and atomic persistence.

Input contract: NewsAPI-shaped article dicts (title/description/content/url/
publishedAt/source) plus intelligence keys (keywords_detected, categories,
matched_keywords_count, impact_score, matched_tickers, url_hash). It knows
nothing about RSS, KeywordEngine or RelevanceFilter.

TRANSACTION OWNERSHIP: the caller owns the Session lifecycle (create/close).
`save()` owns commit/rollback of the work it does: on return the session has
no pending changes and is safe for the next feed. Existing-hash lookups only
read.

Database guard: Headline.url_hash is UNIQUE. App-level sets are an
optimisation; that constraint is the real protection against concurrent runs.
"""

import hashlib
import logging
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Dict, List, Optional, Set, Tuple
from zoneinfo import ZoneInfo

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError, SQLAlchemyError
from sqlalchemy.orm import Session

from models.article_security import ArticleSecurity
from models.headline_data import Headline

logger = logging.getLogger(__name__)

NAIROBI_TZ = ZoneInfo("Africa/Nairobi")

URL_CHUNK_SIZE: int = 500
_MYSQL_DUP_ENTRY = 1062


@dataclass
class SaveResult:
    """
    Outcome of save(). Invariant: saved + duplicates + failed == len(records).
    `saved`/`stored_ids` only ever describe COMMITTED rows.
    """

    saved: int = 0
    stored_ids: List[int] = field(default_factory=list)
    duplicates: int = 0  # confirmed URL-uniqueness violations (concurrent ingestion)
    failed: int = 0
    errors: List[str] = field(default_factory=list)


def _truncate(value: Optional[str], max_length: int) -> Optional[str]:
    if value is None:
        return None
    return value[:max_length].rstrip() if len(value) > max_length else value


def _parse_iso(value: Any) -> Optional[datetime]:
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str) and value.strip():
        try:
            parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
        except ValueError:
            return None
    else:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=NAIROBI_TZ)
    return parsed.astimezone(NAIROBI_TZ)


class HeadlineRepository:
    def __init__(self, session: Optional[Session], chunk_size: int = URL_CHUNK_SIZE) -> None:
        self._session = session
        self._chunk_size = chunk_size

    # ------------------------------------------------------------------
    # Hashing + dedup
    # ------------------------------------------------------------------

    @staticmethod
    def hash_url(url: str) -> str:
        """Stable fixed-length SHA-256 key for a URL of any length."""
        return hashlib.sha256(url.encode("utf-8")).hexdigest()

    @staticmethod
    def drop_batch_duplicates(articles: List[Dict[str, Any]]) -> Tuple[List[Dict[str, Any]], int]:
        """
        Remove repeated url_hash values within one batch. First occurrence wins
        (a later version of the same URL with different content is skipped).
        Needs article["url_hash"]. O(n) time, O(n) space; order preserved.
        """
        seen: Set[str] = set()
        unique: List[Dict[str, Any]] = []
        for article in articles:
            h = article["url_hash"]
            if h in seen:
                continue
            seen.add(h)
            unique.append(article)
        return unique, len(articles) - len(unique)

    def drop_existing(self, articles: List[Dict[str, Any]]) -> Tuple[List[Dict[str, Any]], int]:
        """
        Remove articles whose hash is already stored. One chunked query per
        `chunk_size` candidate hashes (never one per article, never a table
        scan). Raises SQLAlchemyError on lookup failure; the caller decides.
        """
        existing = self.existing_hashes([a["url_hash"] for a in articles])
        new = [a for a in articles if a["url_hash"] not in existing]
        return new, len(articles) - len(new)

    def existing_hashes(self, hashes: List[str]) -> Set[str]:
        """Subset of `hashes` already in headlines. Read-only."""
        if not hashes:
            return set()
        unique = list(dict.fromkeys(hashes))
        existing: Set[str] = set()
        for start in range(0, len(unique), self._chunk_size):
            chunk = unique[start:start + self._chunk_size]
            existing.update(
                self._session.scalars(select(Headline.url_hash).where(Headline.url_hash.in_(chunk))).all()
            )
        return existing

    # ------------------------------------------------------------------
    # Record mapping
    # ------------------------------------------------------------------

    def build_headline_dict(self, article: Dict[str, Any]) -> Dict[str, Any]:
        """Map an enriched article to Headline columns (lists -> comma-joined strings)."""
        keywords = article.get("keywords_detected") or []
        categories = article.get("categories") or []

        source_field = article.get("source")
        if isinstance(source_field, dict):
            source_name = source_field.get("name") or source_field.get("id") or "Unknown"
        else:
            source_name = str(source_field) if source_field else "Unknown"

        url = article.get("url") or ""
        return {
            "source": _truncate(source_name, 255),
            "headline": _truncate(article.get("title") or "Untitled", 1000),
            "description": article.get("description"),
            "content": article.get("content"),
            "url": url,
            "url_hash": article.get("url_hash") or self.hash_url(url),  # reuse; hash once
            "published_at": _parse_iso(article.get("publishedAt")),
            "timestamp": datetime.now(NAIROBI_TZ),
            "keywords_detected": ", ".join(keywords) if keywords else None,
            "categories": ", ".join(categories) if categories else None,
            "matched_keywords_count": article.get("matched_keywords_count") or 0,
            "impact_score": article.get("impact_score") or 0,
            "sentiment_score": None,  # scored separately by SentimentAnalyzer
            "matched_tickers": tuple(article.get("matched_tickers") or ()),
        }

    # ------------------------------------------------------------------
    # Persistence
    # ------------------------------------------------------------------

    def save(self, records: List[Dict[str, Any]]) -> SaveResult:
        """
        Persist records from build_headline_dict(). Each headline and its
        ArticleSecurity rows are flushed together and committed in the same
        transaction, so they are atomic.

        Fast path: one bulk transaction. If it hits an IntegrityError the whole
        transaction is rolled back and each record is retried inside its own
        savepoint, so one bad row cannot sink the rest. Only a confirmed
        url_hash uniqueness violation counts as a duplicate; any other
        IntegrityError counts as failed. Never raises; never reports
        rolled-back rows as saved.
        """
        if not records:
            return SaveResult()
        try:
            return self._bulk_insert(records)
        except IntegrityError:
            self.rollback_safely()
            return self._insert_row_by_row(records)
        except Exception as exc:  # noqa: BLE001
            self.rollback_safely()
            msg = f"Database bulk insert failed: {exc}"
            logger.error(msg)
            return SaveResult(failed=len(records), errors=[msg])

    def _bulk_insert(self, records: List[Dict[str, Any]]) -> SaveResult:
        objects: List[Headline] = []
        ticker_groups: List[Tuple[str, ...]] = []
        for record in records:
            data = dict(record)
            ticker_groups.append(tuple(dict.fromkeys(data.pop("matched_tickers", ()))))
            objects.append(Headline(**data))

        self._session.add_all(objects)
        self._session.flush()  # assigns ids
        self._session.add_all(
            ArticleSecurity(article_id=obj.id, ticker=ticker)
            for obj, tickers in zip(objects, ticker_groups)
            for ticker in tickers
        )
        ids = [obj.id for obj in objects]
        self._session.commit()
        return SaveResult(saved=len(objects), stored_ids=ids)

    def _insert_row_by_row(self, records: List[Dict[str, Any]]) -> SaveResult:
        result = SaveResult()
        staged_ids: List[int] = []

        for record in records:
            data = dict(record)
            tickers = tuple(dict.fromkeys(data.pop("matched_tickers", ())))
            try:
                with self._session.begin_nested():  # savepoint
                    obj = Headline(**data)
                    self._session.add(obj)
                    self._session.flush()
                    self._session.add_all(ArticleSecurity(article_id=obj.id, ticker=t) for t in tickers)
                    self._session.flush()
                staged_ids.append(obj.id)
            except IntegrityError as exc:
                if self.is_duplicate_url(exc):
                    result.duplicates += 1
                    logger.info("Concurrent duplicate skipped: url=%s", data.get("url"))
                else:
                    result.failed += 1
                    result.errors.append(f"Integrity error for {data.get('url')}: {exc.orig}")
            except Exception as exc:  # noqa: BLE001
                result.failed += 1
                result.errors.append(f"Insert failed for {data.get('url')}: {exc}")

        try:
            self._session.commit()
        except Exception as exc:  # noqa: BLE001
            self.rollback_safely()
            msg = f"Commit failed: {exc}"
            logger.error(msg)
            result.failed += len(staged_ids)  # nothing staged survived
            result.errors.append(msg)
            return result

        result.saved = len(staged_ids)
        result.stored_ids = staged_ids
        return result

    @staticmethod
    def is_duplicate_url(exc: IntegrityError) -> bool:
        """
        True only for a MySQL duplicate-entry (1062) on the url_hash unique
        index. FK violations, NOT NULL violations and duplicate
        ArticleSecurity keys are NOT URL duplicates. MySQL-specific: relies on
        the index name containing 'url_hash'.
        """
        orig = getattr(exc, "orig", None)
        code = orig.args[0] if orig is not None and orig.args else None
        return code == _MYSQL_DUP_ENTRY and "url_hash" in str(orig).lower()

    def rollback_safely(self) -> None:
        """Roll back without masking the original error; leaves the session reusable."""
        try:
            self._session.rollback()
        except Exception as exc:  # noqa: BLE001
            logger.error("Session rollback failed: %s", exc)