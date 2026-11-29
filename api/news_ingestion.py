"""
api/news_ingestion.py

FastAPI router: news ingestion endpoints (WRITE side).

    HTTP -> Router -> NewsIngestionService -> (RSSNewsScraper, HeadlineRepository,
                                               KeywordEngine, RelevanceFilter) -> DB

Thin layer: validates requests, builds the service with an injected session,
delegates, and sums statistics. Fetching, dedup (before enrichment), company
detection, enrichment, relevance filtering and persistence all live in
NewsIngestionService. Failed feeds are reported as success=False inside a 200
response (unchanged convention).

Mount in main.py:
    from api import news_ingestion
    app.include_router(news_ingestion.router)
"""

import logging
from datetime import datetime
from typing import Literal
from zoneinfo import ZoneInfo

from fastapi import APIRouter, Depends, HTTPException, status
from pydantic import BaseModel, Field, HttpUrl
from sqlalchemy.orm import Session

from database.session import get_db
from schemas.headline import IngestionResponse
from scrapers.rss_news import DEFAULT_FEEDS
from services.news_ingestion_service import NewsIngestionService

logger = logging.getLogger(__name__)

NAIROBI_TZ = ZoneInfo("Africa/Nairobi")

router = APIRouter(
    prefix="/news",
    tags=["news Intelligence Ingestion"],
)


# ---------------------------------------------------------------------------
# Feed sub-registries (derived from DEFAULT_FEEDS)
# ---------------------------------------------------------------------------

def _kenya_feeds() -> list[dict[str, str]]:
    return [f for f in DEFAULT_FEEDS if f.get("region", "kenya").lower() == "kenya"]


def _global_feeds() -> list[dict[str, str]]:
    return [f for f in DEFAULT_FEEDS if f.get("region", "kenya").lower() == "global"]


def _label_region(label: str) -> str:
    for feed in DEFAULT_FEEDS:
        if feed.get("label") == label:
            return feed.get("region", "kenya").lower()
    return "other"


def _resolve_region(url: str, label: str | None, requested_region: str | None) -> str:
    """Resolve region from an explicit request or the default feed registry."""
    if requested_region is not None:
        return requested_region.lower()

    for feed in DEFAULT_FEEDS:
        if feed.get("url") == url or (label is not None and feed.get("label") == label):
            return feed.get("region", "kenya").lower()

    return "kenya"


# ---------------------------------------------------------------------------
# Request / response models
# ---------------------------------------------------------------------------

class FeedIngestRequest(BaseModel):
    """Request body for ingesting a single named feed."""

    url: HttpUrl = Field(
        ...,
        description="RSS/Atom feed URL",
        examples=["https://www.standardmedia.co.ke/rss/business.php"],
    )
    label: str | None = Field(
        default=None,
        description=(
            "Human-readable source name stored on each ingested headline. "
            "Falls back to the feed's own title or URL when omitted."
        ),
        examples=["The Standard Business"],
    )
    region: Literal["kenya", "global"] | None = Field(
        default=None,
        description=(
            "Optional region override. When omitted, the configured feed "
            "registry is used; unknown feeds default to Kenya."
        ),
        examples=["kenya", "global"],
    )


class AggregateIngestionResponse(BaseModel):
    """Rolled-up metrics for a multi-feed run, plus per-feed results."""

    feeds_run: int = Field(..., description="Total number of feeds attempted.")
    feeds_succeeded: int = Field(..., description="Feeds that returned success=True.")
    feeds_failed: int = Field(..., description="Feeds that returned success=False.")
    total_fetched: int = Field(..., description="Raw articles received across all feeds.")
    total_saved: int = Field(..., description="New articles committed to the database.")
    total_duplicates: int = Field(..., description="Articles skipped because the URL already existed (batch or DB).")
    total_invalid: int = Field(..., description="Articles failing normalisation/required-field validation only.")
    total_rejected: int = Field(0, description="Valid, unique articles rejected by the relevance filter.")
    total_failed: int = Field(0, description="Articles lost to operational (processing/persistence) failures.")
    fallback_feeds: int = Field(..., description="Number of feeds that fell back to synthetic articles.")
    processed_at: datetime = Field(..., description="Timestamp when the run completed.")
    results: list[IngestionResponse] = Field(..., description="Per-feed results in order of execution.")


class FeedRegistryEntry(BaseModel):
    label: str
    url: str
    region: str = Field(..., description="'kenya' | 'global'")


class FeedRegistryResponse(BaseModel):
    total: int
    kenya_feeds: int
    global_feeds: int
    feeds: list[FeedRegistryEntry]


class RSSHealthResponse(BaseModel):
    service: str
    status: str
    configured_feeds: int
    kenya_feeds: int
    global_feeds: int
    timestamp: datetime


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _get_service(db: Session = Depends(get_db)) -> NewsIngestionService:
    """FastAPI dependency: NewsIngestionService bound to the request session."""
    return NewsIngestionService(db)


def _aggregate(results: list[IngestionResponse]) -> AggregateIngestionResponse:
    """Sum per-feed IngestionResponse objects into aggregate metrics."""
    return AggregateIngestionResponse(
        feeds_run=len(results),
        feeds_succeeded=sum(1 for r in results if r.success),
        feeds_failed=sum(1 for r in results if not r.success),
        total_fetched=sum(r.fetched for r in results),
        total_saved=sum(r.saved for r in results),
        total_duplicates=sum(r.duplicates for r in results),
        total_invalid=sum(r.invalid for r in results),
        total_rejected=sum(r.rejected for r in results),
        total_failed=sum(r.failed for r in results),
        fallback_feeds=sum(1 for r in results if r.fallback_used),
        processed_at=datetime.now(NAIROBI_TZ),
        results=results,
    )


def _run_feeds(feeds: list[dict[str, str]], service: NewsIngestionService) -> list[IngestionResponse]:
    """Run NewsIngestionService.ingest_all_feeds() for a specific feed list."""
    return service.ingest_all_feeds(feeds)


def _ingest_one(body: FeedIngestRequest, service: NewsIngestionService) -> IngestionResponse:
    url_str = str(body.url)
    region = _resolve_region(url_str, body.label, body.region)
    logger.info("News ingest request: url=%s label=%s region=%s", url_str, body.label, region)
    result = service.ingest_feed(feed_url=url_str, source_label=body.label, region=region)
    logger.info(
        "News ingest complete: url=%s success=%s saved=%d duplicates=%d invalid=%d rejected=%d failed=%d",
        url_str, result.success, result.saved, result.duplicates,
        result.invalid, result.rejected, result.failed,
    )
    return result


# ---------------------------------------------------------------------------
# Endpoints
# ---------------------------------------------------------------------------

@router.post(
    "/ingest",
    response_model=IngestionResponse,
    status_code=status.HTTP_200_OK,
    summary="Ingest a single RSS feed by URL",
    description=(
        "Fetches the feed, drops duplicates (in-batch and already-stored) BEFORE "
        "any intelligence work, then detects companies, enriches keywords, applies "
        "the relevance filter and persists new articles. Statistics: "
        "fetched = invalid + duplicates + rejected + saved + failed. "
        "success=False means an operational failure; partial counts are preserved."
    ),
)
def ingest_feed(
    body: FeedIngestRequest,
    service: NewsIngestionService = Depends(_get_service),
) -> IngestionResponse:
    """Trigger ingestion for a single RSS feed."""
    return _ingest_one(body, service)


@router.post(
    "/ingest/all",
    response_model=AggregateIngestionResponse,
    status_code=status.HTTP_200_OK,
    summary="Ingest all configured RSS feeds",
    description=(
        "Runs every feed in the default registry (Kenyan + global) sequentially. "
        "A failing feed does not stop the others. Returns per-feed results and totals."
    ),
)
def ingest_all_feeds(
    service: NewsIngestionService = Depends(_get_service),
) -> AggregateIngestionResponse:
    """Trigger ingestion for every feed in the default registry."""
    logger.info("News ingest/all started: feeds=%d", len(DEFAULT_FEEDS))
    aggregate = _aggregate(_run_feeds(DEFAULT_FEEDS, service))
    logger.info(
        "News ingest/all complete: feeds_run=%d saved=%d failed_feeds=%d",
        aggregate.feeds_run, aggregate.total_saved, aggregate.feeds_failed,
    )
    return aggregate


@router.post(
    "/ingest/kenya",
    response_model=AggregateIngestionResponse,
    status_code=status.HTTP_200_OK,
    summary="Ingest Kenyan news sources only",
    description=(
        "Runs only the Kenya-specific feeds: Business Daily Africa, Nation Business, "
        "The Standard Business, Capital FM Business. Fast local-market refresh."
    ),
)
def ingest_kenya_feeds(
    service: NewsIngestionService = Depends(_get_service),
) -> AggregateIngestionResponse:
    """Trigger ingestion for Kenyan-only news sources."""
    feeds = _kenya_feeds()
    if not feeds:
        logger.error("No Kenyan feeds found in DEFAULT_FEEDS — check region values in scrapers/rss_news.py")
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Kenyan feed registry is empty. Check DEFAULT_FEEDS configuration.",
        )

    logger.info("News ingest/kenya started: feeds=%d", len(feeds))
    aggregate = _aggregate(_run_feeds(feeds, service))
    logger.info("News ingest/kenya complete: saved=%d failed=%d", aggregate.total_saved, aggregate.feeds_failed)
    return aggregate


@router.post(
    "/ingest/global",
    response_model=AggregateIngestionResponse,
    status_code=status.HTTP_200_OK,
    summary="Ingest global macro news sources only",
    description=(
        "Runs only the global macro feeds in DEFAULT_FEEDS. Global articles must "
        "pass the stricter relevance gate."
    ),
)
def ingest_global_feeds(
    service: NewsIngestionService = Depends(_get_service),
) -> AggregateIngestionResponse:
    """Trigger ingestion for global macro news sources."""
    feeds = _global_feeds()
    if not feeds:
        logger.error("No global feeds found in DEFAULT_FEEDS — check region values in scrapers/rss_news.py")
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Global feed registry is empty. Check DEFAULT_FEEDS configuration.",
        )

    logger.info("News ingest/global started: feeds=%d", len(feeds))
    aggregate = _aggregate(_run_feeds(feeds, service))
    logger.info("News ingest/global complete: saved=%d failed=%d", aggregate.total_saved, aggregate.feeds_failed)
    return aggregate


@router.post(
    "/ingest/custom",
    response_model=IngestionResponse,
    status_code=status.HTTP_200_OK,
    summary="Ingest an arbitrary RSS feed not in the default registry",
    description=(
        "Accepts any valid RSS/Atom URL. Same pipeline and statistics as POST "
        "/news/ingest; provided as a distinct endpoint for one-off sources."
    ),
)
def ingest_custom_feed(
    body: FeedIngestRequest,
    service: NewsIngestionService = Depends(_get_service),
) -> IngestionResponse:
    """Ingest an arbitrary RSS/Atom feed."""
    return _ingest_one(body, service)


# ---------------------------------------------------------------------------
# Read endpoints (no DB writes)
# ---------------------------------------------------------------------------

@router.get(
    "/health",
    response_model=RSSHealthResponse,
    status_code=status.HTTP_200_OK,
    summary="RSS ingestion service health check",
    description=(
        "Operational status and configured feed counts. Does not touch the "
        "database or make external HTTP calls."
    ),
)
def health() -> RSSHealthResponse:
    """Liveness probe for the news ingestion subsystem."""
    return RSSHealthResponse(
        service="rss_news_ingestor",
        status="healthy",
        configured_feeds=len(DEFAULT_FEEDS),
        kenya_feeds=len(_kenya_feeds()),
        global_feeds=len(_global_feeds()),
        timestamp=datetime.now(NAIROBI_TZ),
    )


@router.get(
    "/feeds",
    response_model=FeedRegistryResponse,
    status_code=status.HTTP_200_OK,
    summary="Return the configured RSS feed registry",
    description="Lists every configured feed with label, URL and region tag.",
)
def get_feed_registry() -> FeedRegistryResponse:
    """Return the full RSS feed registry with region annotations."""
    entries = [
        FeedRegistryEntry(
            label=feed["label"],
            url=feed["url"],
            region=feed.get("region", "kenya").lower(),
        )
        for feed in DEFAULT_FEEDS
    ]

    return FeedRegistryResponse(
        total=len(entries),
        kenya_feeds=len(_kenya_feeds()),
        global_feeds=len(_global_feeds()),
        feeds=entries,
    )