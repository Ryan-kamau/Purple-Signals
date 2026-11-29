
"""
Ingestion scheduler: market data refresh + RSS headline ingestion.
Triggered by Windows Task Scheduler via scripts/run_ingestion.bat.
Sentiment scoring lives in scripts/sentiment_scheduler.py.

RSS retries: run_step() retries the WHOLE rss step, which refetches feeds that
already succeeded. Already-stored articles are skipped by early URL-hash dedup
before any enrichment, so retries do not duplicate rows or repeat intelligence
work (they only repeat the HTTP fetches and one hash lookup).
"""

import logging
import sys

from database.session import SessionLocal
from services.news_ingestion_service import NewsIngestionService
from services.market_service import MarketService
from services.feature_service.MarketcalculatorService import MarketCalculatorService

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(message)s",
)
logger = logging.getLogger(__name__)


def refresh_market(db) -> None:
    result = MarketService(db).get_all_market_data()
    logger.info(
        "Market refresh complete: total=%d saved=%d skipped=%d source=%s",
        result.total, result.saved, result.skipped, result.source,
    )


def ingest_rss(db) -> None:
    results = NewsIngestionService(db).ingest_all_feeds()
    failed_feeds = [r for r in results if not r.success]
    logger.info(
        "RSS ingestion complete: attempted=%d succeeded=%d failed=%d | fetched=%d saved=%d "
        "duplicates=%d invalid=%d rejected=%d failed_articles=%d",
        len(results),
        len(results) - len(failed_feeds),
        len(failed_feeds),
        sum(r.fetched for r in results),
        sum(r.saved for r in results),
        sum(r.duplicates for r in results),
        sum(r.invalid for r in results),
        sum(r.rejected for r in results),
        sum(r.failed for r in results),
    )
    for r in failed_feeds:
        logger.error("Feed failed: %s | %s", r.endpoint, r.error)
    if failed_feeds:
        # Raise AFTER logging so run_step() sees the failure and retries.
        raise RuntimeError(f"{len(failed_feeds)} of {len(results)} RSS feed(s) failed.")

def calculate_features(db) -> None:
    result = MarketCalculatorService(db).process_recent(sessions=30)
    logger.info(
        "Feature calculation complete: status=%s tickers=%d inserted=%d "
        "updated=%d skipped=%d",
        result["status"], result["tickers_processed"],
        result["rows_inserted"], result["rows_updated"], result["rows_skipped"],
    )
    if result["status"] == "failed":
        # Surface persistence failures so Task Scheduler shows a non-zero exit.
        raise RuntimeError(f"Feature calculation failed: {result['errors'][-1]}")

import time

def run_step(name: str, fn) -> bool:
    """Run a step with up to 3 attempts; failures never block the next step."""
    for attempt in range(1, 4):
        logger.info(
            "Step started: %s | attempt %d/3",
            name,
            attempt,
        )

        db = SessionLocal()
        try:
            fn(db)

            logger.info(
                "Step succeeded: %s | attempt %d/3",
                name,
                attempt,
            )
            return True

        except Exception as e:
            logger.exception(
                "Step failed: %s | attempt %d/3 | Error: %s",
                name,
                attempt,
                e,
            )

            if attempt < 3:
                logger.info(
                    "Retrying %s in 5 minutes...",
                    name,
                )
                time.sleep(300)

        finally:
            db.close()

    logger.error(
        "Step permanently failed after 3 attempts: %s",
        name,
    )
    return False


def main() -> int:
    ok = [
        run_step("market_refresh", refresh_market),
        run_step("rss_ingestion", ingest_rss),
        run_step("market_features", calculate_features),
    ]
    return 0 if all(ok) else 1


if __name__ == "__main__":
    sys.exit(main())