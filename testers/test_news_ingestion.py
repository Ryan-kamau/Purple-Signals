"""
testers/test_news_ingestion.py

Standalone tester for the RSS refactor (scraper, repository, service, router
aggregate, scheduler retry). Plain script, [PASS]/[FAIL] counters, no pytest.

    TEST_DATABASE_URL=mysql+pymysql://user:pw@localhost/purple_signals_test \
        python -m testers.test_news_ingestion

Sections A-F use fakes (no DB writes). Section G writes to TEST_DATABASE_URL
and DROPS/RECREATES only headlines + article_securities there. The guard
refuses to run unless that DB ends in `_test` and differs from DATABASE_URL.
"""

import os
import sys

from testers.test_db_safety import require_test_database

TEST_URL = require_test_database()
os.environ["DATABASE_URL"] = TEST_URL  # before any project import

from datetime import datetime  # noqa: E402
from zoneinfo import ZoneInfo  # noqa: E402

import requests  # noqa: E402
from sqlalchemy import create_engine, func, select  # noqa: E402
from sqlalchemy.exc import OperationalError  # noqa: E402
from sqlalchemy.orm import sessionmaker  # noqa: E402

from database.base import Base  # noqa: E402
from intelligence.keywords_engine import KeywordEngine  # noqa: E402
from intelligence.relevance_filter import RelevanceFilter  # noqa: E402
from models.article_security import ArticleSecurity  # noqa: E402
from models.headline_data import Headline  # noqa: E402
from schemas.headline import IngestionResponse  # noqa: E402
from scrapers.rss_news import FetchResult, RSSNewsScraper  # noqa: E402
from services.headline_repository import HeadlineRepository, SaveResult  # noqa: E402
from services.news_ingestion_service import NewsIngestionService  # noqa: E402

_PASS = _FAIL = 0


def check(cond: bool, msg: str) -> bool:
    global _PASS, _FAIL
    if cond:
        _PASS += 1
        print(f"[PASS] {msg}")
    else:
        _FAIL += 1
        print(f"[FAIL] {msg}")
    return cond


def section(t: str) -> None:
    print("\n" + "-" * 70 + f"\n{t}\n" + "-" * 70)


def art(url, title="Cat video goes viral", desc=None):
    return {"title": title, "description": desc, "content": None, "url": url,
            "publishedAt": None, "source": {"id": None, "name": "T"}}


def invariant(r: IngestionResponse) -> bool:
    return r.fetched == r.invalid + r.duplicates + r.rejected + r.saved + r.failed


# ---------------------------------------------------------------------------
# Fakes / spies
# ---------------------------------------------------------------------------
class FakeScraper(RSSNewsScraper):
    def __init__(self, result): super().__init__(); self.result = result
    def fetch_feed(self, *a, **k): return self.result


class SpyKeywords(KeywordEngine):
    def __init__(self): super().__init__(); self.seen = []
    def enrich_articles(self, articles):
        self.seen += [a["url"] for a in articles]
        return super().enrich_articles(articles)


class SpyRelevance(RelevanceFilter):
    def __init__(self): super().__init__(); self.scanned = []
    def find_tickers(self, text):
        self.scanned.append(text)
        return super().find_tickers(text)


class FakeRepo(HeadlineRepository):
    def __init__(self, existing=(), fail_lookup=False, save_result=None):
        super().__init__(None)
        self.existing, self.fail_lookup, self.save_result = set(existing), fail_lookup, save_result
        self.saved_records = []
    def existing_hashes(self, hashes):
        if self.fail_lookup:
            raise OperationalError("SELECT", {}, Exception("lookup down"))
        return {h for h in hashes if h in self.existing}
    def save(self, records):
        self.saved_records += records
        return self.save_result or SaveResult(saved=len(records), stored_ids=list(range(1, len(records) + 1)))
    def rollback_safely(self): pass


def svc(articles, repo=None, invalid=0, kw=None, rel=None):
    kw, rel = kw or SpyKeywords(), rel or SpyRelevance()
    repo = repo or FakeRepo()
    fetch = FetchResult("u", "T", "kenya", "success", articles=articles,
                        fetched=len(articles) + invalid, invalid=invalid)
    return NewsIngestionService(scraper=FakeScraper(fetch), keyword_engine=kw,
                                relevance_filter=rel, repository=repo), kw, rel, repo


# ---------------------------------------------------------------------------
def test_scraper() -> None:
    section("A. Scraper without a database")
    xml = (b'<rss version="2.0"><channel><title>Feed T</title>'
           b"<item><title>Safaricom profit up</title><link>https://x/1</link></item>"
           b"<item><title>No link here</title></item></channel></rss>")

    class S(RSSNewsScraper):
        def _download(self, url): return xml

    r = S().fetch_feed("https://f", None, "kenya")
    check(r.status == "success" and r.fetched == 2 and r.invalid == 1 and len(r.articles) == 1,
          "missing-URL entry counted invalid; valid one normalised")
    check(r.source == "Feed T" and r.articles[0]["source"]["name"] == "Feed T", "source resolved from feed title")
    check(S().fetch_feed("https://f", "Label").source == "Label", "explicit label wins")

    class Boom(RSSNewsScraper):
        def _download(self, url): raise requests.ConnectionError("down")

    r = Boom().fetch_feed("https://f")
    check(r.status == "failed" and not r.ok and r.errors, "fetch failure -> status failed")

    class Empty(RSSNewsScraper):
        def _download(self, url): return b'<rss version="2.0"><channel><title>x</title></channel></rss>'

    check(Empty().fetch_feed("https://f").status == "empty", "empty feed -> status empty")


def test_service_flow() -> None:
    section("B. Dedup before intelligence, ordering, company alignment")
    batch = [
        art("https://x/1", "Safaricom profit rises"),
        art("https://x/1", "Safaricom profit rises (dup)"),
        art("https://x/2", "KCB Group loan growth"),   # already in DB
        art("https://x/3", "Equity Group dividend"),
    ]
    repo = FakeRepo(existing={HeadlineRepository.hash_url("https://x/2")})
    service, kw, rel, repo = svc(batch, repo)
    r = service.ingest_feed("u")

    check(r.duplicates == 2 and r.saved == 2 and r.success and invariant(r), f"2 duplicates, 2 saved, invariant holds: {r}")
    check(kw.seen == ["https://x/1", "https://x/3"], "KeywordEngine saw only unique new articles, in order")
    check(not any("KCB" in s or "dup" in s for s in rel.scanned[:2]), "duplicates never reached company detection")
    by_title = {rec["headline"]: rec["matched_tickers"] for rec in repo.saved_records}
    check(by_title.get("Safaricom profit rises") == ("SCOM",) and by_title.get("Equity Group dividend") == ("EQTY",),
          "company context aligned with the right article after dedup")

    service, *_ = svc([art("https://x/9", "Safaricom up"), art("https://x/9", "dup")],
                      FakeRepo(existing={HeadlineRepository.hash_url("https://x/9")}))
    r = service.ingest_feed("u")
    check(r.success and r.saved == 0 and r.duplicates == 2 and invariant(r), "duplicate-only batch is a success")


def test_stats_and_failures() -> None:
    section("C. Rejected vs invalid; failure handling")
    service, *_ = svc([art("https://x/1", "Safaricom profit rises"), art("https://x/2", "Cat video goes viral")], invalid=1)
    r = service.ingest_feed("u")
    check(r.invalid == 1 and r.rejected == 1 and r.saved == 1 and invariant(r), f"reject counted apart from invalid: {r}")

    service, *_ = svc([art("https://x/1", "A"), art("https://x/1", "A"), art("https://x/2", "B")],
                      FakeRepo(fail_lookup=True), invalid=1)
    r = service.ingest_feed("u")
    check(not r.success and r.error and r.invalid == 1 and r.duplicates == 1 and r.failed == 2 and invariant(r),
          "lookup failure: success=False, known counts preserved")

    bad = SaveResult(saved=0, failed=1, errors=["Commit failed: x"])
    service, *_ = svc([art("https://x/1", "Safaricom up")], FakeRepo(save_result=bad))
    r = service.ingest_feed("u")
    check(not r.success and r.saved == 0 and r.failed == 1 and r.stored_ids == [] and invariant(r),
          "insert/commit failure: not reported as saved")

    fail = FetchResult("u", "T", "kenya", "failed", errors=["boom"])
    r = NewsIngestionService(scraper=FakeScraper(fail), repository=FakeRepo()).ingest_feed("u")
    check(not r.success and r.fetched == 0 and r.error == "boom", "fetch failure -> success=False")

    empty = FetchResult("u", "T", "kenya", "empty")
    r = NewsIngestionService(scraper=FakeScraper(empty), repository=FakeRepo()).ingest_feed("u")
    check(r.success and r.fetched == 0, "empty feed is a success")


def test_aggregate_and_scheduler() -> None:
    section("D. Aggregate stats and scheduler retry")
    from api import news_ingestion as router_mod

    def resp(ok, **kw):
        base = dict(success=ok, endpoint="e", fetched=0, saved=0, duplicates=0, invalid=0, errors=[],
                    fallback_used=False, processed_at=datetime.now(ZoneInfo("Africa/Nairobi")))
        return IngestionResponse(**{**base, **kw})

    agg = router_mod._aggregate([resp(True, fetched=5, invalid=1, rejected=2, saved=2),
                                 resp(False, fetched=3, failed=3)])
    check(agg.total_invalid == 1 and agg.total_rejected == 2 and agg.total_failed == 3
          and agg.feeds_failed == 1 and agg.total_fetched == 8, "aggregate sums new metrics; invalid excludes rejects")
    check(resp(True).rejected == 0 and resp(True).failed == 0, "new fields default to 0 (backward compatible)")

    import scripts.ingestion_scheduler as sched

    calls = []

    class FakeSvc:
        def __init__(self, db): pass
        def ingest_all_feeds(self, feeds=None):
            calls.append(1)
            return [resp(False, error="x")]

    class Db:
        def close(self): pass

    orig = (sched.NewsIngestionService, sched.SessionLocal, sched.time.sleep)
    sched.NewsIngestionService, sched.SessionLocal, sched.time.sleep = FakeSvc, Db, lambda s: None
    try:
        try:
            sched.ingest_rss(Db())
            check(False, "ingest_rss raises when a feed failed")
        except RuntimeError:
            check(True, "ingest_rss raises when a feed failed")
        calls.clear()
        check(sched.run_step("rss_ingestion", sched.ingest_rss) is False and len(calls) == 3,
              "run_step retried 3 times then reported failure")
    finally:
        sched.NewsIngestionService, sched.SessionLocal, sched.time.sleep = orig


# ---------------------------------------------------------------------------
def test_db() -> None:
    section("E. Repository against the dedicated test database")
    engine = create_engine(TEST_URL)
    tables = [ArticleSecurity.__table__, Headline.__table__]
    Base.metadata.drop_all(engine, tables=tables)
    Base.metadata.create_all(engine, tables=tables)
    Session = sessionmaker(bind=engine, autocommit=False, autoflush=False, expire_on_commit=False)
    s = Session()
    repo = HeadlineRepository(s)

    def rec(url, tickers=()):
        a = art(url, f"T {url}")
        a["url_hash"] = repo.hash_url(url)
        a["matched_tickers"] = tickers
        return repo.build_headline_dict(a)

    def count(model):
        return s.execute(select(func.count()).select_from(model)).scalar_one()

    try:
        r = repo.save([rec("https://d/1", ("SCOM", "KCB")), rec("https://d/2")])
        check(r.saved == 2 and len(r.stored_ids) == 2 and r.failed == 0, "bulk insert saves and returns ids")
        check(count(ArticleSecurity) == 2, "ArticleSecurity rows persisted with headline")
        check(repo.existing_hashes([repo.hash_url("https://d/1"), "nope"]) == {repo.hash_url("https://d/1")},
              "existing_hashes finds stored hash only")

        r = repo.save([rec("https://d/1"), rec("https://d/3")])  # d/1 = concurrent duplicate
        check(r.saved == 1 and r.duplicates == 1 and r.failed == 0, f"confirmed URL duplicate counted as duplicate: {r}")
        check(count(Headline) == 3, "rolled-back bulk attempt left no partial rows beyond the good one")

        bad = rec("https://d/4"); bad["source"] = None  # NOT NULL violation, not a URL duplicate
        r = repo.save([bad, rec("https://d/5")])
        check(r.failed == 1 and r.duplicates == 0 and r.saved == 1, f"non-duplicate IntegrityError counted as failed: {r}")

        real_commit = s.commit
        def boom(): raise OperationalError("COMMIT", {}, Exception("commit down"))
        s.commit = boom
        before = count(Headline)
        r = repo.save([rec("https://d/6"), rec("https://d/7")])
        s.commit = real_commit
        check(r.saved == 0 and r.failed == 2 and r.stored_ids == [], "commit failure: nothing reported saved")
        check(count(Headline) == before, "commit failure rolled back")
        r = repo.save([rec("https://d/8")])
        check(r.saved == 1, "session usable after rollback")
    finally:
        s.close()
        engine.dispose()


def main() -> int:
    print("=" * 70 + "\nNews ingestion refactor test\n" + "=" * 70)
    for fn in (test_scraper, test_service_flow, test_stats_and_failures, test_aggregate_and_scheduler, test_db):
        try:
            fn()
        except Exception as exc:  # noqa: BLE001
            global _FAIL
            _FAIL += 1
            import traceback; traceback.print_exc()
            print(f"[FAIL] {fn.__name__} raised {type(exc).__name__}: {exc}")
    print("\n" + "=" * 70 + f"\nPassed: {_PASS}   Failed: {_FAIL}\n" + "=" * 70)
    return 0 if _FAIL == 0 else 1


if __name__ == "__main__":
    sys.exit(main())