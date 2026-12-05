#!/usr/bin/env python3
"""
testers/test_market_service.py

Manual tester for app/services/market_service.py.

Design goals
------------
* No pytest, no unittest, no third-party test framework -- plain Python
  functions, plain assertions and a tiny reporter.
* Exercises the REAL MarketService against the REAL MySQL test database and
  the REAL MarketFetcher (no mocks, no sample-response stubs).
* Never changes the schema: no create_all / drop_all / truncate / DELETE.
* Records written by this tester are intentionally left behind for manual
  inspection.

Safety
------
The tester refuses to run unless TEST_DATABASE_URL is set, its database name
ends in "_test", and it is not the same database as DATABASE_URL.

Usage (from the project root)
-----------------------------
    python testers/test_market_service.py                 # interactive menu
    python testers/test_market_service.py --all           # CI: full sequence
    python testers/test_market_service.py --group persistence
    python testers/test_market_service.py --list-groups

Exit codes (CI compatibility)
-----------------------------
    0 -- every required test passed (skipped live-integration tests allowed)
    1 -- at least one required test failed, or a critical error prevented the run
"""

from __future__ import annotations

import argparse
import os
import random
import socket
import sys
import traceback
from collections import OrderedDict
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from zoneinfo import ZoneInfo

# ---------------------------------------------------------------------------
# Project bootstrap
#
# The service file lives at app/services/market_service.py and imports its
# siblings as ``config.*``, ``models.*``, ``scrapers.*`` and ``services.*``,
# so the directory that must be on sys.path is ``app/``.
# ---------------------------------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parents[1]
APP_DIR = PROJECT_ROOT / "app"

for _candidate in (APP_DIR, PROJECT_ROOT):
    if str(_candidate) not in sys.path:
        sys.path.insert(0, str(_candidate))


def load_environment(project_root: Path) -> bool:
    """Load the project's .env file the same way the application does.

    python-dotenv is used when it is installed (the usual convention for a
    project that keeps a .env). If it is not available, a minimal KEY=VALUE
    parser is used so the tester still works without adding a dependency.

    Returns True when a .env file was found and read.
    """
    env_path = project_root / ".env"
    if not env_path.exists():
        return False

    try:
        from dotenv import load_dotenv

        load_dotenv(env_path, override=False)
        return True
    except ImportError:
        pass

    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export "):]
        if "=" not in line:
            continue
        key, _, value = line.partition("=")
        os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))

    return True


# Load .env before importing project modules: the application's config may
# read environment variables as soon as it is imported.
load_environment(PROJECT_ROOT)

try:
    from sqlalchemy import create_engine, func, text
    from sqlalchemy.engine.url import make_url
    from sqlalchemy.exc import OperationalError
    from sqlalchemy.orm import sessionmaker
except ImportError as exc:  # pragma: no cover - environment problem
    print(f"ERROR: SQLAlchemy is required to run this tester ({exc}).")
    raise SystemExit(1)

try:
    from config.watchlist import WATCHLIST_SET
    from models.market_data import MarketData
    from scrapers.market_fetcher import MarketFetcher
    from services.market_service import MarketDataResult, MarketService
except ImportError as exc:  # pragma: no cover - wrong working directory
    print(
        "ERROR: could not import the application modules.\n"
        f"       {type(exc).__name__}: {exc}\n"
        f"       Run this file from the project root (expected app/ under {PROJECT_ROOT})."
    )
    raise SystemExit(1)

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

NAIROBI_TZ = ZoneInfo("Africa/Nairobi")

# Synthetic persistence tests write into a deliberately ancient window
# (year 2001) so they can never outrank real NSE records in the deduplication
# logic (which keeps the newest timestamp per ticker).
HISTORICAL_EPOCH = datetime(2001, 1, 2, 12, 0, 0, tzinfo=NAIROBI_TZ)
HISTORICAL_WINDOW_END = datetime(2002, 1, 1, 0, 0, 0, tzinfo=NAIROBI_TZ)
MAX_HISTORICAL_SLOT_TRIES = 10_000

STATUS_PASS = "PASS"
STATUS_FAIL = "FAIL"
STATUS_SKIP = "SKIP"

# Records this run leaves in the test database: (ticker, timestamp, id).
CREATED_RECORDS: list[tuple[str, datetime, object]] = []

# Module-level database handles, initialised by init_database().
_ENGINE = None
_SESSION_FACTORY = None


# ---------------------------------------------------------------------------
# Exceptions used by the mini-framework
# ---------------------------------------------------------------------------


class SkipTest(Exception):
    """Raised by a test that cannot run in the current environment."""


class CheckFailure(Exception):
    """A failed expectation with a readable expected/actual pair."""

    def __init__(self, message: str, expected=None, actual=None) -> None:
        super().__init__(message)
        self.expected = expected
        self.actual = actual


# ---------------------------------------------------------------------------
# Reporter
# ---------------------------------------------------------------------------


class TestReporter:
    """Collects PASS/FAIL/SKIP results and prints per-group and overall totals."""

    def __init__(self) -> None:
        self.groups: OrderedDict[str, dict[str, int]] = OrderedDict()
        self.current_group: str | None = None
        self.failures: list[dict] = []
        self.skips: list[dict] = []

    # -- lifecycle ---------------------------------------------------------

    def start_group(self, name: str) -> None:
        self.current_group = name
        self.groups.setdefault(name, {STATUS_PASS: 0, STATUS_FAIL: 0, STATUS_SKIP: 0})
        print(f"\n=== {name} ===")

    def _increment(self, status: str) -> None:
        if self.current_group is None:
            raise RuntimeError("reporter used before start_group()")
        self.groups[self.current_group][status] += 1

    # -- result recording --------------------------------------------------

    def passed(self, name: str) -> None:
        self._increment(STATUS_PASS)
        print(f"  [PASS] {name}")

    def failed(self, name: str, expected=None, actual=None, error: str | None = None) -> None:
        self._increment(STATUS_FAIL)
        print(f"  [FAIL] {name}")
        if expected is not None:
            print(f"         expected: {expected!r}")
        if actual is not None:
            print(f"         actual:   {actual!r}")
        if error:
            first_line = str(error).strip().splitlines()[0]
            print(f"         detail:   {first_line}")
        self.failures.append(
            {
                "group": self.current_group,
                "name": name,
                "expected": expected,
                "actual": actual,
                "error": error,
            }
        )

    def skipped(self, name: str, reason: str) -> None:
        self._increment(STATUS_SKIP)
        print(f"  [SKIP] {name} -- {reason}")
        self.skips.append({"group": self.current_group, "name": name, "reason": reason})

    # -- summaries ---------------------------------------------------------

    def group_summary(self, name: str) -> None:
        totals = self.groups.get(name, {})
        print(
            "  -- {group}: {p} passed, {f} failed, {s} skipped".format(
                group=name,
                p=totals.get(STATUS_PASS, 0),
                f=totals.get(STATUS_FAIL, 0),
                s=totals.get(STATUS_SKIP, 0),
            )
        )

    def overall(self) -> tuple[int, int, int]:
        passed = sum(g[STATUS_PASS] for g in self.groups.values())
        failed = sum(g[STATUS_FAIL] for g in self.groups.values())
        skipped = sum(g[STATUS_SKIP] for g in self.groups.values())
        return passed, failed, skipped

    def print_overall(self) -> None:
        passed, failed, skipped = self.overall()
        print("\n" + "=" * 72)
        print("OVERALL SUMMARY")
        print("=" * 72)
        for group, totals in self.groups.items():
            print(
                "  {group:<28} {p:>3} passed  {f:>3} failed  {s:>3} skipped".format(
                    group=group,
                    p=totals[STATUS_PASS],
                    f=totals[STATUS_FAIL],
                    s=totals[STATUS_SKIP],
                )
            )
        print("-" * 72)
        print(f"  TOTAL: {passed} passed, {failed} failed, {skipped} skipped")

        if self.failures:
            print("\nFAILED CHECKS")
            for item in self.failures:
                print(f"  - [{item['group']}] {item['name']}")
                if item["expected"] is not None:
                    print(f"      expected: {item['expected']!r}")
                if item["actual"] is not None:
                    print(f"      actual:   {item['actual']!r}")
                if item["error"]:
                    print(f"      detail:   {str(item['error']).strip().splitlines()[0]}")

        if self.skips:
            print("\nSKIPPED CHECKS")
            for item in self.skips:
                print(f"  - [{item['group']}] {item['name']} -- {item['reason']}")

        if CREATED_RECORDS:
            print("\nRECORDS INTENTIONALLY LEFT IN THE TEST DATABASE")
            for ticker, timestamp, record_id in CREATED_RECORDS:
                print(f"  - id={record_id:<6} ticker={ticker:<6} timestamp={timestamp.isoformat()}")

        print("=" * 72)


# ---------------------------------------------------------------------------
# Assertion helpers
# ---------------------------------------------------------------------------


def expect_equal(actual, expected, label: str = "value") -> None:
    if actual != expected:
        raise CheckFailure(f"{label} mismatch", expected, actual)


def expect_true(condition, message: str, actual=None) -> None:
    if not condition:
        raise CheckFailure(message, True, condition if actual is None else actual)


def expect_within(actual, low, high, label: str = "value") -> None:
    if actual is None or not (low <= actual <= high):
        raise CheckFailure(f"{label} out of range [{low}, {high}]", f"{low}..{high}", actual)


def expect_approx(actual, expected, places: int = 6, label: str = "value") -> None:
    if actual is None:
        raise CheckFailure(f"{label} is None", expected, actual)
    tolerance = 10 ** (-places)
    if abs(float(actual) - float(expected)) > tolerance:
        raise CheckFailure(f"{label} differs from expected", expected, actual)


# ---------------------------------------------------------------------------
# Test execution wrapper
# ---------------------------------------------------------------------------


def run_test(reporter: TestReporter, name: str, fn) -> None:
    try:
        fn()
    except SkipTest as exc:
        reporter.skipped(name, str(exc))
    except CheckFailure as exc:
        reporter.failed(name, exc.expected, exc.actual, str(exc))
    except AssertionError as exc:  # plain ``assert`` statements are also fine
        reporter.failed(name, "assertion holds", "assertion failed", repr(exc))
    except OperationalError as exc:
        # A database test that loses its connection is a required-test failure,
        # not a skip: CI must notice an unusable test database.
        reporter.failed(
            name,
            "database operation succeeds",
            f"OperationalError: {getattr(exc, 'orig', exc)}",
        )
    except Exception as exc:  # noqa: BLE001 - a test must never abort the run
        reporter.failed(
            name,
            "no exception",
            f"{type(exc).__name__}: {exc}",
            traceback.format_exc(limit=4),
        )
    else:
        reporter.passed(name)


def run_group(reporter: TestReporter, group_name: str, tests: list[tuple[str, object]]) -> None:
    reporter.start_group(group_name)
    for name, fn in tests:
        run_test(reporter, name, fn)
    reporter.group_summary(group_name)


# ---------------------------------------------------------------------------
# Database plumbing
# ---------------------------------------------------------------------------


def init_database(url: str) -> None:
    global _ENGINE, _SESSION_FACTORY
    _ENGINE = create_engine(url, pool_pre_ping=True, future=True)
    _SESSION_FACTORY = sessionmaker(
        bind=_ENGINE, autoflush=False, expire_on_commit=False, future=True
    )


def ping_database() -> tuple[bool, str]:
    if _ENGINE is None:
        return False, "database engine was not initialised"
    try:
        with _ENGINE.connect() as connection:
            connection.execute(text("SELECT 1"))
        return True, ""
    except Exception as exc:  # noqa: BLE001
        return False, f"{type(exc).__name__}: {exc}"


@contextmanager
def new_session():
    if _SESSION_FACTORY is None:
        raise SkipTest("database is not configured")
    session = _SESSION_FACTORY()
    try:
        yield session
    finally:
        session.close()


def masked_url(url: str) -> str:
    try:
        return make_url(url).render_as_string(hide_password=True)
    except Exception:  # noqa: BLE001
        return "<unparseable URL>"


# ---------------------------------------------------------------------------
# Safety checks (run before anything touches the database)
# ---------------------------------------------------------------------------


def validate_database_settings(test_url: str | None, database_url: str | None) -> tuple[list[str], list[str]]:
    """Return (errors, warnings). Any error stops the tester."""
    errors: list[str] = []
    warnings: list[str] = []

    if not test_url:
        errors.append(
            "TEST_DATABASE_URL is not set. Add it to .env (the tester never falls "
            "back to DATABASE_URL)."
        )
        return errors, warnings

    try:
        parsed_test = make_url(test_url)
    except Exception as exc:  # noqa: BLE001
        errors.append(f"TEST_DATABASE_URL is not a valid SQLAlchemy URL: {exc}")
        return errors, warnings

    database_name = parsed_test.database or ""
    if not database_name:
        errors.append("TEST_DATABASE_URL does not name a database.")
    elif not database_name.endswith("_test"):
        errors.append(
            f"TEST_DATABASE_URL points at '{database_name}', which does not end in '_test'. "
            "Refusing to run."
        )

    if database_url:
        try:
            parsed_app = make_url(database_url)
        except Exception:  # noqa: BLE001
            warnings.append("DATABASE_URL is not parseable; equality check skipped.")
            parsed_app = None

        if parsed_app is not None:
            same_target = (
                (parsed_app.host, parsed_app.port, parsed_app.database)
                == (parsed_test.host, parsed_test.port, parsed_test.database)
            )
            if same_target or database_url.strip() == test_url.strip():
                errors.append(
                    "TEST_DATABASE_URL points at the same database as DATABASE_URL. "
                    "Refusing to run."
                )
    else:
        warnings.append(
            "DATABASE_URL is not set, so the same-database comparison was skipped; "
            "only the '_test' suffix check protects the production database."
        )

    return errors, warnings


# ---------------------------------------------------------------------------
# Small shared helpers
# ---------------------------------------------------------------------------


def logic_service() -> MarketService:
    """A MarketService without running __init__.

    The pure-logic methods (_validate_raw, _parse_*, _compute_*, _build_orm_object,
    _resolve_timestamp) never touch the session or the fetcher. Bypassing the
    constructor keeps these tests independent of MarketFetcher credentials while
    still calling the REAL methods -- nothing is mocked.
    """
    return MarketService.__new__(MarketService)


def make_raw(**overrides):
    """A complete, valid raw record in the shape the fetcher returns."""
    raw = {
        "ticker": "KPLC",
        "name": "Kenya Power & Lighting",
        "price": "15.40",
        "volume": "1,330,000",
        "change": "+0.33%",
        "lastUpdated": "2026-05-18T23:00:47.305Z",
    }
    raw.update(overrides)
    return raw


def drop_keys(raw: dict, *keys: str) -> dict:
    result = dict(raw)
    for key in keys:
        result.pop(key, None)
    return result


def naive_as_nairobi(value: datetime) -> datetime:
    """MySQL returns naive datetimes; the service stores Nairobi time."""
    if value is None:
        return None
    if value.tzinfo is None:
        return value.replace(tzinfo=NAIROBI_TZ)
    return value.astimezone(NAIROBI_TZ)


def latest_timestamp_for(session, ticker: str):
    value = (
        session.query(func.max(MarketData.timestamp))
        .filter(MarketData.ticker == ticker)
        .scalar()
    )
    return naive_as_nairobi(value)


def tickers_with_records(session) -> set[str]:
    return {row[0] for row in session.query(MarketData.ticker).distinct().all()}


def pick_existing_ticker(session) -> str | None:
    existing = tickers_with_records(session)
    for ticker in sorted(WATCHLIST_SET):
        if ticker in existing:
            return ticker
    return None


def pick_absent_ticker(session) -> str | None:
    existing = tickers_with_records(session)
    for ticker in sorted(WATCHLIST_SET):
        if ticker not in existing:
            return ticker
    return None


def next_free_historical_timestamp(session, ticker: str) -> datetime:
    """A free timestamp inside the 2001 window for this ticker.

    Ancient, whole-second timestamps can never become a ticker's newest record,
    so real NSE data fetched later is never rejected as a duplicate.
    """
    rows = (
        session.query(MarketData.timestamp)
        .filter(MarketData.ticker == ticker)
        .filter(MarketData.timestamp >= HISTORICAL_EPOCH)
        .filter(MarketData.timestamp < HISTORICAL_WINDOW_END)
        .all()
    )
    used = {naive_as_nairobi(row[0]) for row in rows if row[0] is not None}

    candidate = HISTORICAL_EPOCH + timedelta(seconds=random.randint(0, 86_399))
    for _ in range(MAX_HISTORICAL_SLOT_TRIES):
        if candidate not in used:
            return candidate
        candidate += timedelta(seconds=1)

    raise SkipTest("could not find a free historical timestamp slot for the test ticker")


def build_market_object(session, ticker: str, **overrides) -> MarketData:
    timestamp = overrides.pop("timestamp", None) or next_free_historical_timestamp(session, ticker)
    values = {
        "ticker": ticker,
        "company": "Manual Tester",
        "price": Decimal("12.345"),
        "volume": 1234,
        "daily_change": Decimal("0.0407"),
        "daily_change_pct": 0.33,
        "volatility": 0.33,
        "timestamp": timestamp,
    }
    values.update(overrides)
    return MarketData(**values)


def duplicate_id_object(session, ticker: str) -> MarketData | None:
    """An object whose explicit primary key already exists -> guaranteed DB error.

    Using a duplicate PK is deterministic and independent of column lengths or
    nullability, so it is the safest way to test rollback behaviour.
    """
    existing = session.query(func.max(MarketData.id)).scalar()
    if existing is None:
        return None
    return build_market_object(session, ticker, id=existing)


def remember(record) -> None:
    if record is None:
        return
    CREATED_RECORDS.append((record.ticker, naive_as_nairobi(record.timestamp), record.id))


def classify_api_failure(exc: Exception) -> str | None:
    """Return a reason string when the exception looks like an API/network problem."""
    try:
        import requests

        if isinstance(exc, requests.exceptions.RequestException):
            return "API unreachable"
    except ImportError:
        pass

    if isinstance(exc, (ConnectionError, TimeoutError, socket.gaierror, socket.timeout)):
        return "API unreachable"

    name = type(exc).__name__.lower()
    if "connection" in name or "timeout" in name:
        return "API unreachable"

    return None


# ===========================================================================
# Group: validation
# ===========================================================================


def check_validate_valid_record() -> None:
    service = logic_service()
    expect_true(service._validate_raw(make_raw()), "a complete record should validate")


def check_validate_missing_field() -> None:
    service = logic_service()
    raw = drop_keys(make_raw(), "price")
    expect_true(not service._validate_raw(raw), "a record without 'price' must be rejected")


def check_validate_empty_value() -> None:
    service = logic_service()
    raw = make_raw(volume="")
    expect_true(not service._validate_raw(raw), "an empty 'volume' must be rejected")


def check_validate_na_value() -> None:
    service = logic_service()
    raw = make_raw(change="N/A")
    expect_true(not service._validate_raw(raw), "'N/A' must be rejected")


def check_validate_none_value() -> None:
    service = logic_service()
    raw = make_raw(price=None)
    expect_true(not service._validate_raw(raw), "a None 'price' must be rejected")


def check_validate_non_numeric_price() -> None:
    service = logic_service()
    raw = make_raw(price="abc")
    expect_true(not service._validate_raw(raw), "a non-numeric price must be rejected")


def check_validate_non_numeric_volume() -> None:
    service = logic_service()
    raw = make_raw(volume="1.2 million")
    expect_true(not service._validate_raw(raw), "a non-numeric volume must be rejected")


def check_validate_commas() -> None:
    service = logic_service()
    raw = make_raw(price="1,234.50", volume="1,330,000")
    expect_true(service._validate_raw(raw), "comma-formatted numbers are valid")


def group_validation(reporter: TestReporter) -> None:
    run_group(
        reporter,
        "Validation (_validate_raw)",
        [
            ("valid record passes", check_validate_valid_record),
            ("missing required field is rejected", check_validate_missing_field),
            ("empty value is rejected", check_validate_empty_value),
            ("'N/A' value is rejected", check_validate_na_value),
            ("None value is rejected", check_validate_none_value),
            ("non-numeric price is rejected", check_validate_non_numeric_price),
            ("non-numeric volume is rejected", check_validate_non_numeric_volume),
            ("comma-formatted numbers are accepted", check_validate_commas),
        ],
    )


# ===========================================================================
# Group: parsing
# ===========================================================================


def check_parse_price_plain() -> None:
    value = logic_service()._parse_price("15.40")
    expect_approx(value, 15.40, label="_parse_price('15.40')")


def check_parse_price_commas() -> None:
    value = logic_service()._parse_price("1,234.5678")
    expect_approx(value, 1234.568, label="_parse_price('1,234.5678')")


def check_parse_price_rounds() -> None:
    value = logic_service()._parse_price("10.123456")
    expect_approx(value, 10.123, label="_parse_price rounding")


def check_parse_price_non_numeric() -> None:
    # Known implementation issue: Decimal('abc') raises decimal.InvalidOperation,
    # which _parse_price does not catch (it only catches ValueError/TypeError).
    # The contract says "None on failure", so this check is expected to fail
    # until the service is fixed.
    try:
        value = logic_service()._parse_price("abc")
    except Exception as exc:  # noqa: BLE001
        raise CheckFailure(
            "_parse_price('abc') should return None, not raise",
            None,
            f"{type(exc).__name__}: {exc}",
        )
    expect_equal(value, None, "_parse_price('abc')")


def check_parse_price_empty_string() -> None:
    # Same known issue as above: Decimal('') raises InvalidOperation.
    try:
        value = logic_service()._parse_price("")
    except Exception as exc:  # noqa: BLE001
        raise CheckFailure(
            "_parse_price('') should return None, not raise",
            None,
            f"{type(exc).__name__}: {exc}",
        )
    expect_equal(value, None, "_parse_price('')")


def check_parse_price_numeric_input() -> None:
    # The fetcher sometimes hands back a number instead of a string.
    expect_approx(logic_service()._parse_price(15.4), 15.40, label="_parse_price(15.4)")


def check_parse_volume_commas() -> None:
    expect_equal(logic_service()._parse_volume("1,330,000"), 1_330_000, "_parse_volume")


def check_parse_volume_truncates() -> None:
    expect_equal(logic_service()._parse_volume("1330000.9"), 1_330_000, "_parse_volume float")


def check_parse_volume_invalid() -> None:
    expect_equal(logic_service()._parse_volume("abc"), None, "_parse_volume('abc')")


def check_parse_change_positive() -> None:
    expect_approx(logic_service()._parse_change_pct("+0.33%"), 0.33, label="+0.33%")


def check_parse_change_negative() -> None:
    expect_approx(logic_service()._parse_change_pct("-2.26%"), -2.26, label="-2.26%")


def check_parse_change_plain_number() -> None:
    expect_approx(logic_service()._parse_change_pct("2.26"), 2.26, label="2.26")


def check_parse_change_invalid() -> None:
    expect_equal(logic_service()._parse_change_pct("N/A"), None, "_parse_change_pct('N/A')")


def group_parsing(reporter: TestReporter) -> None:
    run_group(
        reporter,
        "Parsing (_parse_*)",
        [
            ("price: plain string", check_parse_price_plain),
            ("price: commas and rounding", check_parse_price_commas),
            ("price: rounds to 3 decimals", check_parse_price_rounds),
            ("price: non-numeric returns None", check_parse_price_non_numeric),
            ("price: empty string returns None", check_parse_price_empty_string),
            ("price: numeric input", check_parse_price_numeric_input),
            ("volume: commas", check_parse_volume_commas),
            ("volume: float string truncates", check_parse_volume_truncates),
            ("volume: invalid returns None", check_parse_volume_invalid),
            ("change: positive percentage", check_parse_change_positive),
            ("change: negative percentage", check_parse_change_negative),
            ("change: plain number", check_parse_change_plain_number),
            ("change: invalid returns None", check_parse_change_invalid),
        ],
    )


# ===========================================================================
# Group: analytics
# ===========================================================================


def check_daily_change_positive() -> None:
    value = MarketService._compute_daily_change(Decimal("15.40"), 0.33)
    expect_approx(value, 0.0508, places=6, label="daily change (+0.33%)")


def check_daily_change_negative() -> None:
    value = MarketService._compute_daily_change(Decimal("15.40"), -2.26)
    expect_approx(value, -0.348, places=6, label="daily change (-2.26%)")


def check_daily_change_zero() -> None:
    value = MarketService._compute_daily_change(Decimal("15.40"), 0.0)
    expect_approx(value, 0.0, places=6, label="daily change (0%)")


def check_daily_change_float_price() -> None:
    # The signature says ``price: float``, but the body multiplies a float by a
    # Decimal, which raises TypeError. Real callers currently pass the Decimal
    # produced by _parse_price, so the pipeline works; the public contract does
    # not. Recorded here as a type-contract failure.
    try:
        value = MarketService._compute_daily_change(15.4, 0.33)
    except TypeError as exc:
        raise CheckFailure(
            "_compute_daily_change should accept the documented float price",
            0.0508,
            f"TypeError: {exc}",
        )
    expect_approx(value, 0.0508, places=6, label="daily change with float price")


def check_volatility_positive() -> None:
    expect_approx(MarketService._compute_volatility(0.33), 0.33, label="volatility(+0.33)")


def check_volatility_negative() -> None:
    expect_approx(MarketService._compute_volatility(-2.26), 2.26, label="volatility(-2.26)")


def check_volatility_zero() -> None:
    expect_approx(MarketService._compute_volatility(0.0), 0.0, label="volatility(0)")


def group_analytics(reporter: TestReporter) -> None:
    run_group(
        reporter,
        "Analytics (_compute_*)",
        [
            ("daily change: positive percentage", check_daily_change_positive),
            ("daily change: negative percentage", check_daily_change_negative),
            ("daily change: zero", check_daily_change_zero),
            ("daily change: float price (documented type)", check_daily_change_float_price),
            ("volatility: positive", check_volatility_positive),
            ("volatility: negative", check_volatility_negative),
            ("volatility: zero", check_volatility_zero),
        ],
    )


# ===========================================================================
# Group: timestamps
# ===========================================================================


def check_timestamp_z_suffix() -> None:
    value = logic_service()._resolve_timestamp({"lastUpdated": "2026-05-18T23:00:47.305Z"})
    expect_equal(value.astimezone(NAIROBI_TZ).isoformat(), "2026-05-19T02:00:47.305000+03:00", "Z suffix conversion")


def check_timestamp_utc_offset() -> None:
    value = logic_service()._resolve_timestamp({"timestamp": "2026-05-18T20:00:47.305+00:00"})
    expect_equal(value.astimezone(NAIROBI_TZ).hour, 23, "UTC offset hour")


def check_timestamp_non_utc_offset() -> None:
    value = logic_service()._resolve_timestamp({"timestamp": "2026-05-18T20:00:47+02:00"})
    expect_equal(value.astimezone(NAIROBI_TZ).isoformat(), "2026-05-18T21:00:47+03:00", "+02:00 conversion")


def check_timestamp_lastupdated_preferred() -> None:
    raw = {"lastUpdated": "2026-05-18T20:00:00Z", "timestamp": "2020-01-01T00:00:00Z"}
    value = logic_service()._resolve_timestamp(raw)
    expect_equal(value.astimezone(NAIROBI_TZ).year, 2026, "lastUpdated precedence")


def check_timestamp_invalid_falls_back() -> None:
    before = datetime.now(tz=NAIROBI_TZ)
    value = logic_service()._resolve_timestamp({"timestamp": "not-a-date"})
    after = datetime.now(tz=NAIROBI_TZ)
    expect_equal(value.tzinfo, NAIROBI_TZ, "timezone after invalid input")
    expect_within(value, before - timedelta(seconds=2), after + timedelta(seconds=2), "fallback time")


def check_timestamp_missing_returns_now() -> None:
    before = datetime.now(tz=NAIROBI_TZ)
    value = logic_service()._resolve_timestamp({})
    after = datetime.now(tz=NAIROBI_TZ)
    expect_equal(value.utcoffset(), timedelta(hours=3), "Nairobi offset")
    expect_within(value, before - timedelta(seconds=2), after + timedelta(seconds=2), "now()")


def check_timestamp_non_string() -> None:
    # Known implementation issue: a non-string timestamp raises AttributeError
    # before the try block's ValueError/TypeError handler can catch it.
    try:
        value = logic_service()._resolve_timestamp({"timestamp": 1_716_000_000})
    except Exception as exc:  # noqa: BLE001
        raise CheckFailure(
            "_resolve_timestamp should fall back for a non-string value",
            "timezone-aware datetime",
            f"{type(exc).__name__}: {exc}",
        )
    expect_equal(value.utcoffset(), timedelta(hours=3), "Nairobi offset")


def group_timestamp(reporter: TestReporter) -> None:
    run_group(
        reporter,
        "Timestamp handling (_resolve_timestamp)",
        [
            ("UTC timestamp ending in Z", check_timestamp_z_suffix),
            ("explicit UTC offset", check_timestamp_utc_offset),
            ("non-UTC offset +02:00", check_timestamp_non_utc_offset),
            ("lastUpdated preferred over timestamp", check_timestamp_lastupdated_preferred),
            ("invalid timestamp falls back to now", check_timestamp_invalid_falls_back),
            ("missing timestamp returns now", check_timestamp_missing_returns_now),
            ("non-string timestamp falls back", check_timestamp_non_string),
        ],
    )


# ===========================================================================
# Group: ORM construction
# ===========================================================================


def check_orm_valid_object() -> None:
    obj = logic_service()._build_orm_object(make_raw())
    expect_true(obj is not None, "valid input must build a MarketData object")
    expect_equal(obj.ticker, "KPLC", "ticker")
    expect_equal(obj.company, "Kenya Power & Lighting", "company")
    expect_approx(obj.price, 15.40, label="price")
    expect_equal(obj.volume, 1_330_000, "volume")
    expect_approx(obj.daily_change_pct, 0.33, label="daily_change_pct")
    expect_approx(obj.daily_change, 0.0508, label="daily_change")
    expect_approx(obj.volatility, 0.33, label="volatility")


def check_orm_normalises_ticker() -> None:
    obj = logic_service()._build_orm_object(make_raw(ticker="  kplc ", name="  Kenya Power  "))
    expect_true(obj is not None, "object should be built")
    expect_equal(obj.ticker, "KPLC", "normalised ticker")
    expect_equal(obj.company, "Kenya Power", "trimmed company")


def check_orm_invalid_returns_none() -> None:
    obj = logic_service()._build_orm_object(make_raw(price="N/A"))
    expect_equal(obj, None, "_build_orm_object with invalid price")


def check_orm_missing_name() -> None:
    obj = logic_service()._build_orm_object(drop_keys(make_raw(), "name"))
    expect_equal(obj, None, "_build_orm_object without name")


def check_orm_timestamp_aware() -> None:
    obj = logic_service()._build_orm_object(make_raw())
    expect_true(obj.timestamp.tzinfo is not None, "timestamp must be timezone-aware")
    expect_equal(obj.timestamp.utcoffset(), timedelta(hours=3), "timestamp offset")


def group_orm(reporter: TestReporter) -> None:
    run_group(
        reporter,
        "ORM construction (_build_orm_object)",
        [
            ("valid raw record populates MarketData", check_orm_valid_object),
            ("ticker/company are normalised", check_orm_normalises_ticker),
            ("invalid record returns None", check_orm_invalid_returns_none),
            ("missing name returns None", check_orm_missing_name),
            ("timestamp is Nairobi-aware", check_orm_timestamp_aware),
        ],
    )


# ===========================================================================
# Group: deduplication
# ===========================================================================


def check_dedup_empty_list() -> None:
    with new_session() as session:
        result = MarketService(session)._get_latest_timestamps([])
    expect_equal(result, {}, "empty ticker list")


def check_dedup_unknown_ticker() -> None:
    with new_session() as session:
        result = MarketService(session)._get_latest_timestamps(["ZZZZ_NOT_STORED"])
    expect_equal(result, {}, "unknown ticker")


def check_dedup_existing_ticker() -> None:
    with new_session() as session:
        ticker = pick_existing_ticker(session)
        if ticker is None:
            raise SkipTest("test database has no stored records to look up")
        service = MarketService(session)
        result = service._get_latest_timestamps([ticker])
        expected = latest_timestamp_for(session, ticker)
    expect_true(ticker in result, f"{ticker} missing from result")
    expect_equal(naive_as_nairobi(result[ticker]), expected, "latest timestamp")


def check_dedup_ignores_old_inserts() -> None:
    with new_session() as session:
        ticker = pick_existing_ticker(session) or sorted(WATCHLIST_SET)[0]
        service = MarketService(session)
        before = latest_timestamp_for(session, ticker)

        old_object = build_market_object(session, ticker)
        saved = service._save_single(old_object)
        if saved is None:
            raise SkipTest("could not insert the historical probe record")
        remember(saved)

        result = service._get_latest_timestamps([ticker])
        after = latest_timestamp_for(session, ticker)

    expect_equal(naive_as_nairobi(result[ticker]), after, "latest after historical insert")
    if before is not None:
        expect_true(
            naive_as_nairobi(result[ticker]) >= before,
            "a year-2001 insert must not become the newest timestamp",
        )


def check_dedup_multiple_tickers() -> None:
    with new_session() as session:
        ticker_a = pick_existing_ticker(session)
        if ticker_a is None:
            raise SkipTest("test database has no stored ticker to look up")

        ticker_b = next(
            (t for t in sorted(WATCHLIST_SET) if t != ticker_a),
            None,
        )
        if ticker_b is None:
            raise SkipTest("watchlist has only one ticker")

        service = MarketService(session)
        created_b = build_market_object(session, ticker_b)
        saved_b = service._save_single(created_b)
        if saved_b is None:
            raise SkipTest("could not insert the second probe record")
        remember(saved_b)

        result = service._get_latest_timestamps([ticker_a, ticker_b])

    expect_true(ticker_a in result, f"{ticker_a} missing")
    expect_true(ticker_b in result, f"{ticker_b} missing")


def group_dedup(reporter: TestReporter) -> None:
    run_group(
        reporter,
        "Deduplication (_get_latest_timestamps)",
        [
            ("empty ticker list returns {}", check_dedup_empty_list),
            ("unknown ticker is absent", check_dedup_unknown_ticker),
            ("existing ticker returns latest timestamp", check_dedup_existing_ticker),
            ("historical insert is not the latest", check_dedup_ignores_old_inserts),
            ("multiple tickers are returned", check_dedup_multiple_tickers),
        ],
    )


# ===========================================================================
# Group: persistence
# ===========================================================================


def check_persist_single() -> None:
    with new_session() as session:
        ticker = pick_existing_ticker(session) or sorted(WATCHLIST_SET)[0]
        service = MarketService(session)
        obj = build_market_object(session, ticker)

        saved = service._save_single(obj)
        expect_true(saved is not None, "_save_single returned None")
        expect_true(saved.id is not None, "saved object has no primary key")
        remember(saved)

        row = session.get(MarketData, saved.id)
        expect_true(row is not None, "record not found after save")
        expect_equal(row.ticker, ticker, "persisted ticker")
        expect_approx(row.price, 12.345, label="persisted price")


def check_persist_survives_new_session() -> None:
    with new_session() as session:
        ticker = pick_existing_ticker(session) or sorted(WATCHLIST_SET)[0]
        saved = MarketService(session)._save_single(build_market_object(session, ticker))
        if saved is None:
            raise SkipTest("could not insert a record to re-read")
        remember(saved)
        record_id = saved.id

    with new_session() as session:
        row = session.get(MarketData, record_id)
        expect_true(row is not None, "record did not survive a new session (not committed?)")


def check_persist_batch() -> None:
    with new_session() as session:
        tickers = sorted(WATCHLIST_SET)[:2]
        if len(tickers) < 2:
            raise SkipTest("watchlist has fewer than two tickers")
        service = MarketService(session)
        objects = [build_market_object(session, ticker) for ticker in tickers]

        saved, skipped = service._save_batch(objects)
        expect_equal(len(saved), 2, "saved count")
        expect_equal(skipped, 0, "skipped count")
        for obj in saved:
            expect_true(obj.id is not None, "batch object has no primary key")
            remember(obj)


def check_persist_batch_empty() -> None:
    with new_session() as session:
        saved, skipped = MarketService(session)._save_batch([])
    expect_equal(saved, [], "saved list for empty batch")
    expect_equal(skipped, 0, "skipped count for empty batch")


def check_persist_rollback_on_error() -> None:
    with new_session() as session:
        ticker = pick_existing_ticker(session) or sorted(WATCHLIST_SET)[0]
        service = MarketService(session)

        # Make sure at least one record exists so a duplicate key can be produced.
        if session.query(func.max(MarketData.id)).scalar() is None:
            seed = service._save_single(build_market_object(session, ticker))
            if seed is not None:
                remember(seed)

        broken = duplicate_id_object(session, ticker)
        if broken is None:
            raise SkipTest("no existing primary key available to force a failure")

        result = service._save_single(broken)
        expect_equal(result, None, "_save_single should return None on a DB error")

        # The session must still be usable after the rollback.
        count = session.query(func.count(MarketData.id)).scalar()
        expect_true(count >= 1, "session unusable after rollback", actual=count)


def check_persist_batch_fallback() -> None:
    with new_session() as session:
        tickers = sorted(WATCHLIST_SET)[:2]
        if len(tickers) < 2:
            raise SkipTest("watchlist has fewer than two tickers")
        service = MarketService(session)

        if session.query(func.max(MarketData.id)).scalar() is None:
            seed = service._save_single(build_market_object(session, tickers[0]))
            if seed is not None:
                remember(seed)

        broken = duplicate_id_object(session, tickers[0])
        if broken is None:
            raise SkipTest("no existing primary key available to force a batch failure")

        objects = [
            build_market_object(session, tickers[0]),
            build_market_object(session, tickers[1]),
            broken,
        ]

        saved, skipped = service._save_batch(objects)
        for obj in saved:
            remember(obj)

        expect_equal(len(saved), 2, "row-by-row fallback should save the two good rows")
        expect_equal(skipped, 1, "the broken row should be skipped")
        for obj in saved:
            expect_true(obj.id is not None, "fallback-saved object has no primary key")


def group_persistence(reporter: TestReporter) -> None:
    run_group(
        reporter,
        "Persistence (_save_single / _save_batch)",
        [
            ("single insert persists", check_persist_single),
            ("insert survives a new session", check_persist_survives_new_session),
            ("batch insert persists all rows", check_persist_batch),
            ("empty batch returns ([], 0)", check_persist_batch_empty),
            ("single insert rolls back on error", check_persist_rollback_on_error),
            ("batch falls back to row-by-row", check_persist_batch_fallback),
        ],
    )


# ===========================================================================
# Group: main processing pipeline
# ===========================================================================


def _iso_utc(moment: datetime) -> str:
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def check_pipeline_filters_watchlist() -> None:
    with new_session() as session:
        service = MarketService(session, fetcher=_PipelineFetcher())
        result = service._process_and_save([make_raw(ticker="ZZZZ", name="Not On Watchlist")])

    # Contract: the row is fetched (total) and dropped by the filter (skipped).
    # Known implementation issue: `skipped` is reset to 0 right after the
    # filter, so filtered rows are never counted.
    expect_equal(result.total, 1, "total counts every fetched row")
    expect_equal(result.saved, 0, "nothing saved")
    expect_equal(result.skipped, 1, "the filtered row should count as skipped")


def check_pipeline_invalid_record() -> None:
    with new_session() as session:
        service = MarketService(session, fetcher=_PipelineFetcher())
        raw = make_raw(ticker=sorted(WATCHLIST_SET)[0], volume="abc")
        result = service._process_and_save([raw])

    expect_equal(result.saved, 0, "invalid record must not be saved")
    expect_equal(result.skipped, 1, "invalid record must be counted as skipped")


def check_pipeline_duplicate_timestamp() -> None:
    with new_session() as session:
        ticker = pick_existing_ticker(session)
        if ticker is None:
            raise SkipTest("no stored ticker available to build a duplicate")
        latest = latest_timestamp_for(session, ticker)
        if latest is None:
            raise SkipTest("stored ticker has no timestamp")

        service = MarketService(session, fetcher=_PipelineFetcher())
        raw = make_raw(ticker=ticker, lastUpdated=_iso_utc(latest))
        result = service._process_and_save([raw])

    expect_equal(result.saved, 0, "duplicate must not be saved")
    expect_equal(result.skipped, 1, "duplicate must be counted as skipped")


def check_pipeline_saves_new_record() -> None:
    with new_session() as session:
        ticker = pick_absent_ticker(session)
        if ticker is None:
            raise SkipTest(
                "every watchlist ticker already has records in the test database, so a "
                "save-path test would need a future-dated row (not allowed)"
            )

        service = MarketService(session, fetcher=_PipelineFetcher())
        raw = make_raw(
            ticker=ticker,
            name="Manual Tester Pipeline",
            lastUpdated="2001-01-02T09:00:00Z",  # 12:00 EAT, safely historical
        )
        result = service._process_and_save([raw])
        for record in result.records:
            remember(record)

    expect_equal(result.total, 1, "total")
    expect_equal(result.saved, 1, "saved")
    expect_equal(result.skipped, 0, "skipped")
    expect_true(result.records and result.records[0].id is not None, "saved record has no id")


def check_pipeline_result_structure() -> None:
    with new_session() as session:
        service = MarketService(session, fetcher=_PipelineFetcher())
        result = service._process_and_save([make_raw(ticker="ZZZZ")])

    expect_true(isinstance(result, MarketDataResult), "result type")
    expect_true(isinstance(result.records, list), "records is a list")
    for field in ("total", "saved", "skipped"):
        expect_true(isinstance(getattr(result, field), int), f"{field} is an int")
    expect_true(result.source in ("live", "fallback"), "source value")
    expect_equal(result.source, "live", "source for a non-empty response")


def check_pipeline_mixed_accounting() -> None:
    with new_session() as session:
        absent_ticker = pick_absent_ticker(session)
        existing_ticker = pick_existing_ticker(session)
        if absent_ticker is None or existing_ticker is None:
            raise SkipTest(
                "need at least one stored ticker and one stored-free ticker to build "
                "a mixed batch"
            )
        latest = latest_timestamp_for(session, existing_ticker)
        if latest is None:
            raise SkipTest("stored ticker has no timestamp")

        service = MarketService(session, fetcher=_PipelineFetcher())
        raw_records = [
            make_raw(ticker="ZZZZ", name="Not On Watchlist"),                       # filtered
            make_raw(ticker=existing_ticker, volume="n/a"),                          # invalid
            make_raw(ticker=existing_ticker, lastUpdated=_iso_utc(latest)),          # duplicate
            make_raw(ticker=absent_ticker, lastUpdated="2001-01-02T09:00:00Z"),      # new
        ]
        result = service._process_and_save(raw_records)
        for record in result.records:
            remember(record)

    expect_equal(result.total, 4, "total")
    expect_equal(result.saved, 1, "saved")
    # filtered + invalid + duplicate = 3
    expect_equal(result.skipped, 3, "skipped")


class _PipelineFetcher:
    """Placeholder fetcher for pipeline tests that never call the fetch layer.

    _process_and_save() only consumes the raw list it is given; the fetcher is
    never used. Supplying this object avoids constructing a real MarketFetcher
    just to test the pipeline. It is NOT a mock of the live integration tests.
    """

    def fetch_all_stocks(self):  # pragma: no cover - never called
        raise AssertionError("pipeline tests must not call the fetcher")


def group_pipeline(reporter: TestReporter) -> None:
    run_group(
        reporter,
        "Processing pipeline (_process_and_save)",
        [
            ("watchlist filtering", check_pipeline_filters_watchlist),
            ("invalid record is skipped", check_pipeline_invalid_record),
            ("duplicate timestamp is skipped", check_pipeline_duplicate_timestamp),
            ("new historical record is saved", check_pipeline_saves_new_record),
            ("MarketDataResult structure", check_pipeline_result_structure),
            ("mixed batch totals", check_pipeline_mixed_accounting),
        ],
    )


# ===========================================================================
# Group: live API integration
# ===========================================================================


def _report_integration_result(method: str, result: MarketDataResult) -> None:
    print(
        f"         {method}: total={result.total} saved={result.saved} "
        f"skipped={result.skipped} source={result.source}"
    )
    expect_true(isinstance(result, MarketDataResult), "result type")
    expect_true(isinstance(result.total, int) and result.total >= 0, "total is a non-negative int")
    expect_true(result.saved >= 0, "saved is non-negative")
    expect_true(result.skipped >= 0, "skipped is non-negative")
    expect_true(result.source in ("live", "fallback"), "source value")


def _run_live(method_name: str, *args, **kwargs) -> MarketDataResult:
    with new_session() as session:
        service = MarketService(session)  # REAL fetcher, real credentials
        try:
            method = getattr(service, method_name)
            result = method(*args, **kwargs) if method_name != "get_kplc" else method()
        except Exception as exc:  # noqa: BLE001
            reason = classify_api_failure(exc)
            if reason:
                raise SkipTest(f"{reason}: {type(exc).__name__}: {exc}") from exc
            raise

    if method_name != "get_kplc" and result.total == 0:
        raise SkipTest("fetcher returned no records (API unavailable or empty response)")

    if method_name == "get_kplc":
        if result is None:
            raise SkipTest("no KPLC record available and none stored in the test database")
        print(
            f"         get_kplc: ticker={result.ticker} price={result.price} "
            f"timestamp={result.timestamp}"
        )
    else:
        _report_integration_result(method_name, result)

    return result


def check_live_get_all() -> None:
    _run_live("get_all_market_data")


def check_live_search() -> None:
    _run_live("search_market_data", "KPLC")


def check_live_top() -> None:
    _run_live("get_top_market_data", limit=5, sort="volume", order="desc")


def check_live_kplc() -> None:
    _run_live("get_kplc")


def group_integration(reporter: TestReporter) -> None:
    run_group(
        reporter,
        "Live API integration (real MarketFetcher)",
        [
            ("get_all_market_data()", check_live_get_all),
            ("search_market_data('KPLC')", check_live_search),
            ("get_top_market_data(limit=5, sort='volume', order='desc')", check_live_top),
            ("get_kplc()", check_live_kplc),
        ],
    )


# ===========================================================================
# Group runners
# ===========================================================================


def run_internal(reporter: TestReporter) -> None:
    """All internal logic tests (no database, no API)."""
    group_validation(reporter)
    group_parsing(reporter)
    group_analytics(reporter)
    group_timestamp(reporter)
    group_orm(reporter)


def run_validation_and_parsing(reporter: TestReporter) -> None:
    """Validation and parsing tests."""
    group_validation(reporter)
    group_parsing(reporter)


def run_analytics_and_timestamp(reporter: TestReporter) -> None:
    """Analytics and timestamp tests."""
    group_analytics(reporter)
    group_timestamp(reporter)


def run_orm(reporter: TestReporter) -> None:
    """ORM construction tests."""
    group_orm(reporter)


def run_dedup(reporter: TestReporter) -> None:
    """Deduplication tests (test database)."""
    group_dedup(reporter)


def run_persistence(reporter: TestReporter) -> None:
    """Database persistence tests."""
    group_persistence(reporter)


def run_pipeline(reporter: TestReporter) -> None:
    """Processing pipeline tests (test database)."""
    group_pipeline(reporter)


def run_live(reporter: TestReporter) -> None:
    """All four live API integration tests (real fetcher)."""
    group_integration(reporter)


def run_recommended(reporter: TestReporter) -> None:
    """The recommended full sequence: internal -> database -> live API."""
    print("\nRunning the recommended sequence: internal -> database -> live API")
    run_internal(reporter)
    run_dedup(reporter)
    run_persistence(reporter)
    run_pipeline(reporter)
    run_live(reporter)


GROUP_RUNNERS = OrderedDict(
    [
        ("internal", run_internal),
        ("validation", run_validation_and_parsing),
        ("analytics", run_analytics_and_timestamp),
        ("orm", run_orm),
        ("dedup", run_dedup),
        ("persistence", run_persistence),
        ("pipeline", run_pipeline),
        ("live", run_live),
        ("all", run_recommended),
    ]
)

# Groups that need a working database connection.
DB_GROUPS = {"dedup", "persistence", "pipeline", "live", "all"}


# ===========================================================================
# Menu
# ===========================================================================

MENU_OPTIONS = OrderedDict(
    [
        ("1", ("internal", "Run all internal logic tests")),
        ("2", ("validation", "Run validation and parsing tests")),
        ("3", ("analytics", "Run analytics and timestamp tests")),
        ("4", ("orm", "Run ORM construction tests")),
        ("5", ("dedup", "Run deduplication tests")),
        ("6", ("persistence", "Run database persistence tests")),
        ("7", ("live", "Run all four live API integration tests")),
        ("8", ("all", "Run everything in the recommended sequence")),
        ("9", (None, "Exit")),
    ]
)


def interactive_menu(reporter: TestReporter) -> None:
    while True:
        print("\nMarketService manual tester")
        print("----------------------------")
        for key, (_, label) in MENU_OPTIONS.items():
            print(f"  {key}. {label}")

        try:
            choice = input("Select an option: ").strip()
        except (EOFError, KeyboardInterrupt):
            print("\nNo selection -- exiting.")
            return

        if choice == "9":
            return

        entry = MENU_OPTIONS.get(choice)
        if entry is None or entry[0] is None:
            print("Invalid selection.")
            continue

        runner = GROUP_RUNNERS[entry[0]]
        runner(reporter)


# ===========================================================================
# Main
# ===========================================================================


def parse_args(argv=None):
    parser = argparse.ArgumentParser(
        description="Manual tester for app/services/market_service.py",
    )
    parser.add_argument(
        "--group",
        choices=list(GROUP_RUNNERS),
        help="run one test group non-interactively",
    )
    parser.add_argument(
        "--all",
        action="store_true",
        help="run the recommended full sequence non-interactively",
    )
    parser.add_argument(
        "--list-groups",
        action="store_true",
        help="print the available groups and exit",
    )
    return parser.parse_args(argv)


def main(argv=None) -> int:
    args = parse_args(argv)

    if args.list_groups:
        print("Available groups:")
        for name, runner in GROUP_RUNNERS.items():
            print(f"  {name:<12} {runner.__doc__ or ''}".rstrip())
        return 0

    reporter = TestReporter()

    print("=" * 72)
    print("MarketService manual tester")
    print("=" * 72)

    test_url = os.environ.get("TEST_DATABASE_URL")
    database_url = os.environ.get("DATABASE_URL")

    errors, warnings = validate_database_settings(test_url, database_url)
    for warning in warnings:
        print(f"WARNING: {warning}")
    if errors:
        print("\nSAFETY CHECK FAILED -- refusing to run:")
        for error in errors:
            print(f"  - {error}")
        return 1

    print(f"Test database: {masked_url(test_url)}")

    if test_url is None:
        # Unreachable because validate_database_settings already errored,
        # but kept explicit for type checkers.
        return 1

    init_database(test_url)
    ready, reason = ping_database()

    group = "all" if args.all else args.group

    if not ready and (group is None or group in DB_GROUPS):
        print(f"\nCRITICAL: could not connect to the test database: {reason}")
        print("Database-backed groups cannot run. Check TEST_DATABASE_URL and MySQL.")
        return 1

    if not ready:
        print(f"\nWARNING: test database unavailable ({reason}); running logic tests only.")

    if group is not None:
        runner = GROUP_RUNNERS[group]
        runner(reporter)
        reporter.print_overall()
        return 0 if reporter.overall()[1] == 0 else 1

    # Interactive mode: require a terminal.
    if not sys.stdin.isatty():
        print(
            "\nNo interactive terminal detected. Pass --all or --group <name> for CI usage."
        )
        return 1

    interactive_menu(reporter)

    passed, failed, skipped = reporter.overall()
    if passed + failed + skipped == 0:
        print("No tests were run.")
        return 0

    reporter.print_overall()
    return 0 if failed == 0 else 1


if __name__ == "__main__":
    sys.exit(main())