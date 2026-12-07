# Purple Signals

**A market-intelligence backend for the Nairobi Securities Exchange (NSE).**
Purple Signals collects NSE prices, Kenyan business news, KNBS macroeconomic data and company fundamentals, turns them into daily features, and produces descriptive signals and alerts through a FastAPI service.

> Signals describe *what is happening* (for example, "volume spike with rising price and positive news"). They are not buy/sell advice, and nothing here claims predictive accuracy.

---

## Table of contents

1. [Why this project exists](#why-this-project-exists)
2. [What is implemented](#what-is-implemented)
3. [Architecture](#architecture)
4. [Tech stack](#tech-stack)
5. [Project structure](#project-structure)
6. [Getting started](#getting-started)
7. [Environment variables](#environment-variables)
8. [Running the pipeline](#running-the-pipeline)
9. [API reference](#api-reference)
10. [How the intelligence works](#how-the-intelligence-works)
11. [Testing](#testing)
12. [Free-tier deployment](#free-tier-deployment)
13. [Limitations](#limitations)
14. [Roadmap](#roadmap)

---

## Why this project exists

Kenyan retail investors have to piece together prices, announcements, inflation and interest-rate data, and news from separate places. Purple Signals puts those sources into one database and one API, and answers a single question:

> *What meaningful market, news, fundamental or macroeconomic activity is happening across NSE-listed equities?*

The design principle is that companies are **data, not code**. Every ticker goes through the same generic pipeline; there is no company-specific logic.

## What is implemented

| Area | Status | Details |
|---|---|---|
| Market data | Done | Fetches NSE quotes from a RapidAPI endpoint, validates and stores them, skips timestamps already stored. Restricted to the watchlist in `config/watchlist.py`. |
| Market features | Done | Per ticker and trading day: 1/5/20-day returns, 5/20-day price SMA, 10/20-day volume averages and ratios, 5/20-day volatility. Index-based windows, so gaps never corrupt a window. |
| News ingestion | Done | 8 default RSS feeds (4 Kenyan, 4 global). Early de-duplication by SHA-256 of the URL, keyword/impact enrichment, relevance filter, explicit company-mention matching stored in `article_securities`. |
| Sentiment | Done | FinBERT (`ProsusAI/finbert`) on headlines; score = P(positive) − P(negative), in [-1, 1]. |
| News features | Done | Per ticker and day: headline count, average and impact-weighted sentiment, sentiment volatility. Market-wide topic sentiment (energy, electricity, oil, macro, government). Headlines after 15:00 EAT roll to the next trading day. |
| Macroeconomics | Done | Inflation, CBK rate, USD/GBP/EUR to KES and diesel price, from KNBS "Leading Economic Indicators" PDFs or from a CSV. Existing values are never overwritten; month-on-month trends are computed. |
| Macro → features | Done | Fills the macro columns of `daily_features` from `macro_data` (NULL columns only). |
| Fundamentals | Done | CSV upload with EPS, revenue, net profit, equity, liabilities and dividends. P/E, dividend yield, margin and debt ratio are calculated when not supplied. |
| Signals | Done | Price + volume + sentiment rules produce `bullish`, `bearish`, `divergence`, `unusual_activity` or `neutral`. |
| Alerts | Done | One active alert per ticker with a create / update / transition / resolve lifecycle, freshness checks and a database-level uniqueness guard. |
| Master analysis API | Done | `GET /analysis` aggregates stored signals, features, alerts, fundamentals and macro data, NSE-wide or per ticker. Read-only. |
| Scheduling | Done | Four scheduler scripts with retries, plus Windows Task Scheduler wrappers. |
| Frontend, Telegram/email alerts, ML forecasting, portfolio tracking | Planned | Not implemented. |

## Architecture

A layered modular monolith: thin routers, service classes that receive a SQLAlchemy session, pure rule modules with no I/O, and scripts for scheduled execution.

```mermaid
flowchart LR
  subgraph Sources
    RA[RapidAPI NSE quotes]
    RSS[RSS feeds]
    KNBS[KNBS PDFs]
    CSV[Macro and fundamentals CSV]
  end

  subgraph Ingestion
    MS[MarketService]
    NI[NewsIngestionService]
    MAC[MacroService / MacroCSVService]
    FUN[FundamentalsService]
  end

  subgraph Features
    MCS[MarketCalculatorService]
    SA[SentimentAnalyzer - FinBERT]
    NFS[NewsFeatureService]
    MFS[MacroFeaturesService]
  end

  RA --> MS
  RSS --> NI
  KNBS --> MAC
  CSV --> MAC
  CSV --> FUN

  MS --> DB[(MySQL)]
  NI --> DB
  MAC --> DB
  FUN --> DB

  DB --> MCS --> DB
  DB --> SA --> NFS --> DB
  DB --> MFS --> DB

  DB --> SIG[SignalService + signal_engine] --> DB
  DB --> ALR[AlertEvaluationService + alert_rules] --> DB
  DB --> API[FastAPI routers]
```

Conventions that hold across the codebase:

- **Routers are thin.** They validate input, call one service method, and map errors to HTTP status codes.
- **Services own business logic** and receive the database session; they never open their own.
- **`intelligence/` is pure.** `signal_engine`, `alert_rules`, `relevance_filter` and `keywords_engine` do no I/O and are easy to unit test.
- **Uniform result envelopes** (`status`, counts, `errors`) and per-row failure isolation: one bad ticker, row or feed does not stop a run.
- **Idempotent writes.** Re-running any stage recomputes or skips; it does not duplicate.
- **No lookahead.** Features and signals use only data available on or before the evaluated day (the one exception is the explicit `next_day_return` / `next_day_direction` target columns).
- **Nairobi time.** Timestamps and trading dates use `Africa/Nairobi` (`core/timeutils.py`).

## Tech stack

Technology	                    |Role
Python 3.12	                    |Application runtime
FastAPI, Uvicorn, Pydantic      | API and validation
SQLAlchemy 2.x, PyMySQL, MySQL	|ORM and storage
Requests, feedparser	        |Market API and RSS
pdfplumber, Camelot, pypdf	    |PDF extraction
rapidfuzz	                    |Text matching
Transformers, PyTorch	        |FinBERT sentiment analysis
NumPy, Pandas	                |Numerical computation and data processing
python-dotenv	                |Environment configuration
python-multipart	            |CSV upload endpoints

The authoritative dependency list is `requirements.txt`.

## Project structure

```text
.
├── main.py                     # FastAPI app, router registration, /health
├── api/                        # HTTP layer (one router per area)
├── services/
│   ├── market_service.py
│   ├── news_ingestion_service.py, headline_repository.py, news_query_service.py
│   ├── macro_service.py, macro_csv_service.py, macro_repository.py, macro_query_service.py
│   ├── fundamentals_service.py
│   ├── feature_service/        # MarketCalculator, NewsFeature, MacroFeature services
│   ├── signal_service/         # SignalService (daily_features -> analysis_results)
│   ├── alert_service/          # AlertEvaluationService (analysis_results -> alerts)
│   └── analysis_service/       # MasterIntelligenceService (GET /analysis)
├── intelligence/               # Pure logic: signal_engine, alert_rules, relevance_filter,
│                               #   keywords_engine, sentiment_analyzer
├── scrapers/                   # External I/O: market_fetcher, rss_news, macro_scraper (KNBS),
│                               #   macro_csv, fundamentals_csv
├── models/                     # SQLAlchemy models
├── schemas/                    # Pydantic response/request models
├── config/                     # watchlist, NSE company registry, signal/alert/analysis thresholds
├── core/                       # Nairobi time helpers, month/period helpers
├── database/                   # engine, session, init_db
├── scripts/                    # Scheduler entry points and .bat wrappers
└── testers/                    # Standalone test scripts
```

Main tables: `market_data`, `daily_features`, `headlines`, `article_securities`, `macro_data`, `fundamentals`, `analysis_results`, `alerts`.

## Getting started

### Prerequisites

- Python 3.12 (the version used by the project's CI configuration)
- MySQL 8.0.16 or newer (the alert table relies on `CHECK` constraints, which older versions ignore)
- A RapidAPI key for the NSE market-data API used by `scrapers/market_fetcher.py`
- Several hundred MB of disk and RAM for the FinBERT model, which is downloaded on first use

### Setup

```bash
# 1. Clone
git clone https://github.com/<your-username>/purple-signals.git
cd purple-signals

# 2. Virtual environment
python -m venv venv
venv\Scripts\activate            # Windows
# source venv/bin/activate       # Linux / macOS

# 3. Dependencies
pip install -r requirements.txt
```

Create the databases (names are examples; a test database must end in `_test`):

```sql
CREATE DATABASE purple_signals      CHARACTER SET utf8mb4;
CREATE DATABASE purple_signals_test CHARACTER SET utf8mb4;
```

Create a `.env` file in the project root (see [Environment variables](#environment-variables)), then start the API:

```bash
uvicorn main:app --reload --port 8000
```

Tables are created automatically on startup (`init_db()` in the FastAPI lifespan). You can also create them without starting the server:

```bash
python -m database.init_db
```

Open **http://localhost:8000/docs** for Swagger UI. `GET /health` returns `{"status": "ok", "service": "Purple Signals"}`.

> `create_all` only creates missing tables; it never alters existing ones. If you change a model on an existing database, apply the change with SQL. There is no migration tool yet.

## Environment variables

Read from `.env` via `python-dotenv`.

| Variable | Required | Used by | Purpose |
|---|---|---|---|
| `DATABASE_URL` | Yes | `database/connection.py` | SQLAlchemy URL, for example `mysql+pymysql://user:password@localhost:3306/purple_signals` |
| `RAPID_API_KEY` | For market data | `scrapers/market_fetcher.py` | RapidAPI key for the NSE quotes API |
| `TEST_DATABASE_URL` | For testers | `testers/test_db_safety.py` and others | MySQL URL of a database whose name ends in `_test` |
| `KNBS_VERIFY_SSL` | No (default `true`) | `scrapers/macro_scraper.py` | Set to `false` to skip SSL verification when downloading KNBS PDFs |
| `KNBS_CA_BUNDLE` | No | `scrapers/macro_scraper.py` | Path to a CA bundle for KNBS downloads |

Never commit `.env`; it is listed in `.gitignore`.

## Running the pipeline

### Order of stages

```text
market refresh -> RSS ingestion -> market features
              -> sentiment scoring -> news features
              -> signals -> alerts
```

The dependency matters: news features update rows that the market-feature stage creates, and signals need at least 20 prior sessions of volume per ticker.

### Scheduler scripts (`scripts/`)

| Script | Steps | Run with |
|---|---|---|
| `ingestion_scheduler.py` | market refresh, RSS ingestion, market features | `python -m scripts.ingestion_scheduler` |
| `sentiment_scheduler.py` | score unscored headlines, then news features | `python -m scripts.sentiment_scheduler` |
| `signal_scheduler.py` | combined signals for the latest 30 sessions | `python -m scripts.signal_scheduler` |
| `alert_scheduler.py` | evaluate signals and update alerts | `python -m scripts.alert_scheduler` |

Each step retries up to 3 times with a 5-minute delay, and the process exits non-zero if a step ultimately fails. On Windows, `scripts/run_ingestion.bat`, `run_sentiment.bat`, `run_signals.bat` and `run_alerts.bat` wrap these for Task Scheduler and write dated logs to `logs/` (files older than 8 days are deleted). Schedule them in the order above, with gaps long enough for the previous job to finish. For a cloud setup see [Free-tier deployment](#free-tier-deployment).

### Data that is loaded manually

- **Macro (KNBS PDF):** `POST /macro` with the URL of a "Leading Economic Indicators" PDF.
- **Macro (CSV):** `MacroCSVService.ingest_csv(path)` with columns `month,year,inflation,fuel_price,cbk_rate,usd_kes_rate,euro_kes_rate,pounds_kes_rate[,report_date]`. There is no HTTP endpoint for this yet.
- **Macro → features:** `POST /features/macro-features` (add `?backfill=true` for historical rows).
- **Fundamentals:** `POST /fundamentals/ingest` with a CSV (see the API table for columns).

### Quick first run

```bash
uvicorn main:app --port 8000
curl -X POST http://localhost:8000/market-data/
curl -X POST http://localhost:8000/news/ingest/all
curl -X PUT  http://localhost:8000/sentiment/update-unsentimental
python -m scripts.ingestion_scheduler      # builds daily_features
python -m scripts.signal_scheduler
curl -X POST http://localhost:8000/alerts/evaluate
curl "http://localhost:8000/analysis?ticker=KPLC"
```

Expect empty signals until a ticker has more than 20 stored sessions.

## API reference

Interactive documentation lives at `/docs`. Routes below are grouped by area.

### System

| Method | Route | Purpose |
|---|---|---|
| GET | `/` | Welcome message and link to docs |
| GET | `/health` | Liveness check |

### Market data (`/market-data`)

| Method | Route | Purpose |
|---|---|---|
| POST | `/market-data/` | Fetch all NSE quotes from the API, persist new ones |
| GET | `/market-data/search?q=KPLC` | Fetch and persist quotes matching a ticker or name |
| GET | `/market-data/top?limit=5&sort=volume&order=desc` | Fetch and persist a ranked subset |
| GET | `/market-data/kplc` | Fetch and persist the latest KPLC quote |

These endpoints write to the database as a side effect, even the `GET` ones.

### News (`/news`)

| Method | Route | Purpose |
|---|---|---|
| GET | `/news/` | Search headlines (`keyword`, `category`, `source`, `min_impact_score`, `page`, `page_size`) |
| GET | `/news/latest` | Newest headlines |
| GET | `/news/high-impact` | Highest impact score first |
| GET | `/news/nse-relevant` | Headlines tagged as relevant to NSE stocks |
| GET | `/news/by-keyword/{keyword}`, `/by-category/{category}`, `/by-source/{source}` | Filtered lists |
| GET | `/news/sources`, `/categories`, `/keywords` | Distinct values for filters |
| POST | `/news/ingest` | Ingest one feed (`{"url": "...", "label": "...", "region": "kenya"}`) |
| POST | `/news/ingest/all`, `/ingest/kenya`, `/ingest/global` | Ingest the configured feeds |
| POST | `/news/ingest/custom` | Ingest any RSS/Atom URL |
| GET | `/news/feeds`, `/news/health` | Feed registry and ingestion health |

### Sentiment (`/sentiment`)

| Method | Route | Purpose |
|---|---|---|
| PUT | `/sentiment/analyze` | Score arbitrary text (`{"text": "..."}`), no database access |
| PUT | `/sentiment/analyze-record/{headline_id}` | Preview a stored headline's score (not saved) |
| PUT | `/sentiment/analyze-batch` | Preview several headlines (`{"headline_ids": [...]}`) |
| PUT | `/sentiment/update-unsentimental` | Score and save every headline without a score |
| PUT | `/sentiment/update-all` | Recompute and save all scores |

### Fundamentals (`/fundamentals`)

| Method | Route | Purpose |
|---|---|---|
| POST | `/fundamentals/ingest` | Upload a `.csv` (max 5 MB). Required columns: `ticker, report_date, eps, revenue, net_profit, shareholders_equity, total_liabilities, dividend_per_share`; optional: `pe_ratio, dividend_yield, debt_ratio, net_profit_margin` |
| GET | `/fundamentals/latest?ticker=KPLC` | Latest report plus current price and live P/E |
| GET | `/fundamentals/history?ticker=&limit=10&offset=0` | Paginated history |

Tickers must exist in `config/nse_companies.py`. Money columns are scaled by each company's `units_multiplier` (default: KES millions), so confirm the units in the source statement.

### Macroeconomics

| Method | Route | Purpose |
|---|---|---|
| POST | `/macro` | Ingest all indicators from a KNBS PDF (`{"pdf_url": "https://..."}`) |
| POST | `/macro/inflation`, `/exchange`, `/cbr`, `/fuel` | Ingest one indicator |
| GET | `/macroeconomics/latest`, `/latest-year`, `/summary`, `/statistics` | Snapshots and summaries |
| GET | `/macroeconomics/month/{year}/{month}`, `/year/{year}`, `/report-date?date=` | Lookups |
| GET | `/macroeconomics/history`, `/history/{indicator}`, `/history-between` | Paginated history (`indicator`: inflation, fuel, exchange, cbr) |
| GET | `/macroeconomics/statistics/{indicator}` | Min / max / average / latest per indicator |
| GET | `/macroeconomics/compare/months`, `/compare/years`, `/compare/periods` | Comparisons |
| GET | `/macroeconomics/search` | Filter by month, year and value ranges |
| POST | `/features/macro-features?backfill=false` | Copy macro values into `daily_features` |

### Signals, alerts and analysis

| Method | Route | Purpose |
|---|---|---|
| GET | `/signals/` | Query signals (`ticker`, `signal`, `trading_date`, `limit`, `offset`) |
| POST | `/alerts/evaluate` | Evaluate the latest signals and create/update/resolve alerts (optional `?ticker=`) |
| GET | `/alerts` | Query alerts (`ticker`, `status`, `alert_type`, `limit`, `offset`) |
| GET | `/analysis` | NSE-wide summary plus a paginated list of securities (`limit`, `offset`) |
| GET | `/analysis?ticker=KPLC` | Full intelligence for one ticker; unknown ticker returns 404 |

`/analysis` is read-only. It returns the latest stored signal, features, active alerts, fundamentals and macro indicators, with freshness flags (`is_stale`) so consumers can see how old each piece is. Missing data is returned as `null`, never as zero.

## How the intelligence works

**Signal rules** (`intelligence/signal_engine.py`, thresholds in `config/signal_config.py`):

- *Price*: daily return of at least ±2%.
- *Volume spike*: today's shares are at least 3× the mean of the previous 20 sessions **and** above a floor based on the stock's liquidity tier.
- *Sentiment*: impact-weighted score of at least +0.20 (positive) or at most −0.20 (negative), with at least one scored headline. Missing news is "not available", not "neutral".

| Condition | Signal |
|---|---|
| Spike, price up, sentiment positive | `bullish` (strong) |
| Spike, price up, sentiment neutral or missing | `bullish` (moderate) |
| Spike, price down, sentiment negative | `bearish` (strong) |
| Spike, price down, sentiment neutral or missing | `bearish` (moderate) |
| Price and sentiment point in opposite directions | `divergence` |
| Spike with no clear price direction | `unusual_activity` |
| Anything else | `neutral` |

`confidence_score` is the share of the three components that support the signal. A ticker with fewer than 20 prior sessions is skipped rather than stored as "neutral".

**Alerts** (`intelligence/alert_rules.py`, `services/alert_service/`): severity is `high` for strong, `medium` for moderate, `low` for unqualified signals and `info` for neutral. A change of classification resolves the old alert and creates a new one in a single transaction. Missing, stale or older signals never resolve or overwrite an existing alert. Freshness limits are in `config/alert_config.py`.

**News relevance** (`intelligence/relevance_filter.py`): an article is kept if it explicitly mentions a listed company (matched by ticker symbol or company-name aliases), or is Kenya-anchored with economic keywords, or (for global feeds) hits a known transmission channel such as oil or US rates. Associations are stored in `article_securities`.

## Testing

Tests are standalone scripts (not pytest) that print `[PASS]` / `[FAIL]` / `[SKIP]` and exit non-zero on failure. Run them from the project root as modules:

```bash
python -m testers.test_AlertService
python -m testers.test_MasterIntelligenceService
python -m testers.test_news_ingestion
python -m testers.test_SignalService --no-db       # rule engine only, no database
python -m testers.test_market_service --all
```

**Test and production databases are kept apart.** `testers/test_db_safety.py` refuses to run destructive testers unless `TEST_DATABASE_URL` is set, is a MySQL URL, names a database ending in `_test`, and does not point at the same database as `DATABASE_URL`. The testers that use it drop and recreate the tables they exercise inside the test database.

Some testers (`test_SignalService` without `--no-db`, `test_MacroFeatures`, `test_MarketCalculatorService`, `test_macro_csv`) use the application's `DATABASE_URL` and write rows. Point `DATABASE_URL` at a throwaway database before running them.

## Free-tier deployment

The project can run for free, with the pipeline executing only in scheduled windows instead of all day:

| Piece | Free option | Notes |
|---|---|---|
| Scheduled pipeline | GitHub Actions cron | `.github/workflows/scheduled-pipeline.yml` runs the four scheduler scripts in order, weekdays after the NSE close. Free for public repositories. |
| MySQL | A free MySQL-compatible serverless database, for example TiDB Cloud Starter | Verify the app against it with the testers first. |
| API (optional) | A free web service such as Render | Sleeps when idle and has limited memory, so avoid loading FinBERT there. |

Set `DATABASE_URL` and `RAPID_API_KEY` as repository secrets. Cron times in GitHub Actions are UTC; Nairobi is UTC+3.

## Limitations

- **Third-party dependency:** market data comes from one RapidAPI NSE endpoint; if it changes or is unavailable, ingestion fails (no substitute data is ever used).
- **PDF extraction is layout-dependent:** the KNBS extractor finds tables by title and scores candidate pages. A change in KNBS report layout can break it.
- **Manual inputs:** macro (PDF URL or CSV) and fundamentals (CSV) are loaded by hand; they are not scheduled.
- **Scope:** market data is limited to the watchlist in `config/watchlist.py`; fundamentals and news matching use the registry in `config/nse_companies.py`. Registry reporting units are provisional and must be verified per company.
- **No trading calendar:** a trading day is any day with stored data; weekends and holidays are handled by gaps, not a calendar.
- **No authentication, no migrations, no frontend.**
- **Cold start:** signals need 20 prior sessions per ticker.
- **Volatility** is a rolling mean of absolute daily % change, a proxy rather than a standard deviation of returns.
- **Heavy dependency:** FinBERT needs the `transformers` stack and a model download.

## Roadmap

- Trailing-window recomputation for features and signals, with full rebuilds kept for backfills
- Database indexes for `market_data (ticker, timestamp)` and `headlines.published_at`
- Concurrent RSS fetching
- Alembic migrations
- Convert testers to `pytest` and run them in CI
- Trading calendar
- Web dashboard with charts; Telegram and email alert delivery
- Later: forecasting and backtesting on the stored feature history