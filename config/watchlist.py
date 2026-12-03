from config.nse_companies import NSE_COMPANIES

WATCHLIST: tuple[str, ...] = (
    "SCOM", "EQTY", "KCB", "COOP", "ABSA", "NCBA", "IMH", "SBIC", "SCBK",
    "KPC", "KPLC", "KEGN", "EABL", "BAT", "UNGA", "JUB", "BRIT", "NMG",
    "CRWN", "CTUM", "NSE", "DNTE",
)
WATCHLIST_SET = frozenset(WATCHLIST)

def unknown_tickers() -> list[str]:
    """Watchlist entries missing from the registry (config/startup check)."""
    return sorted(WATCHLIST_SET - set(NSE_COMPANIES))