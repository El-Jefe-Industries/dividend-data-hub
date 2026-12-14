import csv
import json
import os
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, date
from google import genai
from google.genai import types

# ==============================================================================
# CONFIGURATION
# ==============================================================================
INPUT_CSV = "fundamentals_tickers.csv"
OUTPUT_CSV = "fundamentals.csv"
MODEL_ID = "gemini-3.8-flash"
REFRESH_DAYS = 75               # Cooldown for clean OK rows
PARTIAL_REFRESH_DAYS = 30       # Cooldown for fresh rows with expected MISSING fields (e.g., banks/insurers)
MAX_STALE_DAYS = 400            # Flag/refresh any period_end older than 400 days
REQUEST_TIMEOUT_MS = 65 * 1000  # 65s per-request timeout (SDK expects milliseconds)
MAX_WORKERS = 2                 # 2 workers + 4s pacing prevents RPM burst 429s
MIN_INTERVAL_SEC = 4.0          # Minimum 4 seconds between API requests
MAX_CONSECUTIVE_429 = 3         # Circuit breaker: stop cleanly after 3 consecutive 429s
SAVE_EVERY = 15                 # Checkpoint-save fundamentals.csv every 15 completed tickers
MAX_PER_RUN = int(os.environ.get("MAX_PER_RUN", "40") or "40")
MAX_RUNTIME_MINUTES = float(os.environ.get("MAX_RUNTIME_MINUTES", "18") or "18")
FORCE_REFRESH = os.environ.get("FORCE_REFRESH", "false").strip().lower() == "true"

FIELDNAMES = [
    "Ticker", "Exchange", "Report_Curr", "Period_End",
    "Revenue", "Operating_Income", "DA", "Total_CapEx",
    "Net_Interest", "Income_Tax", "Net_Debt", "Shares_Out",
    "Data_Source", "Last_Updated", "Flag",
]

SYSTEM_INSTRUCTION = """You are a financial data extraction engine for a value investing spreadsheet.
Use Google Search to find the most recent Trailing Twelve Months (TTM) financial figures (or latest full Fiscal Year ONLY if recent quarterly TTM data is unavailable) from official earnings releases, SEDAR+/investor relations, or reliable financial data summaries.

STRICT RULES:
1. RECENCY: Always prioritize the most recent quarterly results and TTM totals. Never return outdated figures if newer filings exist.
2. UNITS: Every financial figure and share count MUST be in MILLIONS (e.g., $1,250,000,000 -> 1250.0; 21,191,530 shares -> 21.19). Never return raw dollars, thousands, or billions.
3. REPORTING CURRENCY: Use the company's official financial statement reporting currency (e.g., CSU reports in USD, TOI.V / Topicus.com reports in EUR, DOL and REI.UN report in CAD). Set report_curr to the 3-letter ISO currency code (e.g., "USD", "CAD", "EUR").
4. TOTAL CAPEX: Return as a POSITIVE number (millions).
5. NET INTEREST: Interest Expense minus Interest Income (positive = net interest expense; negative = net interest income).
6. NET DEBT: Total Debt (short-term + current portion + long-term debt) minus Cash, Cash Equivalents, Marketable Securities (current & non-current), and Non-Marketable Securities. Negative value means Net Cash.
7. REITS (e.g., tickers ending in .UN): For operating_income, use Net Operating Income (NOI) or Operating Income EXCLUDING non-cash fair value gains/losses on investment properties. For total_capex, use sustaining/maintenance capital expenditures, leasing costs, or capital additions to income-producing properties (excluding major property acquisitions). For IFRS REITs that do not record depreciation on investment properties, return null for da.
8. MISSING DATA: If a metric cannot be verified reliably (or does not apply to a bank/insurer), return null rather than guessing.
"""

RESPONSE_SCHEMA = {
    "type": "object",
    "properties": {
        "report_curr": {"type": "string", "description": "3-letter reporting currency code (e.g., USD, CAD, EUR)"},
        "period_end": {"type": "string", "description": "End date of latest reporting period in YYYY-MM-DD format"},
        "period_type": {"type": "string", "description": "TTM or FY"},
        "revenue": {"type": ["number", "null"], "description": "Revenue in millions"},
        "operating_income": {"type": ["number", "null"], "description": "Operating income (or NOI for REITs) in millions"},
        "da": {"type": ["number", "null"], "description": "Depreciation and amortization in millions"},
        "total_capex": {"type": ["number", "null"], "description": "Total capital expenditures in millions (positive)"},
        "net_interest": {"type": ["number", "null"], "description": "Net interest expense (positive) or income (negative) in millions"},
        "income_tax": {"type": ["number", "null"], "description": "Income tax expense in millions"},
        "net_debt": {"type": ["number", "null"], "description": "Total debt minus cash and securities in millions (negative = net cash)"},
        "shares_out": {"type": ["number", "null"], "description": "Diluted shares or units outstanding in millions"},
    },
    "required": [
        "report_curr", "period_end", "period_type", "revenue",
        "operating_income", "da", "total_capex", "net_interest",
        "income_tax", "net_debt", "shares_out",
    ],
}


class RequestPacer:
    """Thread-safe pacer enforcing a minimum interval between Gemini API calls."""

    def __init__(self, min_interval_sec):
        self.min_interval = min_interval_sec
        self.lock = threading.Lock()
        self.next_allowed = 0.0

    def wait(self, stop_event, deadline):
        with self.lock:
            now = time.monotonic()
            if now < self.next_allowed:
                sleep_for = self.next_allowed - now
                self.next_allowed += self.min_interval
            else:
                sleep_for = 0.0
                self.next_allowed = now + self.min_interval
        if sleep_for > 0:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False
            stop_event.wait(timeout=min(sleep_for, remaining))
        return not stop_event.is_set() and time.monotonic() < deadline


class QuotaBreaker:
    """Stops the batch cleanly if consecutive 429 RESOURCE_EXHAUSTED errors occur."""

    def __init__(self, max_consecutive, stop_event):
        self.max_consecutive = max_consecutive
        self.stop_event = stop_event
        self.lock = threading.Lock()
        self.consecutive_429 = 0
        self.tripped = False

    def record_success(self):
        with self.lock:
            self.consecutive_429 = 0

    def record_429(self, ticker, exc):
        with self.lock:
            self.consecutive_429 += 1
            count = self.consecutive_429
            if count >= self.max_consecutive and not self.tripped:
                self.tripped = True
                self.stop_event.set()
                log(
                    f"[CIRCUIT BREAKER] Hit {count} consecutive 429 quota errors (latest: {ticker}). "
                    f"Stopping cleanly and saving completed rows.\n"
                    f"[429 DETAIL] {exc}"
                )
            elif count == 1:
                log(f"[429 DETAIL] {ticker}: {exc}")


def log(msg):
    print(
