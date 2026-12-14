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
    print(msg, flush=True)


def is_429_error(exc):
    msg = str(exc).upper()
    return "429" in msg or "RESOURCE_EXHAUSTED" in msg


def is_period_stale(period_end_str):
    if not period_end_str:
        return True
    try:
        p_date = datetime.strptime(period_end_str.strip(), "%Y-%m-%d").date()
        return (date.today() - p_date).days > MAX_STALE_DAYS
    except ValueError:
        return True


def parse_last_updated(row):
    if not row or not row.get("Last_Updated"):
        return date(1970, 1, 1)
    try:
        return datetime.strptime(row["Last_Updated"].strip(), "%Y-%m-%d").date()
    except ValueError:
        return date(1970, 1, 1)


def should_skip(existing_row):
    if FORCE_REFRESH or not existing_row:
        return False

    data_source = existing_row.get("Data_Source", "")
    flag = existing_row.get("Flag", "")
    period_end = existing_row.get("Period_End", "")

    if not data_source.startswith("AI_") or data_source == "AI_ERROR":
        return False
    if is_period_stale(period_end) or "STALE_PERIOD" in flag or "REVIEW:" in flag:
        return False

    age = (date.today() - parse_last_updated(existing_row)).days
    if flag.startswith("OK"):
        return age < REFRESH_DAYS

    if flag.startswith("MISSING:") and (existing_row.get("Revenue") or existing_row.get("Operating_Income")):
        return age < PARTIAL_REFRESH_DAYS

    return False


def queue_priority(prev_row):
    if not prev_row or not prev_row.get("Period_End"):
        return (0, date(1970, 1, 1))
    src = prev_row.get("Data_Source", "")
    flag = prev_row.get("Flag", "")
    last_upd = parse_last_updated(prev_row)
    if not src.startswith("AI_") or src == "AI_ERROR" or "STALE_PERIOD" in flag or "REVIEW:" in flag:
        return (1, last_upd)
    return (2, last_upd)


def clean_num(val, force_positive=False):
    if val is None or val == "":
        return None
    try:
        num = round(float(val), 2)
        return abs(num) if force_positive else num
    except (ValueError, TypeError):
        return None


def parse_json_response(text):
    if not text:
        raise ValueError("Model returned empty response text")
    cleaned = text.strip()
    if cleaned.startswith("```"):
        cleaned = re.sub(r"^```(?:json)?\s*", "", cleaned)
        cleaned = re.sub(r"\s*```$", "", cleaned)
    return json.loads(cleaned)


def validate_data(data, period_end, is_reit, prev_row):
    flags = []

    checks = [
        ("Rev", data["revenue"]),
        ("OpInc", data["operating_income"]),
        ("CapEx", data["total_capex"]),
        ("Tax", data["income_tax"]),
        ("NetDebt", data["net_debt"]),
        ("Shares", data["shares_out"]),
    ]
    if not is_reit:
        checks.insert(2, ("DA", data["da"]))

    missing = [name for name, val in checks if val is None]
    if missing:
        flags.append(f"MISSING: {','.join(missing)}")

    if is_period_stale(period_end):
        flags.append("REVIEW: STALE_PERIOD")

    shares = data["shares_out"]
    rev = data["revenue"]
    if shares is not None and (shares <= 0 or shares > 50000):
        flags.append("REVIEW: Shares_Units")
    if rev is not None and rev <= 0:
        flags.append("REVIEW: Rev<=0")

    if prev_row and shares is not None:
        prev_shares = clean_num(prev_row.get("Shares_Out"))
        if prev_shares and prev_shares > 0:
            ratio = shares / prev_shares
            if ratio > 5.0 or ratio < 0.2:
                flags.append("REVIEW: Shares_Jump")

    return " | ".join(flags) if flags else "OK"


def write_output_csv(filepath, tickers, existing_rows):
    """Atomically writes fundamentals.csv so checkpoints are never half-written."""
    tmp_path = filepath + ".tmp"
    seen = set()
    written = 0
    with open(tmp_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=FIELDNAMES)
        writer.writeheader()
        for t in tickers:
            tk = t["Ticker"].strip()
            if tk in existing_rows and tk not in seen:
                writer.writerow(existing_rows[tk])
                seen.add(tk)
                written += 1
    os.replace(tmp_path, filepath)
    return written


def extract_ticker(client, row, prev_row, pacer, breaker, stop_event, deadline):
    if stop_event.is_set() or time.monotonic() >= deadline:
        return None
    if not pacer.wait(stop_event, deadline):
        return None

    ticker = row["Ticker"].strip()
    exchange = row["Exchange"].strip()
    hint_curr = row.get("Currency", "CAD").strip().upper() or "CAD"
    company_name = (row.get("Company_Name") or "").strip()
    today = date.today()
    curr_year = today.year

    is_reit = ticker.upper().endswith(".UN")
    name_label = f" — {company_name}" if company_name else ""
    reit_note = (
        " Note: This is a Canadian REIT—use NOI (excluding non-cash fair value property adjustments) for operating_income, "
        "and sustaining/maintenance CapEx or capital additions to income properties (excluding major acquisitions) for total_capex."
        if is_reit else ""
    )

    prompt = (
        f"Extract the latest Trailing Twelve Months (TTM) fundamentals for {ticker}{name_label} "
        f"(Exchange: {exchange}, expected reporting currency: {hint_curr}).{reit_note} "
        f"Today is {today.isoformat()}. Search specifically for the most recent {curr_year} quarterly earnings "
        f"(Q1/Q2/Q3/Q4 {curr_year}) and {curr_year} TTM results first; only fall back to FY{curr_year - 1} if {curr_year} "
        f"quarterly data cannot be verified. Do not use outdated {curr_year - 2} figures. "
        f"Return all monetary amounts and shares outstanding in MILLIONS in the company's official reporting currency."
    )

    log(f"[START] {ticker}{name_label} ({exchange})...")
    t0 = time.time()

    try:
        response = client.models.generate_content(
            model=MODEL_ID,
            contents=prompt,
            config=types.GenerateContentConfig(
                system_instruction=SYSTEM_INSTRUCTION,
                thinking_config=types.ThinkingConfig(
                    thinking_level=types.ThinkingLevel.LOW,
                ),
                tools=[types.Tool(google_search=types.GoogleSearch())],
                response_mime_type="application/json",
                response_json_schema=RESPONSE_SCHEMA,
            ),
        )
        raw = parse_json_response(response.text)
    except Exception as exc:
        elapsed = round(time.time() - t0, 1)
        if is_429_error(exc):
            log(f"[429] {ticker} quota exhausted in {elapsed}s.")
            breaker.record_429(ticker, exc)
            return None  # Do not write AI_ERROR spam; leave untouched for next run

        log(f"[ERROR] {ticker} failed in {elapsed}s: {exc}")
        if prev_row and prev_row.get("Period_End"):
            return prev_row
        return {
            "Ticker": ticker, "Exchange": exchange, "Report_Curr": hint_curr,
            "Period_End": "", "Revenue": "", "Operating_Income": "", "DA": "",
            "Total_CapEx": "", "Net_Interest": "", "Income_Tax": "", "Net_Debt": "",
            "Shares_Out": "", "Data_Source": "AI_ERROR",
            "Last_Updated": today.isoformat(), "Flag": f"AI_FAILED: {str(exc)[:80]}",
        }

    breaker.record_success()
    elapsed = round(time.time() - t0, 1)
    parsed = {
        "revenue": clean_num(raw.get("revenue")),
        "operating_income": clean_num(raw.get("operating_income")),
        "da": clean_num(raw.get("da")),
        "total_capex": clean_num(raw.get("total_capex"), force_positive=True),
        "net_interest": clean_num(raw.get("net_interest")),
        "income_tax": clean_num(raw.get("income_tax")),
        "net_debt": clean_num(raw.get("net_debt")),
        "shares_out": clean_num(raw.get("shares_out")),
    }

    report_curr = (raw.get("report_curr") or hint_curr).strip().upper()
    period_end = (raw.get("period_end") or "").strip()
    period_type = (raw.get("period_type") or "TTM").strip().upper()
    data_source = f"AI_{period_type}" if period_type in ("TTM", "FY") else "AI_TTM"
    flag = validate_data(parsed, period_end, is_reit, prev_row)

    log(f"[OK] {ticker} in {elapsed}s | {report_curr} | {period_end} | {data_source} | {flag}")

    return {
        "Ticker": ticker,
        "Exchange": exchange,
        "Report_Curr": report_curr,
        "Period_End": period_end,
        "Revenue": "" if parsed["revenue"] is None else parsed["revenue"],
        "Operating_Income": "" if parsed["operating_income"] is None else parsed["operating_income"],
        "DA": "" if parsed["da"] is None else parsed["da"],
        "Total_CapEx": "" if parsed["total_capex"] is None else parsed["total_capex"],
        "Net_Interest": "" if parsed["net_interest"] is None else parsed["net_interest"],
        "Income_Tax": "" if parsed["income_tax"] is None else parsed["income_tax"],
        "Net_Debt": "" if parsed["net_debt"] is None else parsed["net_debt"],
        "Shares_Out": "" if parsed["shares_out"] is None else parsed["shares_out"],
        "Data_Source": data_source,
        "Last_Updated": today.isoformat(),
        "Flag": flag,
    }


def main():
    if not os.environ.get("GEMINI_API_KEY"):
        raise RuntimeError("Missing GEMINI_API_KEY environment variable.")

    # Do NOT auto-retry 429 inside the SDK so our circuit breaker catches it immediately
    client = genai.Client(
        http_options=types.HttpOptions(
            timeout=REQUEST_TIMEOUT_MS,
            retry_options=types.HttpRetryOptions(
                attempts=2,
                initial_delay=3.0,
                http_status_codes=[408, 500, 502, 503, 504],
            ),
        )
    )

    existing_rows = {}
    if os.path.exists(OUTPUT_CSV):
        with open(OUTPUT_CSV, "r", newline="", encoding="utf-8") as f:
            for r in csv.DictReader(f):
                existing_rows[r["Ticker"]] = r

    with open(INPUT_CSV, "r", newline="", encoding="utf-8") as f:
        tickers = list(csv.DictReader(f))

    to_process = []
    skipped = 0
    for row in tickers:
        if row.get("Source", "").strip().upper() == "CANADA_AI":
            tk = row["Ticker"].strip()
            prev = existing_rows.get(tk)
            if should_skip(prev):
                skipped += 1
                continue
            to_process.append((row, prev))

    to_process.sort(key=lambda item: queue_priority(item[1]))

    total_due = len(to_process)
    if total_due > MAX_PER_RUN:
        log(f"[INFO] {total_due} CANADA_AI tickers due ({skipped} skipped); capping this run at MAX_PER_RUN={MAX_PER_RUN}.")
        to_process = to_process[:MAX_PER_RUN]
    else:
        log(f"[INFO] {total_due} CANADA_AI tickers due ({skipped} skipped).")

    processed = 0
    if to_process:
        stop_event = threading.Event()
        pacer = RequestPacer(MIN_INTERVAL_SEC)
        breaker = QuotaBreaker(MAX_CONSECUTIVE_429, stop_event)
        deadline = time.monotonic() + (MAX_RUNTIME_MINUTES * 60)

        log(
            f"[INFO] Processing up to {len(to_process)} CANADA_AI tickers with {MAX_WORKERS} workers "
            f"({MIN_INTERVAL_SEC:.0f}s pacing, 429 breaker={MAX_CONSECUTIVE_429}, stop at {MAX_RUNTIME_MINUTES:.0f} min)..."
        )
        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
            futures = {
                executor.submit(extract_ticker, client, row, prev, pacer, breaker, stop_event, deadline): row["Ticker"].strip()
                for row, prev in to_process
            }
            for future in as_completed(futures):
                tk = futures[future]
                try:
                    result = future.result()
                except Exception as exc:
                    log(f"[ERROR] Unexpected worker error for {tk}: {exc}")
                    continue

                if result is None:
                    continue

                existing_rows[tk] = result
                processed += 1

                if processed % SAVE_EVERY == 0:
                    written = write_output_csv(OUTPUT_CSV, tickers, existing_rows)
                    log(f"[CHECKPOINT] Saved progress after {processed} tickers ({written} total rows in {OUTPUT_CSV}).")

                if not stop_event.is_set() and time.monotonic() >= deadline:
                    stop_event.set()
                    log(f"[INFO] Reached {MAX_RUNTIME_MINUTES:.0f}-minute budget; finishing in-flight tickers and saving...")

    written = write_output_csv(OUTPUT_CSV, tickers, existing_rows)
    log(f"Done! Processed {processed} CANADA_AI tickers. Total rows in {OUTPUT_CSV}: {written}.")


if __name__ == "__main__":
    main()
