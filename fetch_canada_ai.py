import csv
import json
import math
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

# Default to gemini-2.5-flash:
# - Paid tier includes 1,500 FREE grounded prompts/day (billed per prompt, not per search query)
# - ~$0.30/1M input, ~$2.50/1M output with thinking_budget=0
# Override via CANADA_AI_MODEL env var (e.g., "gemini-3.1-flash-lite") if ever needed.
MODEL_ID = os.environ.get("CANADA_AI_MODEL", "gemini-3.5-flash-lite").strip() or "gemini-3.5-flash-lite"

REFRESH_DAYS = 90               # Quarterly cooldown for clean OK rows
PARTIAL_REFRESH_DAYS = 90       # Quarterly cooldown for banks/insurers with expected missing fields
MAX_STALE_DAYS = 400            # Refresh any period_end older than 400 days
REQUEST_TIMEOUT_MS = 65 * 1000  # 65s per-request timeout (SDK expects milliseconds)
MAX_WORKERS = 2                 # 2 workers + 2.5s pacing avoids burst 429s
MIN_INTERVAL_SEC = 2.5          # Minimum 2.5 seconds between API requests
MAX_CONSECUTIVE_429 = 3         # Circuit breaker: stop cleanly after 3 consecutive 429s
MAX_SEARCH_QUERIES = int(os.environ.get("MAX_SEARCH_QUERIES", "500") or "500")
SAVE_EVERY = 15                 # Checkpoint-save fundamentals.csv every 15 completed tickers
MAX_PER_RUN = int(os.environ.get("MAX_PER_RUN", "40") or "40")
MAX_RUNTIME_MINUTES = float(os.environ.get("MAX_RUNTIME_MINUTES", "18") or "18")
FORCE_REFRESH = os.environ.get("FORCE_REFRESH", "false").strip().lower() == "true"

# Token pricing estimates ($ per 1M tokens) for run-end telemetry
MODEL_PRICING = {
    "gemini-2.5-flash": (0.30, 2.50, "per_prompt"),
    "gemini-2.5-flash-lite": (0.10, 0.40, "per_prompt"),
    "gemini-3.1-flash-lite": (0.25, 1.50, "per_query"),
    "gemini-3.5-flash-lite": (0.25, 1.50, "per_query"),
    "gemini-3.8-flash": (0.75, 3.75, "per_query"),
}

FIELDNAMES = [
    "Ticker", "Exchange", "Report_Curr", "Period_End",
    "Revenue", "Operating_Income", "DA", "Total_CapEx",
    "Net_Interest", "Income_Tax", "Net_Debt", "Shares_Out",
    "Data_Source", "Last_Updated", "Flag",
]

SYSTEM_INSTRUCTION = """You are a precise financial data extraction engine for a value investing spreadsheet.
Use Google Search efficiently (aim for 1 to 2 targeted searches per ticker) to retrieve the most recent Trailing Twelve Months (TTM) financials from reliable financial summary pages (e.g., StockAnalysis, Macrotrends, Morningstar, TradingView, TMX Money, or official investor relations summaries). Only fall back to latest full Fiscal Year (FY) if TTM is unavailable.

STRICT RULES:
1. EFFICIENCY: Prefer pre-aggregated TTM financial summaries rather than searching for 4 separate quarterly press releases.
2. UNITS: Every monetary figure and share count MUST be in MILLIONS (e.g., $1,250,000,000 -> 1250.0; 21,191,530 shares -> 21.19). Never return raw dollars, thousands, or billions.
3. REPORTING CURRENCY: Use the company's official financial statement reporting currency (e.g., CSU.TO reports in USD, TOI.V reports in EUR, DOL.TO and REI.UN report in CAD). Set report_curr to the 3-letter ISO code ("USD", "CAD", "EUR", etc.).
4. TOTAL CAPEX: Return as a POSITIVE number (millions).
5. NET INTEREST: Interest Expense minus Interest Income (positive = net interest expense; negative = net interest income).
6. NET DEBT: Total Debt (short-term + current portion + long-term debt) minus Cash, Cash Equivalents, Short-Term Investments, and Marketable Securities. Negative value means Net Cash.
7. CANADIAN REITS (tickers ending in .UN): For operating_income, use Net Operating Income (NOI) or Operating Income EXCLUDING non-cash fair value gains/losses on investment properties. For total_capex, use sustaining/maintenance CapEx or capital additions to income-producing properties (excluding major acquisitions). For IFRS REITs without property depreciation, return null for da.
8. BANKS & INSURERS: Return null for fields that do not apply (e.g., total_capex, net_debt, da) rather than guessing.
9. MISSING DATA: If any metric cannot be verified reliably, return null.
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

JSON_FORMAT_INSTRUCTION = """
Return ONLY a single raw JSON object (no markdown, no explanation) with these exact keys and types (numbers in MILLIONS, or null):
{
  "report_curr": "CAD",
  "period_end": "2026-09-30",
  "period_type": "TTM",
  "revenue": 1234.56,
  "operating_income": 234.56,
  "da": 45.67,
  "total_capex": 50.0,
  "net_interest": 12.34,
  "income_tax": 40.0,
  "net_debt": 500.0,
  "shares_out": 100.25
}
"""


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
    """Stops the batch cleanly on consecutive 429s, model-access errors, or search query cap."""

    def __init__(self, max_consecutive, max_queries, stop_event):
        self.max_consecutive = max_consecutive
        self.max_queries = max_queries
        self.stop_event = stop_event
        self.lock = threading.Lock()
        self.consecutive_429 = 0
        self.tripped = False

        # Telemetry totals
        self.api_calls = 0
        self.total_queries = 0
        self.total_in_tokens = 0
        self.total_out_tokens = 0
        self.total_thought_tokens = 0

    def record_success(self, in_tok, out_tok, thought_tok, query_count):
        with self.lock:
            self.consecutive_429 = 0
            self.api_calls += 1
            self.total_in_tokens += in_tok
            self.total_out_tokens += out_tok
            self.total_thought_tokens += thought_tok
            self.total_queries += query_count

            if self.max_queries > 0 and self.total_queries >= self.max_queries and not self.tripped:
                self.tripped = True
                self.stop_event.set()
                log(
                    f"[QUERY CAP] Reached MAX_SEARCH_QUERIES={self.max_queries} "
                    f"(used {self.total_queries} queries across {self.api_calls} calls). "
                    f"Stopping cleanly and saving progress."
                )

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

    def trip_fatal_model_error(self, ticker, exc):
        with self.lock:
            if not self.tripped:
                self.tripped = True
                self.stop_event.set()
                log(
                    f"[MODEL ACCESS ERROR] Model '{MODEL_ID}' rejected request for {ticker}: {exc}\n"
                    f"Tip: If your project does not have access to '{MODEL_ID}', "
                    f"set CANADA_AI_MODEL=gemini-3.1-flash-lite in your workflow env."
                )

    def log_cost_summary(self, model_id):
        in_rate, out_rate, grounding_mode = MODEL_PRICING.get(model_id.lower(), (0.30, 2.50, "unknown"))
        token_cost = (
            (self.total_in_tokens / 1_000_000) * in_rate
            + ((self.total_out_tokens + self.total_thought_tokens) / 1_000_000) * out_rate
        )
        avg_q = (self.total_queries / self.api_calls) if self.api_calls else 0.0

        if grounding_mode == "per_prompt":
            grounding_note = (
                f"per-prompt billing ({self.api_calls} prompts; "
                f"1,500/day FREE on Gemini 2.5 Paid Tier -> $0.00 grounding)"
            )
        elif grounding_mode == "per_query":
            paid_q_cost = (self.total_queries / 1_000) * 14.0
            grounding_note = (
                f"per-query billing ({self.total_queries} queries; "
                f"$0.00 if within 5,000/mo free pool, else ~${paid_q_cost:.2f} @ $14/1K)"
            )
        else:
            grounding_note = f"{self.total_queries} search queries across {self.api_calls} calls"

        log(
            f"[COST SUMMARY] Model: {model_id} | Calls: {self.api_calls} | "
            f"Search queries: {self.total_queries} (avg {avg_q:.1f}/ticker) | "
            f"Tokens: {self.total_in_tokens:,} in / {self.total_out_tokens:,} out / {self.total_thought_tokens:,} thought | "
            f"Est. token cost: ${token_cost:.4f} | Grounding: {grounding_note}"
        )


def log(msg):
    print(msg, flush=True)


def supports_native_json_with_search(model_id):
    lowered = model_id.lower()
    return not ("gemini-2.5" in lowered or "gemini-2.0" in lowered)


def build_thinking_config(model_id):
    lowered = model_id.lower()
    if "gemini-2.5" in lowered:
        # Disable thinking tokens on 2.5 Flash/Flash-Lite to keep output token costs tiny
        return types.ThinkingConfig(thinking_budget=0)
    if "gemini-3" in lowered:
        level = getattr(types.ThinkingLevel, "MINIMAL", types.ThinkingLevel.LOW)
        return types.ThinkingConfig(thinking_level=level)
    return None


def is_429_error(exc):
    msg = str(exc).upper()
    return "429" in msg or "RESOURCE_EXHAUSTED" in msg


def is_model_access_error(exc):
    msg = str(exc).upper()
    return (
        ("404" in msg and "NOT_FOUND" in msg)
        or ("403" in msg and "PERMISSION_DENIED" in msg)
        or "MODEL IS NOT FOUND" in msg
        or "NOT SUPPORTED FOR GENERATECONTENT" in msg
    )


def normalize_period_end(period_end_str):
    if not period_end_str:
        return ""
    s = str(period_end_str).strip()
    m = re.search(r"\d{4}-\d{2}-\d{2}", s)
    return m.group(0) if m else s[:10]


def is_period_stale(period_end_str):
    norm = normalize_period_end(period_end_str)
    if not norm:
        return True
    try:
        p_date = datetime.strptime(norm, "%Y-%m-%d").date()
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

    # Keep partial bank/insurer rows for 90 days as long as core income metrics exist;
    # re-queue completely empty rows (e.g., missing both Revenue and Operating_Income) immediately.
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
    if flag.startswith("MISSING:") and not (prev_row.get("Revenue") or prev_row.get("Operating_Income")):
        return (1, last_upd)
    return (2, last_upd)


def clean_num(val, force_positive=False):
    if val is None or val == "" or isinstance(val, bool):
        return None
    if isinstance(val, str):
        cleaned = val.strip().replace(",", "").replace("$", "")
        if not cleaned or cleaned.lower() in {"null", "none", "n/a", "na"}:
            return None
        val = cleaned
    try:
        num = float(val)
        if not math.isfinite(num):
            return None
        num = round(num, 2)
        return abs(num) if force_positive else num
    except (ValueError, TypeError):
        return None


def parse_json_response(text):
    if not text:
        raise ValueError("Model returned empty response text")
    cleaned = text.strip()

    fence_match = re.search(r"```(?:json)?\s*(\{.*?\})\s*```", cleaned, flags=re.DOTALL | re.IGNORECASE)
    if fence_match:
        cleaned = fence_match.group(1).strip()
    else:
        start = cleaned.find("{")
        end = cleaned.rfind("}")
        if start != -1 and end != -1 and end > start:
            cleaned = cleaned[start : end + 1].strip()

    parsed = json.loads(cleaned)
    if isinstance(parsed, list) and parsed and isinstance(parsed[0], dict):
        return parsed[0]
    if not isinstance(parsed, dict):
        raise ValueError(f"Expected JSON object, got {type(parsed).__name__}")
    return parsed


def extract_telemetry(response):
    usage = getattr(response, "usage_metadata", None)
    in_tok = int(getattr(usage, "prompt_token_count", 0) or 0)
    out_tok = int(getattr(usage, "candidates_token_count", 0) or 0)
    thought_tok = int(getattr(usage, "thoughts_token_count", 0) or 0)

    query_count = 0
    candidates = getattr(response, "candidates", None) or []
    if candidates:
        gm = getattr(candidates[0], "grounding_metadata", None)
        if gm is not None:
            queries = getattr(gm, "web_search_queries", None)
            if queries:
                query_count = len(queries)

    return in_tok, out_tok, thought_tok, query_count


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

    is_reit = ticker.upper().endswith(".UN")
    name_label = f" ({company_name})" if company_name else ""
    reit_note = (
        " This is a Canadian REIT: use NOI (excluding fair value adjustments) for operating_income "
        "and sustaining/maintenance CapEx (excluding acquisitions) for total_capex."
        if is_reit else ""
    )

    use_native_json = supports_native_json_with_search(MODEL_ID)
    json_hint = "" if use_native_json else JSON_FORMAT_INSTRUCTION

    prompt = (
        f"As of {today.isoformat()}, find the latest TTM (or latest FY if TTM unavailable) fundamentals for "
        f"{ticker}{name_label} on {exchange} (expected reporting currency: {hint_curr}).{reit_note} "
        f"Use 1-2 targeted searches for pre-aggregated TTM financials (revenue, operating income, D&A, CapEx, "
        f"net interest, income tax, net debt, diluted shares). "
        f"Return ALL figures and shares in MILLIONS in the company's official reporting currency.{json_hint}"
    )

    log(f"[START] {ticker}{name_label} ({exchange}) via {MODEL_ID}...")
    t0 = time.time()

    config_kwargs = {
        "system_instruction": SYSTEM_INSTRUCTION,
        "tools": [types.Tool(google_search=types.GoogleSearch())],
        "temperature": 0.0,
    }
    thinking_cfg = build_thinking_config(MODEL_ID)
    if thinking_cfg is not None:
        config_kwargs["thinking_config"] = thinking_cfg
    if use_native_json:
        config_kwargs["response_mime_type"] = "application/json"
        config_kwargs["response_json_schema"] = RESPONSE_SCHEMA

    try:
        response = client.models.generate_content(
            model=MODEL_ID,
            contents=prompt,
            config=types.GenerateContentConfig(**config_kwargs),
        )
        in_tok, out_tok, thought_tok, q_count = extract_telemetry(response)
        raw = parse_json_response(response.text)
    except Exception as exc:
        elapsed = round(time.time() - t0, 1)
        if is_model_access_error(exc):
            breaker.trip_fatal_model_error(ticker, exc)
            return None
        if is_429_error(exc):
            log(f"[429] {ticker} quota exhausted in {elapsed}s.")
            breaker.record_429(ticker, exc)
            return None  # Leave untouched for next run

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

    breaker.record_success(in_tok, out_tok, thought_tok, q_count)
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

    report_curr = (str(raw.get("report_curr") or hint_curr)).strip().upper()[:3] or hint_curr
    period_end = normalize_period_end(raw.get("period_end") or "")
    period_type = (str(raw.get("period_type") or "TTM")).strip().upper()
    data_source = f"AI_{period_type}" if period_type in ("TTM", "FY") else "AI_TTM"
    flag = validate_data(parsed, period_end, is_reit, prev_row)

    log(
        f"[OK] {ticker} in {elapsed}s | {report_curr} | {period_end or 'NO_DATE'} | "
        f"{data_source} | q={q_count} | tok={in_tok}/{out_tok} | {flag}"
    )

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
    stop_event = threading.Event()
    breaker = QuotaBreaker(MAX_CONSECUTIVE_429, MAX_SEARCH_QUERIES, stop_event)

    if to_process:
        pacer = RequestPacer(MIN_INTERVAL_SEC)
        deadline = time.monotonic() + (MAX_RUNTIME_MINUTES * 60)

        log(
            f"[INFO] Model={MODEL_ID} | Processing up to {len(to_process)} CANADA_AI tickers "
            f"with {MAX_WORKERS} workers ({MIN_INTERVAL_SEC:.1f}s pacing, query cap={MAX_SEARCH_QUERIES}, "
            f"429 breaker={MAX_CONSECUTIVE_429}, stop at {MAX_RUNTIME_MINUTES:.0f} min)..."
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
    breaker.log_cost_summary(MODEL_ID)
    log(f"Done! Processed {processed} CANADA_AI tickers. Total rows in {OUTPUT_CSV}: {written}.")


if __name__ == "__main__":
    main()
