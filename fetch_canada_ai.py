import csv
import json
import os
import re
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
REFRESH_DAYS = 75               # Skip clean, fresh AI rows updated within 75 days
MAX_STALE_DAYS = 400            # Flag/refresh any period_end older than 400 days
REQUEST_TIMEOUT_MS = 65 * 1000  # 65-second timeout gives Google Search room to finish
MAX_WORKERS = 3                 # 3 parallel workers avoids Search grounding 504 bursts
MAX_PER_RUN = 40                # Cap per weekly run (protects quota & runtime)
FORCE_REFRESH = os.environ.get("FORCE_REFRESH", "false").strip().lower() == "true"

SYSTEM_INSTRUCTION = """You are a financial data extraction engine for a value investing spreadsheet.
Use Google Search to find the most recent Trailing Twelve Months (TTM) financial figures (or latest full Fiscal Year ONLY if recent quarterly TTM data is unavailable) from official earnings releases, SEDAR+/investor relations, or reliable financial data summaries.

STRICT RULES:
1. RECENCY: Always prioritize the most recent quarterly results and TTM totals. Never return outdated 2023 or 2024 figures if newer 2025/2026 filings exist.
2. UNITS: Every financial figure and share count MUST be in MILLIONS (e.g., $1,250,000,000 -> 1250.0; 21,191,530 shares -> 21.19). Never return raw dollars, thousands, or billions.
3. REPORTING CURRENCY: Use the company's official financial statement reporting currency (e.g., CSU reports in USD, TOI.V / Topicus.com reports in EUR, DOL and REI.UN report in CAD). Set report_curr to the 3-letter ISO currency code (e.g., "USD", "CAD", "EUR").
4. TOTAL CAPEX: Return as a POSITIVE number (millions).
5. NET INTEREST: Interest Expense minus Interest Income (positive = net interest expense; negative = net interest income).
6. NET DEBT: Total Debt (short-term + current portion + long-term debt) minus Cash, Cash Equivalents, Marketable Securities (current & non-current), and Non-Marketable Securities. Negative value means Net Cash.
7. REITS (e.g., tickers ending in .UN): For operating_income, use Net Operating Income (NOI) or Operating Income EXCLUDING non-cash fair value gains/losses on investment properties. For total_capex, use sustaining/maintenance capital expenditures, leasing costs, or capital additions to income-producing properties (excluding major property acquisitions). For IFRS REITs that do not record depreciation on investment properties, return null for da.
8. MISSING DATA: If a metric cannot be verified reliably, return null rather than guessing.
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


def log(msg):
    print(msg, flush=True)


def is_period_stale(period_end_str):
    if not period_end_str:
        return True
    try:
        p_date = datetime.strptime(period_end_str.strip(), "%Y-%m-%d").date()
        return (date.today() - p_date).days > MAX_STALE_DAYS
    except ValueError:
        return True


def should_skip(existing_row):
    """Skips recently updated, non-stale OK AI rows to save API & Search grounding quota."""
    if FORCE_REFRESH or not existing_row:
        return False
    data_source = existing_row.get("Data_Source", "")
    flag = existing_row.get("Flag", "")
    last_upd = existing_row.get("Last_Updated", "")
    period_end = existing_row.get("Period_End", "")

    # Always refresh if the row previously came from EDGAR (e.g., 40-F moved to CANADA_AI)
    if not data_source.startswith("AI_"):
        return False
    if not flag.startswith("OK") or not last_upd:
        return False
    if is_period_stale(period_end):
        return False
    try:
        age = (date.today() - datetime.strptime(last_upd, "%Y-%m-%d").date()).days
        return age < REFRESH_DAYS
    except ValueError:
        return False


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

    rev = data["revenue"]
    op_inc = data["operating_income"]
    da = data["da"]
    capex = data["total_capex"]
    tax = data["income_tax"]
    net_debt = data["net_debt"]
    shares = data["shares_out"]

    checks = [
        ("Rev", rev), ("OpInc", op_inc), ("CapEx", capex),
        ("Tax", tax), ("NetDebt", net_debt), ("Shares", shares),
    ]
    if not is_reit:
        checks.insert(2, ("DA", da))

    missing = [name for name, val in checks if val is None]
    if missing:
        flags.append(f"MISSING: {','.join(missing)}")

    if is_period_stale(period_end):
        flags.append("REVIEW: STALE_PERIOD")

    if shares is not None and (shares <= 0 or shares > 20000):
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


def extract_ticker(client, row, prev_row):
    ticker = row["Ticker"].strip()
    exchange = row["Exchange"].strip()
    hint_curr = row.get("Currency", "CAD").strip().upper() or "CAD"
    today = date.today()
    curr_year = today.year

    is_reit = ticker.upper().endswith(".UN")
    reit_note = (
        " Note: This is a Canadian REIT—use NOI (excluding non-cash fair value property adjustments) for operating_income, "
        "and sustaining/maintenance CapEx or capital additions to income properties (excluding major acquisitions) for total_capex."
        if is_reit else ""
    )

    prompt = (
        f"Extract the latest Trailing Twelve Months (TTM) fundamentals for {ticker} "
        f"(Exchange: {exchange}, expected reporting currency: {hint_curr}).{reit_note} "
        f"Today is {today.isoformat()}. Search specifically for the most recent {curr_year} quarterly earnings "
        f"(Q1/Q2/Q3/Q4 {curr_year}) and {curr_year} TTM results first; only fall back to FY{curr_year - 1} if {curr_year} "
        f"quarterly data cannot be verified. Do not use outdated {curr_year - 2} figures. "
        f"Return all monetary amounts and shares outstanding in MILLIONS in the company's official reporting currency."
    )

    log(f"[START] {ticker} ({exchange})...")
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
        log(f"[ERROR] {ticker} failed in {elapsed}s: {exc}")
        # Preserve previous good row if available instead of wiping it
        if prev_row and prev_row.get("Revenue"):
            return prev_row
        return {
            "Ticker": ticker, "Exchange": exchange, "Report_Curr": hint_curr,
            "Period_End": "", "Revenue": "", "Operating_Income": "", "DA": "",
            "Total_CapEx": "", "Net_Interest": "", "Income_Tax": "", "Net_Debt": "",
            "Shares_Out": "", "Data_Source": "AI_ERROR",
            "Last_Updated": today.isoformat(), "Flag": f"AI_FAILED: {str(exc)[:80]}",
        }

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

    client = genai.Client(
        http_options=types.HttpOptions(
            timeout=REQUEST_TIMEOUT_MS,
            retry_options=types.HttpRetryOptions(
                attempts=2,
                initial_delay=3.0,
                http_status_codes=[408, 429, 500, 502, 503, 504],
            ),
        )
    )

    fieldnames = [
        "Ticker", "Exchange", "Report_Curr", "Period_End",
        "Revenue", "Operating_Income", "DA", "Total_CapEx",
        "Net_Interest", "Income_Tax", "Net_Debt", "Shares_Out",
        "Data_Source", "Last_Updated", "Flag",
    ]

    existing_rows = {}
    if os.path.exists(OUTPUT_CSV):
        with open(OUTPUT_CSV, "r", newline="", encoding="utf-8") as f:
            for r in csv.DictReader(f):
                existing_rows[r["Ticker"]] = r

    with open(INPUT_CSV, "r", newline="", encoding="utf-8") as f:
        tickers = list(csv.DictReader(f))

    to_process = []
    for row in tickers:
        if row.get("Source", "").strip().upper() == "CANADA_AI":
            tk = row["Ticker"].strip()
            prev = existing_rows.get(tk)
            if should_skip(prev):
                log(f"[SKIP] {tk} (updated {prev.get('Last_Updated')}, period {prev.get('Period_End')})")
                continue
            to_process.append((row, prev))

    if len(to_process) > MAX_PER_RUN:
        log(f"[INFO] {len(to_process)} tickers eligible; capping this run at MAX_PER_RUN={MAX_PER_RUN}.")
        to_process = to_process[:MAX_PER_RUN]

    if to_process:
        log(f"[INFO] Processing {len(to_process)} CANADA_AI tickers with {MAX_WORKERS} parallel workers...")
        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
            futures = {
                executor.submit(extract_ticker, client, row, prev): row["Ticker"].strip()
                for row, prev in to_process
            }
            for future in as_completed(futures):
                tk = futures[future]
                try:
                    existing_rows[tk] = future.result()
                except Exception as exc:
                    log(f"[ERROR] Unexpected worker error for {tk}: {exc}")

    with open(OUTPUT_CSV, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        for t in tickers:
            tk = t["Ticker"].strip()
            if tk in existing_rows:
                writer.writerow(existing_rows[tk])

    log(f"Done! Processed {len(to_process)} CANADA_AI tickers. Total rows in {OUTPUT_CSV}: {len(existing_rows)}.")


if __name__ == "__main__":
    main()
