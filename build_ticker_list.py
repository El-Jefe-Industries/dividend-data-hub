import csv
import gzip
import json
import os
import re
import time
import urllib.request
from datetime import datetime, date

# ==============================================================================
# CONFIGURATION
# ==============================================================================
INPUT_CSV = "raw_tickers.csv"
CUSTOM_CSV = "custom_tickers.csv"
OUTPUT_CSV = "fundamentals_tickers.csv"
USER_AGENT = "VibeCodePortfolio japejs@gmail.com"
ROUTE_20F_TO_AI = False
STALE_FILING_DAYS = 550
FORCE_RECLASSIFY = os.environ.get("FORCE_RECLASSIFY", "false").strip().lower() == "true"

# Official SEC EDGAR Canadian codes ONLY (A0-A9, B0 = provinces/territories, Z4 = Canada federal)
# NOTE: Never include "CA" here — in SEC EDGAR, "CA" is California, USA!
CANADIAN_SEC_CODES = {
    "A0", "A1", "A2", "A3", "A4", "A5", "A6", "A7", "A8", "A9", "B0", "Z4",
}
CANADIAN_EXCHANGES = {"TSX", "TSE", "TSXV", "CVE", "NEO", "CSE"}
TSXV_EXCHANGES = {"TSXV", "CVE"}
EXCHANGE_PRIORITY = {"NYSE": 1, "NASDAQ": 1, "CBOE": 2, "OTC": 3}

SEC_TICKERS_URL = "https" + "://www.sec.gov/files/company_tickers_exchange.json"
SEC_SUBMISSIONS_PREFIX = "https" + "://data.sec.gov/submissions/CIK"

FORM_10K_10Q = {"10-K", "10-Q", "10-KT", "10-K/A", "10-Q/A", "10-KT/A"}
FORM_40F = {"40-F", "40-F/A"}
FORM_20F = {"20-F", "20-F/A"}
FORM_FUND = {"N-CSR", "N-CSRS", "N-CEN", "485BPOS", "N-PORT-P", "N-Q"}

CORP_STOPWORDS = {
    "INC", "CORP", "CORPORATION", "LTD", "LIMITED", "CO", "COMPANY", "PLC",
    "LP", "LLC", "GROUP", "HOLDINGS", "HOLDING", "CLASS", "SUB", "VOT",
    "VOTING", "SUBORDINATE", "NON", "THE", "OF", "AND", "CAN", "TRUST",
    "UNITS", "UNIT", "SERIES", "A", "B", "C", "I", "II",
}


def log(msg):
    print(msg, flush=True)


def fetch_json(url, retries=3):
    for attempt in range(retries):
        req = urllib.request.Request(
            url,
            headers={"User-Agent": USER_AGENT, "Accept-Encoding": "gzip"},
        )
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                raw = resp.read()
                if resp.info().get("Content-Encoding") == "gzip":
                    raw = gzip.decompress(raw)
                return json.loads(raw.decode("utf-8"))
        except Exception as exc:
            if attempt < retries - 1:
                time.sleep(2.0 * (attempt + 1))
                continue
            raise exc


def load_sec_directory():
    log("Downloading official SEC company_tickers_exchange.json...")
    payload = fetch_json(SEC_TICKERS_URL)
    fields = payload.get("fields", [])
    data = payload.get("data", [])

    idx_cik = fields.index("cik")
    idx_name = fields.index("name")
    idx_ticker = fields.index("ticker")
    idx_exch = fields.index("exchange")

    directory = {}
    for row in data:
        tk = str(row[idx_ticker] or "").strip().upper()
        if not tk:
            continue
        exch_raw = str(row[idx_exch] or "").strip().upper()
        entry = {
            "cik": str(row[idx_cik]).strip().zfill(10),
            "name": str(row[idx_name] or "").strip(),
            "exchange": exch_raw,
        }
        if tk not in directory:
            directory[tk] = entry
        else:
            old_p = EXCHANGE_PRIORITY.get(directory[tk]["exchange"], 9)
            new_p = EXCHANGE_PRIORITY.get(entry["exchange"], 9)
            if new_p < old_p:
                directory[tk] = entry

    log(f"Loaded {len(directory)} unique SEC tickers.")
    return directory


def load_existing_cache(filepath):
    if FORCE_RECLASSIFY or not os.path.exists(filepath):
        return {}
    cache = {}
    with open(filepath, "r", newline="", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            src = (r.get("Source") or "").strip().upper()
            tk = (r.get("Ticker") or "").strip().upper()
            if tk and src in {"EDGAR", "CANADA_AI", "SKIP_FUND"}:
                cache[tk] = r
    log(f"Loaded {len(cache)} cached classifications from {filepath}.")
    return cache


def load_custom_overrides(filepath):
    overrides = {}
    if not os.path.exists(filepath):
        return overrides
    with open(filepath, "r", newline="", encoding="utf-8-sig") as f:
        for idx, parts in enumerate(csv.reader(f)):
            if not parts:
                continue
            first = parts[0].strip()
            if not first or first.startswith("#"):
                continue
            if idx == 0 and first.lower() in {"ticker", "symbol", "stock"}:
                continue
            tk = first.upper()
            exch = parts[1].strip().upper() if len(parts) > 1 else ""
            curr = parts[2].strip().upper() if len(parts) > 2 else ""
            name = parts[3].strip() if len(parts) > 3 else ""
            overrides[tk] = (exch, curr, name)
    return overrides


def parse_raw_tickers(filepath):
    if not os.path.exists(filepath):
        raise FileNotFoundError(f"Could not find {filepath} in repo.")
    rows = []
    seen = set()
    with open(filepath, "r", newline="", encoding="utf-8-sig") as f:
        for idx, parts in enumerate(csv.reader(f)):
            if not parts:
                continue
            first = parts[0].strip()
            if not first or first.startswith("#"):
                continue
            if idx == 0 and first.lower() in {"ticker", "symbol", "stock"}:
                continue
            raw_ticker = first.upper()
            raw_exchange = parts[1].strip().upper() if len(parts) > 1 else ""
            raw_currency = parts[2].strip().upper() if len(parts) > 2 else ""
            raw_name = parts[3].strip() if len(parts) > 3 else ""
            if raw_ticker in seen:
                continue
            seen.add(raw_ticker)
            rows.append((raw_ticker, raw_exchange, raw_currency, raw_name))
    return rows


def parse_symbol_hints(raw_ticker, raw_exchange):
    symbol = raw_ticker
    exchange = raw_exchange

    if ":" in symbol:
        prefix, symbol = symbol.split(":", 1)
        prefix = prefix.strip().upper()
        symbol = symbol.strip().upper()
        if not exchange:
            if prefix in {"TSE", "TSX"}:
                exchange = "TSX"
            elif prefix in {"CVE", "TSXV"}:
                exchange = "TSXV"
            else:
                exchange = prefix

    suffix_map = {".TO": "TSX", ".V": "TSXV", ".VN": "TSXV", ".CN": "CSE", ".NE": "NEO"}
    base = symbol
    for sfx, exch in suffix_map.items():
        if base.endswith(sfx):
            base = base[: -len(sfx)]
            if not exchange:
                exchange = exch
            break

    is_reit = base.endswith(".UN") or base.endswith("-UN")
    is_tsxv = exchange in TSXV_EXCHANGES
    is_canadian = (exchange in CANADIAN_EXCHANGES) or is_reit

    if is_canadian and not exchange:
        exchange = "TSX"

    return base, exchange, is_canadian, is_tsxv, is_reit


def name_tokens(name):
    cleaned = re.sub(r"[^A-Z0-9]+", " ", (name or "").upper()).split()
    return {t for t in cleaned if len(t) >= 2 and t not in CORP_STOPWORDS}


def names_loosely_match(raw_name, sec_name):
    """Prevents Canadian-vs-Canadian ticker collisions (e.g., TSX IAG iA Financial vs NYSE IAG IAMGOLD)."""
    if not raw_name or not sec_name:
        return True
    toks_a = name_tokens(raw_name)
    toks_b = name_tokens(sec_name)
    if not toks_a or not toks_b:
        return True
    if toks_a & toks_b:
        return True
    # Allow 4+ character prefix overlap (e.g., "BROOKF" vs "BROOKFIELD")
    for a in toks_a:
        if len(a) >= 4:
            for b in toks_b:
                if len(b) >= 4 and (a.startswith(b) or b.startswith(a)):
                    return True
    return False


def find_in_sec(base_ticker, sec_dir, is_canadian=False):
    if base_ticker in sec_dir:
        return sec_dir[base_ticker], base_ticker

    if "." in base_ticker:
        hy = base_ticker.replace(".", "-")
        if hy in sec_dir:
            return sec_dir[hy], base_ticker

    if not is_canadian and "." not in base_ticker and "-" not in base_ticker:
        if len(base_ticker) >= 3 and base_ticker[-1] in {"A", "B", "C"}:
            hy = f"{base_ticker[:-1]}-{base_ticker[-1]}"
            if hy in sec_dir:
                return sec_dir[hy], f"{base_ticker[:-1]}.{base_ticker[-1]}"

    return None, base_ticker


def is_canadian_sec_filer(sub_json, recent_forms):
    if any(f in FORM_40F for f in recent_forms[:200]):
        return True
    state_inc = (sub_json.get("stateOfIncorporation") or "").strip().upper()
    if state_inc in CANADIAN_SEC_CODES:
        return True
    addresses = sub_json.get("addresses") or {}
    for kind in ("business", "mailing"):
        addr = addresses.get(kind) or {}
        code = (addr.get("stateOrCountry") or "").strip().upper()
        desc = (addr.get("stateOrCountryDescription") or "").strip().upper()
        if code in CANADIAN_SEC_CODES or "CANADA" in desc:
            return True
    return False


def detect_primary_form(sub_json):
    recent = (sub_json.get("filings") or {}).get("recent") or {}
    forms = recent.get("form") or []
    dates = recent.get("filingDate") or []
    today = date.today()

    for form, fdate_str in zip(forms, dates):
        f = (form or "").strip().upper()
        if f in FORM_10K_10Q:
            form_type = "10-K/10-Q"
        elif f in FORM_40F:
            form_type = "40-F"
        elif f in FORM_20F:
            form_type = "20-F"
        elif f in FORM_FUND:
            form_type = "FUND_ETF"
        else:
            continue

        if fdate_str:
            try:
                age = (today - datetime.strptime(fdate_str, "%Y-%m-%d").date()).days
                if age > STALE_FILING_DAYS:
                    return f"{form_type}_STALE", forms
            except ValueError:
                pass
        return form_type, forms

    return "NO_PERIODIC_FORM", forms


def main():
    raw_rows = parse_raw_tickers(INPUT_CSV)
    cache = load_existing_cache(OUTPUT_CSV)
    custom_overrides = load_custom_overrides(CUSTOM_CSV)

    need_lookup = []
    for r in raw_rows:
        tk = r[0]
        alt_dot = f"{tk[:-1]}.{tk[-1]}" if (len(tk) >= 3 and "." not in tk and tk[-1] in {"A", "B", "C"}) else ""
        if tk not in cache and (not alt_dot or alt_dot not in cache):
            need_lookup.append(r)

    sec_dir = load_sec_directory() if need_lookup else {}
    log(f"Classifying {len(raw_rows)} tickers ({len(need_lookup)} new/uncached)...")

    output_rows = []
    seen_out = set()
    sub_cache = {}
    counts = {"EDGAR": 0, "CANADA_AI": 0, "SKIP_FUND": 0, "REVIEW": 0}
    api_calls = 0

    for i, (raw_ticker, raw_exch, raw_curr, raw_name) in enumerate(raw_rows, start=1):
        cached_row = cache.get(raw_ticker)
        if not cached_row and len(raw_ticker) >= 3 and "." not in raw_ticker and raw_ticker[-1] in {"A", "B", "C"}:
            cached_row = cache.get(f"{raw_ticker[:-1]}.{raw_ticker[-1]}")

        if cached_row:
            out_tk = cached_row["Ticker"]
            if out_tk not in seen_out:
                row_copy = dict(cached_row)
                if not row_copy.get("Company_Name") and raw_name:
                    row_copy["Company_Name"] = raw_name
                if out_tk in custom_overrides:
                    ov_exch, ov_curr, ov_name = custom_overrides[out_tk]
                    if ov_exch:
                        row_copy["Exchange"] = ov_exch
                    if ov_curr:
                        row_copy["Currency"] = ov_curr
                    if ov_name:
                        row_copy["Company_Name"] = ov_name
                output_rows.append(row_copy)
                seen_out.add(out_tk)
                counts[row_copy["Source"]] = counts.get(row_copy["Source"], 0) + 1
            continue

        base, exchange, is_canadian, is_tsxv, is_reit = parse_symbol_hints(raw_ticker, raw_exch)

        if is_reit or is_tsxv:
            if raw_ticker not in seen_out:
                output_rows.append({
                    "Ticker": raw_ticker,
                    "Exchange": exchange or ("TSXV" if is_tsxv else "TSX"),
                    "Currency": raw_curr or "CAD",
                    "Source": "CANADA_AI",
                    "CIK": "",
                    "SEC_Form": "CA_REIT" if is_reit else "CA_TSXV",
                    "Company_Name": raw_name,
                })
                seen_out.add(raw_ticker)
                counts["CANADA_AI"] += 1
            continue

        match, normalized_base = find_in_sec(base, sec_dir, is_canadian=is_canadian)
        out_ticker = raw_ticker if is_canadian else normalized_base

        if out_ticker in seen_out:
            continue

        if not match:
            if is_canadian:
                output_rows.append({
                    "Ticker": out_ticker,
                    "Exchange": exchange or "TSX",
                    "Currency": raw_curr or "CAD",
                    "Source": "CANADA_AI",
                    "CIK": "",
                    "SEC_Form": "CA_ONLY",
                    "Company_Name": raw_name,
                })
                counts["CANADA_AI"] += 1
            else:
                output_rows.append({
                    "Ticker": out_ticker,
                    "Exchange": exchange,
                    "Currency": raw_curr or "USD",
                    "Source": "REVIEW",
                    "CIK": "",
                    "SEC_Form": "NOT_FOUND_IN_SEC",
                    "Company_Name": raw_name,
                })
                counts["REVIEW"] += 1
            seen_out.add(out_ticker)
            continue

        cik = match["cik"]
        sec_name = match["name"]
        sec_exch = match["exchange"]

        # Collision guard 1: TSX ticker matched an SEC company with a completely different name
        if is_canadian and not names_loosely_match(raw_name, sec_name):
            output_rows.append({
                "Ticker": out_ticker,
                "Exchange": exchange or "TSX",
                "Currency": raw_curr or "CAD",
                "Source": "CANADA_AI",
                "CIK": "",
                "SEC_Form": f"CA_ONLY (ignored SEC {sec_name[:26]})",
                "Company_Name": raw_name,
            })
            seen_out.add(out_ticker)
            counts["CANADA_AI"] += 1
            continue

        if cik in sub_cache:
            sub_json = sub_cache[cik]
        else:
            try:
                sub_json = fetch_json(f"{SEC_SUBMISSIONS_PREFIX}{cik}.json")
                sub_cache[cik] = sub_json
                api_calls += 1
            except Exception as exc:
                log(f"[WARN] {out_ticker} (CIK {cik}) submissions fetch failed: {exc}")
                sub_json = None
            time.sleep(0.15)

        if not sub_json:
            output_rows.append({
                "Ticker": out_ticker,
                "Exchange": exchange or sec_exch,
                "Currency": raw_curr or ("CAD" if is_canadian else "USD"),
                "Source": "REVIEW",
                "CIK": cik,
                "SEC_Form": "SUBMISSIONS_ERROR",
                "Company_Name": raw_name or sec_name,
            })
            seen_out.add(out_ticker)
            counts["REVIEW"] += 1
            continue

        form_type, recent_forms = detect_primary_form(sub_json)
        sec_is_ca = is_canadian_sec_filer(sub_json, recent_forms)

        # Collision guard 2: TSX ticker matched a non-Canadian SEC entity
        if is_canadian and not sec_is_ca:
            output_rows.append({
                "Ticker": out_ticker,
                "Exchange": exchange or "TSX",
                "Currency": raw_curr or "CAD",
                "Source": "CANADA_AI",
                "CIK": "",
                "SEC_Form": f"CA_ONLY (ignored US {sec_name[:28]})",
                "Company_Name": raw_name,
            })
            seen_out.add(out_ticker)
            counts["CANADA_AI"] += 1
            continue

        if form_type == "10-K/10-Q":
            source = "EDGAR"
            out_cik = cik
            out_curr = raw_curr or ("CAD" if sec_is_ca else "USD")
        elif form_type == "40-F":
            source = "CANADA_AI"
            out_cik = ""
            out_curr = raw_curr or "CAD"
        elif form_type == "20-F":
            use_ai = is_canadian or ROUTE_20F_TO_AI
            source = "CANADA_AI" if use_ai else "EDGAR"
            out_cik = "" if use_ai else cik
            out_curr = raw_curr or ("CAD" if is_canadian else "USD")
        elif form_type == "FUND_ETF":
            source = "SKIP_FUND"
            out_cik = ""
            out_curr = raw_curr or "USD"
        else:
            source = "CANADA_AI" if is_canadian else "REVIEW"
            out_cik = "" if is_canadian else cik
            out_curr = raw_curr or ("CAD" if is_canadian else "USD")

        output_rows.append({
            "Ticker": out_ticker,
            "Exchange": exchange or sec_exch,
            "Currency": out_curr,
            "Source": source,
            "CIK": out_cik,
            "SEC_Form": form_type,
            "Company_Name": (raw_name if (is_canadian and raw_name) else sec_name) or raw_name,
        })
        seen_out.add(out_ticker)
        counts[source] = counts.get(source, 0) + 1

        if api_calls > 0 and api_calls % 50 == 0:
            log(f"Progress: {i}/{len(raw_rows)} processed ({api_calls} SEC lookups)...")

    fieldnames = ["Ticker", "Exchange", "Currency", "Source", "CIK", "SEC_Form", "Company_Name"]
    with open(OUTPUT_CSV, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(output_rows)

    log(
        f"Done! Wrote {len(output_rows)} tickers to {OUTPUT_CSV} ({api_calls} SEC lookups) -> "
        f"EDGAR: {counts['EDGAR']} | CANADA_AI: {counts['CANADA_AI']} | "
        f"SKIP_FUND: {counts['SKIP_FUND']} | REVIEW: {counts['REVIEW']}"
    )


if __name__ == "__main__":
    main()
