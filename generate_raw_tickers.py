import csv
import gzip
import io
import os
import re
import time
import urllib.request

# ==============================================================================
# CONFIGURATION
# ==============================================================================
CUSTOM_CSV = "custom_tickers.csv"
OUTPUT_CSV = "raw_tickers.csv"
XCS_TOP_N = 80         # Top N Canadian small-caps by ETF weight
MIN_US_EXPECTED = 500  # Safety guard: preserve old US list if US feeds fail
MIN_CA_EXPECTED = 100  # Safety guard: preserve old CA list if CA feeds fail

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
    "Accept": "text/csv,text/plain,*/*;q=0.8",
    "Accept-Encoding": "gzip",
    "Accept-Language": "en-US,en;q=0.9",
}

# Primary + fallback US feeds (tried in order until >= MIN_US_EXPECTED equities load)
# URLs are assembled in pieces so copy-paste never turns them into Markdown links
US_SOURCES = [
    {
        "name": "IWB (Russell 1000 US)",
        "url": "https" + "://www.ishares.com/us/products/239707/ishares-russell-1000-etf/latest-holdings.csv",
        "top_n": None,
    },
    {
        "name": "ITOT (US Total Market Top 1000 Backup)",
        "url": "https" + "://www.ishares.com/us/products/239724/ishares-core-s-p-total-u-s-stock-market-etf/latest-holdings.csv",
        "top_n": 1000,
    },
    {
        "name": "IVV (S&P 500 Backup)",
        "url": "https" + "://www.ishares.com/us/products/239726/ishares-core-s-p-500-etf/latest-holdings.csv",
        "top_n": None,
    },
]

CA_SOURCES = [
    {
        "name": "XIC (S&P/TSX Composite)",
        "url": "https" + "://www.blackrock.com/ca/investors/en/products/239837/fund/1464253357814.ajax?fileType=csv&fileName=XIC_holdings&dataType=fund",
        "top_n": None,
    },
    {
        "name": "XRE (S&P/TSX REITs)",
        "url": "https" + "://www.blackrock.com/ca/investors/en/products/239843/fund/1464253357814.ajax?fileType=csv&fileName=XRE_holdings&dataType=fund",
        "top_n": None,
    },
    {
        "name": "XCS (S&P/TSX SmallCap Top 80)",
        "url": "https" + "://www.blackrock.com/ca/investors/en/products/239852/fund/1464253357814.ajax?fileType=csv&fileName=XCS_holdings&dataType=fund",
        "top_n": XCS_TOP_N,
    },
]

NON_EQUITY_CLASSES = {
    "cash", "money market", "futures", "fx", "forwards", "fixed income",
    "cash collateral and margins", "cash and/or derivatives", "derivatives",
}

IGNORE_TICKERS = {
    "", "-", "--", "N/A", "CASH", "USD", "CAD", "EUR", "GBP", "XTSLA",
    "SPTSE", "MSFUT", "ESH", "ESM", "ESU", "ESZ",
}

VALID_TICKER_RE = re.compile(r"^[A-Z]{1,6}(?:[.\-][A-Z]{1,2})?(?:\.(?:TO|V|VN|CN|NE|UN))?$")


def log(msg):
    print(msg, flush=True)


def fetch_text(url, retries=3):
    for attempt in range(retries):
        req = urllib.request.Request(url, headers=HEADERS)
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                raw = resp.read()
                if resp.info().get("Content-Encoding") == "gzip":
                    raw = gzip.decompress(raw)
                return raw.decode("utf-8-sig", errors="replace")
        except Exception as exc:
            if attempt < retries - 1:
                time.sleep(2.0 * (attempt + 1))
                continue
            raise exc


def parse_weight(val):
    if not val:
        return 0.0
    cleaned = re.sub(r"[^0-9.\-]", "", str(val))
    try:
        return float(cleaned)
    except ValueError:
        return 0.0


def normalize_ticker(raw_tk, region):
    tk = (raw_tk or "").strip().upper()
    if tk in IGNORE_TICKERS or len(tk) > 12:
        return None
    if tk[0].isdigit() or any(ch in tk for ch in ("*", "$", "#", "_")):
        return None

    tk = tk.replace("/", ".").replace(" ", ".")
    while ".." in tk:
        tk = tk.replace("..", ".")
    tk = tk.strip(".")

    if region == "CA":
        if tk.endswith("-UN"):
            tk = tk[:-3] + ".UN"
        if tk.endswith(".UN.TO"):
            tk = tk[:-3]
        if not tk.endswith((".UN", ".TO", ".V", ".VN", ".CN", ".NE")):
            tk = tk + ".TO"

    if not VALID_TICKER_RE.match(tk):
        return None
    return tk


def parse_ishares_csv(csv_text, region, top_n=None):
    lines = csv_text.splitlines()
    header_idx = None
    for i, line in enumerate(lines[:35]):
        low = line.strip().lower()
        if (
            low.startswith("ticker,")
            or low.startswith('"ticker",')
            or low.startswith("issuer ticker,")
            or low.startswith('"issuer ticker",')
        ):
            header_idx = i
            break
    if header_idx is None:
        raise ValueError("Could not locate 'Ticker' or 'Issuer Ticker' header row in iShares CSV.")

    reader = csv.DictReader(io.StringIO("\n".join(lines[header_idx:])))
    rows = []
    for r in reader:
        asset_class = (r.get("Asset Class") or "").strip().lower()
        if asset_class in NON_EQUITY_CLASSES:
            continue

        raw_tk = r.get("Ticker") or r.get("Issuer Ticker") or ""
        tk = normalize_ticker(raw_tk, region)
        if not tk:
            continue

        name = (r.get("Name") or "").strip()
        weight = parse_weight(r.get("Weight (%)"))
        exchange = "TSX" if region == "CA" else ""
        currency = "CAD" if region == "CA" else "USD"
        rows.append((weight, tk, exchange, currency, name))

    if top_n is not None:
        rows.sort(key=lambda x: x[0], reverse=True)
        rows = rows[:top_n]

    return [(tk, exch, curr, name) for _, tk, exch, curr, name in rows]


def load_csv_rows(filepath):
    if not os.path.exists(filepath):
        return []
    out = []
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
            out.append((tk, exch, curr, name))
    return out


def is_ca_row(tk, exch):
    return exch in {"TSX", "TSE", "TSXV", "CVE", "NEO", "CSE"} or tk.endswith(
        (".TO", ".V", ".VN", ".CN", ".NE", ".UN")
    )


def main():
    us_map = {}
    ca_map = {}

    # Load US stocks (tries IWB first, automatically falls back to ITOT / IVV if needed)
    for src in US_SOURCES:
        try:
            log(f"Downloading {src['name']}...")
            text = fetch_text(src["url"])
            parsed = parse_ishares_csv(text, "US", src["top_n"])
            added = 0
            for tk, exch, curr, name in parsed:
                if tk not in us_map:
                    us_map[tk] = (exch, curr, name)
                    added += 1
            log(f"  -> Parsed {len(parsed)} US equities ({added} new unique tickers).")
            if len(us_map) >= MIN_US_EXPECTED:
                break
        except Exception as exc:
            log(f"  [WARN] Failed to load {src['name']}: {exc}")

    # Load Canadian stocks & REITs
    for src in CA_SOURCES:
        try:
            log(f"Downloading {src['name']}...")
            text = fetch_text(src["url"])
            parsed = parse_ishares_csv(text, "CA", src["top_n"])
            added = 0
            for tk, exch, curr, name in parsed:
                if tk not in ca_map:
                    ca_map[tk] = (exch, curr, name)
                    added += 1
            log(f"  -> Parsed {len(parsed)} CA equities ({added} new unique tickers).")
        except Exception as exc:
            log(f"  [WARN] Failed to load {src['name']}: {exc}")

    # Per-region safety fallback so a single outage never wipes prior tickers
    if os.path.exists(OUTPUT_CSV):
        prev_rows = load_csv_rows(OUTPUT_CSV)
        if len(us_map) < MIN_US_EXPECTED:
            restored = 0
            for tk, exch, curr, name in prev_rows:
                if not is_ca_row(tk, exch) and tk not in us_map:
                    us_map[tk] = (exch, curr, name)
                    restored += 1
            log(f"[WARN] US feed below threshold; preserved {restored} prior US tickers from {OUTPUT_CSV}.")

        if len(ca_map) < MIN_CA_EXPECTED:
            restored = 0
            for tk, exch, curr, name in prev_rows:
                if is_ca_row(tk, exch) and tk not in ca_map:
                    ca_map[tk] = (exch, curr, name)
                    restored += 1
            log(f"[WARN] CA feed below threshold; preserved {restored} prior CA tickers from {OUTPUT_CSV}.")

    combined = {}
    combined.update(us_map)
    combined.update(ca_map)

    # Merge custom_tickers.csv LAST so manual additions & overrides always win
    custom_rows = load_csv_rows(CUSTOM_CSV)
    for tk, exch, curr, name in custom_rows:
        old_exch, old_curr, old_name = combined.get(tk, ("", "", ""))
        combined[tk] = (exch or old_exch, curr or old_curr, name or old_name)
    log(f"Merged {len(custom_rows)} rows from {CUSTOM_CSV}.")

    with open(OUTPUT_CSV, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["Ticker", "Exchange", "Currency", "Company_Name"])
        for tk, (exch, curr, name) in combined.items():
            writer.writerow([tk, exch, curr, name])

    log(f"Done! Wrote {len(combined)} total unique tickers (US={len(us_map)}, CA={len(ca_map)}) to {OUTPUT_CSV}.")


if __name__ == "__main__":
    main()
