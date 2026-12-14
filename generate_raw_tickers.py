import csv
import io
import os
import re
import urllib.request

# ==============================================================================
# CONFIGURATION
# ==============================================================================
CUSTOM_CSV = "custom_tickers.csv"
OUTPUT_CSV = "raw_tickers.csv"
XCS_TOP_N = 80  # Top N Canadian small-caps by ETF weight (keeps Canada ~280-300 total)

USER_AGENT = "Mozilla/5.0 (compatible; VibeCodePortfolio/1.0)"

# Assembled in pieces so copy-paste never converts URLs into Markdown links
SOURCES = [
    {
        "name": "IWB (Russell 1000 US)",
        "region": "US",
        "url": "https" + "://www.ishares.com/us/products/239707/ishares-russell-1000-etf/1467271812596.ajax?fileType=csv&fileName=IWB_holdings&dataType=fund",
        "top_n": None,
    },
    {
        "name": "XIC (S&P/TSX Composite)",
        "region": "CA",
        "url": "https" + "://www.blackrock.com/ca/investors/en/products/239837/fund/1464253357814.ajax?fileType=csv&fileName=XIC_holdings&dataType=fund",
        "top_n": None,
    },
    {
        "name": "XRE (S&P/TSX REITs)",
        "region": "CA",
        "url": "https" + "://www.blackrock.com/ca/investors/en/products/239843/fund/1464253357814.ajax?fileType=csv&fileName=XRE_holdings&dataType=fund",
        "top_n": None,
    },
    {
        "name": "XCS (S&P/TSX SmallCap Top 80)",
        "region": "CA",
        "url": "https" + "://www.blackrock.com/ca/investors/en/products/239852/fund/1464253357814.ajax?fileType=csv&fileName=XCS_holdings&dataType=fund",
        "top_n": XCS_TOP_N,
    },
]

IGNORE_TICKERS = {
    "", "-", "--", "N/A", "CASH", "USD", "CAD", "EUR", "GBP", "XTSLA",
    "SPTSE", "MSFUT", "ESH", "ESM", "ESU", "ESZ",
}


def log(msg):
    print(msg, flush=True)


def fetch_text(url):
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(req, timeout=30) as resp:
        return resp.read().decode("utf-8-sig", errors="replace")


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
    # Skip numeric bond/cash codes or futures contracts
    if tk[0].isdigit() or any(ch in tk for ch in ("*", "$", "#")):
        return None

    # Normalize class separators (e.g., "GIB A" or "GIB/A" -> "GIB.A")
    tk = tk.replace("/", ".").replace(" ", ".")
    while ".." in tk:
        tk = tk.replace("..", ".")
    tk = tk.strip(".")

    if region == "CA":
        if tk.endswith("-UN"):
            tk = tk[:-3] + ".UN"
        if tk.endswith(".UN.TO"):
            tk = tk[:-3]
        # Keep Canadian REITs as .UN and regular TSX stocks as .TO to avoid US ticker collisions (e.g., T.TO vs T)
        if not tk.endswith((".UN", ".TO", ".V", ".VN", ".CN", ".NE")):
            tk = tk + ".TO"

    return tk


def parse_ishares_csv(csv_text, region, top_n=None):
    lines = csv_text.splitlines()
    header_idx = None
    for i, line in enumerate(lines[:30]):
        if line.strip().lower().startswith("ticker,") or line.strip().lower().startswith('"ticker",'):
            header_idx = i
            break
    if header_idx is None:
        raise ValueError("Could not locate 'Ticker' header row in iShares CSV.")

    reader = csv.DictReader(io.StringIO("\n".join(lines[header_idx:])))
    rows = []
    for r in reader:
        asset_class = (r.get("Asset Class") or "").strip().lower()
        if asset_class and asset_class != "equity":
            continue

        raw_tk = r.get("Ticker") or ""
        tk = normalize_ticker(raw_tk, region)
        if not tk:
            continue

        weight = parse_weight(r.get("Weight (%)"))
        exchange = "TSX" if region == "CA" else ""
        currency = "CAD" if region == "CA" else "USD"
        rows.append((weight, tk, exchange, currency))

    if top_n is not None:
        rows.sort(key=lambda x: x[0], reverse=True)
        rows = rows[:top_n]

    return [(tk, exch, curr) for _, tk, exch, curr in rows]


def load_custom_tickers(filepath):
    if not os.path.exists(filepath):
        return []
    custom = []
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
            custom.append((tk, exch, curr))
    return custom


def main():
    combined = {}  # ticker -> (exchange, currency)
    etf_success = 0

    for src in SOURCES:
        try:
            log(f"Downloading {src['name']}...")
            text = fetch_text(src["url"])
            parsed = parse_ishares_csv(text, src["region"], src["top_n"])
            added = 0
            for tk, exch, curr in parsed:
                if tk not in combined:
                    combined[tk] = (exch, curr)
                    added += 1
            log(f"  -> Parsed {len(parsed)} equities ({added} new unique tickers).")
            etf_success += 1
        except Exception as exc:
            log(f"  [WARN] Failed to load {src['name']}: {exc}")

    # Safety fallback: if all ETF downloads fail, preserve existing raw_tickers.csv
    if etf_success == 0 and os.path.exists(OUTPUT_CSV):
        log("[WARN] All ETF feeds failed; preserving existing raw_tickers.csv before merging custom tickers.")
        for tk, exch, curr in load_custom_tickers(OUTPUT_CSV):
            combined[tk] = (exch, curr)

    # Merge custom_tickers.csv LAST so your manual additions and currency overrides always win
    custom_rows = load_custom_tickers(CUSTOM_CSV)
    for tk, exch, curr in custom_rows:
        old_exch, old_curr = combined.get(tk, ("", ""))
        combined[tk] = (exch or old_exch, curr or old_curr)
    log(f"Merged {len(custom_rows)} rows from {CUSTOM_CSV}.")

    with open(OUTPUT_CSV, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["Ticker", "Exchange", "Currency"])
        for tk, (exch, curr) in combined.items():
            writer.writerow([tk, exch, curr])

    log(f"Done! Wrote {len(combined)} total unique tickers to {OUTPUT_CSV}.")


if __name__ == "__main__":
    main()
