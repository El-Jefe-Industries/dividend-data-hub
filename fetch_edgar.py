import csv
import gzip
import json
import os
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, date

# ==============================================================================
# CONFIGURATION
# ==============================================================================
INPUT_CSV = "fundamentals_tickers.csv"
OUTPUT_CSV = "fundamentals.csv"
USER_AGENT = "VibeCodePortfolio japejs@gmail.com"
MAX_STALE_DAYS = 400
MAX_WORKERS = 4          # Parallel downloads for ~1,000 tickers (~3.5-4.5 min total)
MAX_REQ_PER_SEC = 5.0    # Strictly half of SEC's 10 req/sec fair-access ceiling

VALID_FORMS = {"10-K", "10-Q", "40-F", "20-F", "10-K/A", "10-Q/A", "40-F/A", "20-F/A"}
ANNUAL_FORMS = {"10-K", "40-F", "20-F", "10-K/A", "40-F/A", "20-F/A"}

TAGS = {
    "Revenue": [
        ("us-gaap", "RevenueFromContractWithCustomerExcludingAssessedTax"),
        ("us-gaap", "Revenues"),
        ("us-gaap", "SalesRevenueNet"),
        ("us-gaap", "RevenueFromContractWithCustomerIncludingAssessedTax"),
        ("us-gaap", "RegulatedAndUnregulatedOperatingRevenue"),
        ("us-gaap", "RealEstateRevenueNet"),
        ("us-gaap", "RevenuesNetOfInterestExpense"),
        ("us-gaap", "SalesRevenueGoodsNet"),
        ("us-gaap", "SalesRevenueServicesNet"),
        ("us-gaap", "InterestAndDividendIncomeOperating"),
        ("ifrs-full", "Revenue"),
        ("ifrs-full", "RevenueFromContractsWithCustomers"),
    ],
    "Operating_Income": [
        ("us-gaap", "OperatingIncomeLoss"),
        ("ifrs-full", "ProfitLossFromOperatingActivities"),
    ],
    "PreTax_Income": [
        ("us-gaap", "IncomeLossFromContinuingOperationsBeforeIncomeTaxesExtraordinaryItemsNoncontrollingInterest"),
        ("us-gaap", "IncomeLossFromContinuingOperationsBeforeIncomeTaxesMinorityInterestAndIncomeLossFromEquityMethodInvestments"),
        ("ifrs-full", "ProfitLossBeforeTax"),
    ],
    "DA": [
        ("us-gaap", "DepreciationDepletionAndAmortization"),
        ("us-gaap", "DepreciationAndAmortization"),
        ("us-gaap", "DepreciationAmortizationAndAccretionNet"),
        ("us-gaap", "OtherDepreciationAndAmortization"),
        ("us-gaap", "Depreciation"),
        ("ifrs-full", "AdjustmentsForDepreciationAndAmortisationExpense"),
        ("ifrs-full", "DepreciationAndAmortisationExpense"),
    ],
    "Total_CapEx": [
        ("us-gaap", "PaymentsToAcquirePropertyPlantAndEquipment"),
        ("us-gaap", "PaymentsToAcquireProductiveAssets"),
        ("us-gaap", "PaymentsToAcquirePropertyPlantAndEquipmentAndIntangibleAssets"),
        ("us-gaap", "PaymentsToAcquireOilAndGasPropertyAndEquipment"),
        ("us-gaap", "PaymentsForCapitalImprovements"),
        ("us-gaap", "PaymentsToAcquireMachineryAndEquipment"),
        ("us-gaap", "CapitalExpendituresIncurredButNotYetPaid"),
        ("ifrs-full", "PurchaseOfPropertyPlantAndEquipmentClassifiedAsInvestingActivities"),
        ("ifrs-full", "PurchaseOfPropertyPlantAndEquipmentAndIntangibleAssetsClassifiedAsInvestingActivities"),
        ("ifrs-full", "AdditionsOtherThanThroughBusinessCombinationsPropertyPlantAndEquipment"),
    ],
    "Interest_Expense": [
        ("us-gaap", "InterestExpense"),
        ("us-gaap", "InterestExpenseDebt"),
        ("us-gaap", "InterestAndDebtExpense"),
        ("ifrs-full", "FinanceCosts"),
        ("ifrs-full", "InterestExpense"),
    ],
    "Interest_Income": [
        ("us-gaap", "InvestmentIncomeInterest"),
        ("us-gaap", "InterestIncomeOther"),
        ("us-gaap", "InterestAndDividendIncomeOperating"),
        ("ifrs-full", "InterestRevenueExpense"),
        ("ifrs-full", "FinanceIncome"),
    ],
    "Income_Tax": [
        ("us-gaap", "IncomeTaxExpenseBenefit"),
        ("ifrs-full", "IncomeTaxExpenseContinuingOperations"),
    ],
    "Long_Term_Debt": [
        ("us-gaap", "LongTermDebtNoncurrent"),
        ("us-gaap", "LongTermDebtAndCapitalLeaseObligations"),
        ("us-gaap", "LongTermDebtAndLeaseObligations"),
        ("us-gaap", "LongTermDebt"),
        ("us-gaap", "SeniorLongTermNotes"),
        ("us-gaap", "NotesPayable"),
        ("ifrs-full", "NoncurrentBorrowings"),
        ("ifrs-full", "LongtermBorrowings"),
        ("ifrs-full", "Borrowings"),
    ],
    "Debt_Current_Combined": [
        ("us-gaap", "DebtCurrent"),
        ("ifrs-full", "CurrentBorrowingsAndCurrentPortionOfNoncurrentBorrowings"),
    ],
    "Short_Term_Borrowings": [
        ("us-gaap", "ShortTermBorrowings"),
        ("us-gaap", "CommercialPaper"),
        ("us-gaap", "OtherShortTermBorrowings"),
        ("ifrs-full", "ShorttermBorrowings"),
    ],
    "Current_Portion_LT_Debt": [
        ("us-gaap", "LongTermDebtCurrent"),
        ("us-gaap", "LongTermDebtAndCapitalLeaseObligationsCurrent"),
        ("ifrs-full", "CurrentPortionOfLongtermBorrowings"),
    ],
    "Total_Debt_Combined": [
        ("us-gaap", "DebtLongtermAndShorttermCombinedAmount"),
    ],
    "Cash_And_STI_Combined": [
        ("us-gaap", "CashCashEquivalentsAndShortTermInvestments"),
    ],
    "Cash": [
        ("us-gaap", "CashAndCashEquivalentsAtCarryingValue"),
        ("ifrs-full", "CashAndCashEquivalents"),
    ],
    "Short_Term_Investments": [
        ("us-gaap", "MarketableSecuritiesCurrent"),
        ("us-gaap", "ShortTermInvestments"),
        ("us-gaap", "AvailableForSaleSecuritiesDebtSecuritiesCurrent"),
        ("ifrs-full", "CurrentFinancialAssets"),
    ],
    "Noncurrent_Marketable_Securities": [
        ("us-gaap", "MarketableSecuritiesNoncurrent"),
        ("us-gaap", "AvailableForSaleSecuritiesDebtSecuritiesNoncurrent"),
        ("us-gaap", "DebtSecuritiesAvailableForSaleNoncurrent"),
    ],
    "Nonmarketable_Securities": [
        ("us-gaap", "OtherLongTermInvestments"),
        ("us-gaap", "NonmarketableSecurities"),
        ("us-gaap", "EquitySecuritiesWithoutReadilyDeterminableFairValueAmount"),
    ],
    "Long_Term_Investments_Combined": [
        ("us-gaap", "LongTermInvestments"),
    ],
    "Shares_Out": [
        ("us-gaap", "WeightedAverageNumberOfDilutedSharesOutstanding"),
        ("us-gaap", "CommonStockSharesOutstanding"),
        ("dei", "EntityCommonStockSharesOutstanding"),
        ("ifrs-full", "AdjustedWeightedAverageShares"),
        ("ifrs-full", "NumberOfSharesIssued"),
    ],
}


class RateLimiter:
    """Thread-safe shared rate limiter to keep SEC calls safely under 10 req/sec."""

    def __init__(self, max_per_sec):
        self.min_interval = 1.0 / max_per_sec
        self.lock = threading.Lock()
        self.next_allowed = 0.0

    def wait(self):
        with self.lock:
            now = time.monotonic()
            if now < self.next_allowed:
                sleep_for = self.next_allowed - now
                self.next_allowed += self.min_interval
            else:
                sleep_for = 0.0
                self.next_allowed = now + self.min_interval
        if sleep_for > 0:
            time.sleep(sleep_for)


RATE_LIMITER = RateLimiter(MAX_REQ_PER_SEC)


def parse_date(d_str):
    return datetime.strptime(d_str, "%Y-%m-%d").date()


def is_fresh(metric_end, anchor_end):
    if not metric_end or not anchor_end:
        return True
    return (parse_date(anchor_end) - parse_date(metric_end)).days <= MAX_STALE_DAYS


def fetch_company_facts(cik, retries=3):
    cik_padded = str(cik).strip().zfill(10)
    url = "https" + "://data.sec.gov/api/xbrl/companyfacts/CIK" + cik_padded + ".json"

    for attempt in range(retries):
        RATE_LIMITER.wait()
        req = urllib.request.Request(
            url,
            headers={"User-Agent": USER_AGENT, "Accept-Encoding": "gzip"},
        )
        try:
            with urllib.request.urlopen(req, timeout=35) as resp:
                raw = resp.read()
                if resp.info().get("Content-Encoding") == "gzip":
                    raw = gzip.decompress(raw)
                return json.loads(raw.decode("utf-8"))
        except urllib.error.HTTPError as exc:
            if exc.code == 404:
                raise exc  # No XBRL companyfacts for this CIK; don't retry
            if attempt < retries - 1 and exc.code in (429, 500, 502, 503, 504):
                time.sleep(2.5 * (attempt + 1))
                continue
            raise exc
        except Exception as exc:
            if attempt < retries - 1:
                time.sleep(2.5 * (attempt + 1))
                continue
            raise exc


def iter_tag_entries(facts_json, tag_list, prefer_curr="USD", is_shares=False):
    facts = facts_json.get("facts", {})
    curr_order = []
    for c in (prefer_curr, "USD", "CAD"):
        if c and c not in curr_order:
            curr_order.append(c)

    for taxonomy, tag in tag_list:
        concept = facts.get(taxonomy, {}).get(tag)
        if not concept:
            continue
        units = concept.get("units", {})

        entries = None
        curr = None
        if is_shares:
            if "shares" in units and units["shares"]:
                entries, curr = units["shares"], "shares"
        else:
            for c in curr_order:
                if c in units and units[c]:
                    entries, curr = units[c], c
                    break
            if entries is None:
                for c, vals in units.items():
                    if c != "shares" and vals:
                        entries, curr = vals, c
                        break

        if not entries:
            continue

        valid = [
            e for e in entries
            if e.get("form") in VALID_FORMS and e.get("end") and e.get("val") is not None
        ]
        if valid:
            yield valid, curr


def compute_ttm(entries):
    valid = [e for e in entries if e.get("start") and e.get("end") and e.get("val") is not None]
    if not valid:
        return None, None, None

    dedup = {}
    for e in valid:
        key = (e["start"], e["end"])
        if key not in dedup or e.get("filed", "") > dedup[key].get("filed", ""):
            dedup[key] = e
    items = list(dedup.values())

    twelve_month = [
        e for e in items
        if 330 <= (parse_date(e["end"]) - parse_date(e["start"])).days <= 380
    ]
    if not twelve_month:
        return None, None, None

    latest_12m = max(twelve_month, key=lambda x: x["end"])
    latest_12m_end = parse_date(latest_12m["end"])

    annuals = [e for e in twelve_month if e.get("form") in ANNUAL_FORMS]
    latest_fy = max(annuals, key=lambda x: x["end"]) if annuals else latest_12m
    fy_end = parse_date(latest_fy["end"])

    ytds = []
    for e in items:
        s_date = parse_date(e["start"])
        e_date = parse_date(e["end"])
        days = (e_date - s_date).days
        if e_date > fy_end and abs((s_date - fy_end).days) <= 15 and 70 <= days <= 300:
            ytds.append(e)

    if ytds:
        latest_ytd = max(ytds, key=lambda x: x["end"])
        ytd_end = parse_date(latest_ytd["end"])
        if latest_12m_end >= ytd_end:
            mode = "EDGAR_FY" if latest_12m.get("form") in ANNUAL_FORMS else "EDGAR_TTM"
            return latest_12m["val"], latest_12m["end"], mode

        ytd_days = (ytd_end - parse_date(latest_ytd["start"])).days
        prev_matches = []
        for e in items:
            e_date = parse_date(e["end"])
            days = (e_date - parse_date(e["start"])).days
            gap = (ytd_end - e_date).days
            if 350 <= gap <= 380 and abs(days - ytd_days) <= 15:
                prev_matches.append(e)

        if prev_matches:
            prev_ytd = max(prev_matches, key=lambda x: x.get("filed", ""))
            ttm_val = latest_fy["val"] + latest_ytd["val"] - prev_ytd["val"]
            return ttm_val, latest_ytd["end"], "EDGAR_TTM"

    mode = "EDGAR_FY" if latest_12m.get("form") in ANNUAL_FORMS else "EDGAR_TTM"
    return latest_12m["val"], latest_12m["end"], mode


def get_best_ttm(facts_json, tag_list, prefer_curr="USD"):
    """Tests each candidate tag and picks the freshest tag that yields a valid TTM/FY value."""
    best = (None, None, None, None)  # val, end, mode, curr
    for valid, curr in iter_tag_entries(facts_json, tag_list, prefer_curr):
        val, end, mode = compute_ttm(valid)
        if val is not None and end:
            if best[1] is None or end > best[1]:
                best = (val, end, mode, curr)
    return best


def get_best_instant(facts_json, tag_list, prefer_curr="USD", is_shares=False):
    best_val, best_end, best_filed = None, "", ""
    for valid, _ in iter_tag_entries(facts_json, tag_list, prefer_curr, is_shares=is_shares):
        latest = max(valid, key=lambda x: (x["end"], x.get("filed", "")))
        if latest["end"] > best_end or (
            latest["end"] == best_end and latest.get("filed", "") > best_filed
        ):
            best_val = latest["val"]
            best_end = latest["end"]
            best_filed = latest.get("filed", "")
    return best_val, (best_end or None)


def to_millions(val):
    if val is None:
        return ""
    return round(val / 1_000_000, 2)


def extract_from_facts(facts_json, row):
    ticker = row["Ticker"].strip()
    exchange = row["Exchange"].strip()
    prefer_curr = row.get("Currency", "USD").strip().upper() or "USD"

    rev, rev_end, source_mode, rev_curr = get_best_ttm(facts_json, TAGS["Revenue"], prefer_curr)
    op_inc, op_end, op_mode, op_curr = get_best_ttm(facts_json, TAGS["Operating_Income"], prefer_curr)

    anchor_end = max([d for d in (rev_end, op_end) if d], default="")
    source_mode = source_mode or op_mode or "EDGAR"

    if rev is not None and not is_fresh(rev_end, anchor_end):
        rev = None
    if op_inc is not None and not is_fresh(op_end, anchor_end):
        op_inc = None

    da, da_end, _, _ = get_best_ttm(facts_json, TAGS["DA"], prefer_curr)
    if da is not None and not is_fresh(da_end, anchor_end):
        da = None

    capex_raw, capex_end, _, _ = get_best_ttm(facts_json, TAGS["Total_CapEx"], prefer_curr)
    capex = abs(capex_raw) if (capex_raw is not None and is_fresh(capex_end, anchor_end)) else None

    int_exp, ie_end, _, _ = get_best_ttm(facts_json, TAGS["Interest_Expense"], prefer_curr)
    if int_exp is not None and not is_fresh(ie_end, anchor_end):
        int_exp = None

    int_inc, ii_end, _, _ = get_best_ttm(facts_json, TAGS["Interest_Income"], prefer_curr)
    if int_inc is not None and not is_fresh(ii_end, anchor_end):
        int_inc = None

    net_interest = ((int_exp or 0) - (int_inc or 0)) if (int_exp is not None or int_inc is not None) else None

    derived_opinc = False
    if op_inc is None:
        pretax, pt_end, pt_mode, pt_curr = get_best_ttm(facts_json, TAGS["PreTax_Income"], prefer_curr)
        if pretax is not None and is_fresh(pt_end, anchor_end):
            op_inc = pretax + (net_interest or 0)
            anchor_end = anchor_end or pt_end
            source_mode = source_mode if source_mode != "EDGAR" else (pt_mode or "EDGAR")
            op_curr = op_curr or pt_curr
            derived_opinc = True

    inc_tax, tax_end, _, _ = get_best_ttm(facts_json, TAGS["Income_Tax"], prefer_curr)
    if inc_tax is not None and not is_fresh(tax_end, anchor_end):
        inc_tax = None

    # Balance Sheet: Total Debt
    lt_debt, lt_end = get_best_instant(facts_json, TAGS["Long_Term_Debt"], prefer_curr)
    if lt_debt is not None and not is_fresh(lt_end, anchor_end):
        lt_debt = None

    st_debt, dc_end = get_best_instant(facts_json, TAGS["Debt_Current_Combined"], prefer_curr)
    if st_debt is not None and not is_fresh(dc_end, anchor_end):
        st_debt = None

    if st_debt is None:
        stb, stb_end = get_best_instant(facts_json, TAGS["Short_Term_Borrowings"], prefer_curr)
        if stb is not None and not is_fresh(stb_end, anchor_end):
            stb = None

        cplt, cplt_end = get_best_instant(facts_json, TAGS["Current_Portion_LT_Debt"], prefer_curr)
        if cplt is not None and not is_fresh(cplt_end, anchor_end):
            cplt = None

        if stb is not None or cplt is not None:
            st_debt = (stb or 0) + (cplt or 0)

    if lt_debt is not None or st_debt is not None:
        total_debt = (lt_debt or 0) + (st_debt or 0)
    else:
        comb_debt, cd_end = get_best_instant(facts_json, TAGS["Total_Debt_Combined"], prefer_curr)
        total_debt = comb_debt if (comb_debt is not None and is_fresh(cd_end, anchor_end)) else None

    # Balance Sheet: Cash + Marketable & Non-Marketable Securities
    comb_cash, comb_end = get_best_instant(facts_json, TAGS["Cash_And_STI_Combined"], prefer_curr)
    if comb_cash is not None and not is_fresh(comb_end, anchor_end):
        comb_cash, comb_end = None, None

    cash, cash_end = get_best_instant(facts_json, TAGS["Cash"], prefer_curr)
    if cash is not None and not is_fresh(cash_end, anchor_end):
        cash, cash_end = None, None

    sti, sti_end = get_best_instant(facts_json, TAGS["Short_Term_Investments"], prefer_curr)
    if sti is not None and not is_fresh(sti_end, anchor_end):
        sti = None

    if comb_cash is not None and (not cash_end or comb_end >= cash_end):
        curr_cash_and_sti = comb_cash
    else:
        curr_cash_and_sti = (cash or 0) + (sti or 0)

    nc_mkt, nc_mkt_end = get_best_instant(facts_json, TAGS["Noncurrent_Marketable_Securities"], prefer_curr)
    if nc_mkt is not None and not is_fresh(nc_mkt_end, anchor_end):
        nc_mkt = None

    non_mkt, non_mkt_end = get_best_instant(facts_json, TAGS["Nonmarketable_Securities"], prefer_curr)
    if non_mkt is not None and not is_fresh(non_mkt_end, anchor_end):
        non_mkt = None

    lt_inv_fallback = None
    if nc_mkt is None and non_mkt is None:
        lt_inv_fallback, lt_inv_end = get_best_instant(facts_json, TAGS["Long_Term_Investments_Combined"], prefer_curr)
        if lt_inv_fallback is not None and not is_fresh(lt_inv_end, anchor_end):
            lt_inv_fallback = None

    total_cash_and_sec = curr_cash_and_sti + (nc_mkt or 0) + (non_mkt or 0) + (lt_inv_fallback or 0)

    if total_debt is not None:
        net_debt = total_debt - total_cash_and_sec
    elif comb_cash is not None or cash is not None:
        # Debt-free companies with cash on balance sheet
        net_debt = -total_cash_and_sec
    else:
        net_debt = None

    shares, sh_end = get_best_instant(facts_json, TAGS["Shares_Out"], prefer_curr, is_shares=True)
    if shares is not None and not is_fresh(sh_end, anchor_end):
        shares = None

    report_curr = rev_curr or op_curr or prefer_curr

    missing = [
        name for name, val in [
            ("Rev", rev), ("OpInc", op_inc), ("DA", da),
            ("CapEx", capex), ("Tax", inc_tax), ("NetDebt", net_debt), ("Shares", shares),
        ]
        if val is None
    ]
    if missing:
        flag = f"MISSING: {','.join(missing)}"
    elif derived_opinc:
        flag = "OK (OpInc derived)"
    else:
        flag = "OK"

    return {
        "Ticker": ticker, "Exchange": exchange, "Report_Curr": report_curr,
        "Period_End": anchor_end, "Revenue": to_millions(rev),
        "Operating_Income": to_millions(op_inc), "DA": to_millions(da),
        "Total_CapEx": to_millions(capex), "Net_Interest": to_millions(net_interest),
        "Income_Tax": to_millions(inc_tax), "Net_Debt": to_millions(net_debt),
        "Shares_Out": to_millions(shares), "Data_Source": source_mode,
        "Last_Updated": date.today().isoformat(), "Flag": flag,
    }


def process_cik_group(cik, rows, existing_rows):
    """Fetches SEC companyfacts ONCE per CIK and extracts all tickers sharing that CIK."""
    results = {}
    try:
        facts_json = fetch_company_facts(cik)
    except Exception as exc:
        for row in rows:
            tk = row["Ticker"].strip()
            prev = existing_rows.get(tk)
            if prev and prev.get("Period_End"):
                results[tk] = prev
            else:
                results[tk] = {
                    "Ticker": tk, "Exchange": row["Exchange"].strip(),
                    "Report_Curr": row.get("Currency", "USD").strip().upper() or "USD",
                    "Period_End": "", "Revenue": "", "Operating_Income": "", "DA": "",
                    "Total_CapEx": "", "Net_Interest": "", "Income_Tax": "", "Net_Debt": "",
                    "Shares_Out": "", "Data_Source": "EDGAR_ERROR",
                    "Last_Updated": date.today().isoformat(), "Flag": f"FETCH_FAILED: {str(exc)[:80]}",
                }
        return results, f"ERR:{cik}"

    for row in rows:
        tk = row["Ticker"].strip()
        results[tk] = extract_from_facts(facts_json, row)
    return results, "OK"


def main():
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

    # Group EDGAR rows by unique CIK so dual-class stocks (GOOG/GOOGL) only download once
    cik_groups = {}
    for row in tickers:
        if row.get("Source", "").strip().upper() == "EDGAR" and row.get("CIK", "").strip():
            cik = row["CIK"].strip().zfill(10)
            cik_groups.setdefault(cik, []).append(row)

    total_ciks = len(cik_groups)
    print(f"Fetching {total_ciks} unique EDGAR CIKs with {MAX_WORKERS} workers ({MAX_REQ_PER_SEC} req/s max)...", flush=True)

    t0 = time.time()
    done_ciks = 0
    errors = 0

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = {
            executor.submit(process_cik_group, cik, rows, existing_rows): cik
            for cik, rows in cik_groups.items()
        }
        for future in as_completed(futures):
            cik = futures[future]
            done_ciks += 1
            try:
                res_map, status = future.result()
                existing_rows.update(res_map)
                if status != "OK":
                    errors += 1
            except Exception as exc:
                errors += 1
                print(f"[ERROR] Worker crash on CIK {cik}: {exc}", flush=True)

            if done_ciks % 100 == 0 or done_ciks == total_ciks:
                elapsed = round(time.time() - t0, 1)
                print(f"Progress: {done_ciks}/{total_ciks} CIKs ({elapsed}s elapsed, {errors} errors)", flush=True)

    seen = set()
    written = 0
    with open(OUTPUT_CSV, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        for t in tickers:
            tk = t["Ticker"].strip()
            if tk in existing_rows and tk not in seen:
                writer.writerow(existing_rows[tk])
                seen.add(tk)
                written += 1

    print(f"Done! Wrote {written} rows to {OUTPUT_CSV} in {round(time.time() - t0, 1)}s.", flush=True)


if __name__ == "__main__":
    main()
