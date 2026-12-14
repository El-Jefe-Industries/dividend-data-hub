import csv
import gzip
import json
import os
import time
import urllib.request
from datetime import datetime, date

# ==============================================================================
# CONFIGURATION
# ==============================================================================
INPUT_CSV = "fundamentals_tickers.csv"
OUTPUT_CSV = "fundamentals.csv"
USER_AGENT = "VibeCodePortfolio japejs@gmail.com"
MAX_STALE_DAYS = 400  # Reject any metric older than 400 days behind the latest filing

VALID_FORMS = {"10-K", "10-Q", "40-F", "20-F", "10-K/A", "10-Q/A", "40-F/A", "20-F/A"}
ANNUAL_FORMS = {"10-K", "40-F", "20-F", "10-K/A", "40-F/A", "20-F/A"}

TAGS = {
    "Revenue": [
        ("us-gaap", "RevenueFromContractWithCustomerExcludingAssessedTax"),
        ("us-gaap", "Revenues"),
        ("us-gaap", "SalesRevenueNet"),
        ("us-gaap", "RevenueFromContractWithCustomerIncludingAssessedTax"),
        ("ifrs-full", "Revenue"),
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
        ("us-gaap", "Depreciation"),
        ("ifrs-full", "AdjustmentsForDepreciationAndAmortisationExpense"),
        ("ifrs-full", "DepreciationAndAmortisationExpense"),
    ],
    "Total_CapEx": [
        ("us-gaap", "PaymentsToAcquirePropertyPlantAndEquipment"),
        ("us-gaap", "PaymentsToAcquireProductiveAssets"),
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
        ("us-gaap", "LongTermDebt"),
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


def parse_date(d_str):
    return datetime.strptime(d_str, "%Y-%m-%d").date()


def is_fresh(metric_end, anchor_end):
    """Returns False if a metric's date is stale compared to the company's latest filing."""
    if not metric_end or not anchor_end:
        return True
    return (parse_date(anchor_end) - parse_date(metric_end)).days <= MAX_STALE_DAYS


def fetch_company_facts(cik):
    cik_padded = str(cik).strip().zfill(10)
    url = f"https://data.sec.gov/api/xbrl/companyfacts/CIK{cik_padded}.json"
    req = urllib.request.Request(
        url,
        headers={"User-Agent": USER_AGENT, "Accept-Encoding": "gzip"},
    )
    with urllib.request.urlopen(req, timeout=30) as resp:
        raw = resp.read()
        if resp.info().get("Content-Encoding") == "gzip":
            raw = gzip.decompress(raw)
        return json.loads(raw.decode("utf-8"))


def get_freshest_entries(facts_json, tag_list, prefer_curr="USD", is_shares=False):
    facts = facts_json.get("facts", {})
    best_entries = []
    best_curr = None
    best_max_end = ""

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
        if not valid:
            continue

        max_end = max(e["end"] for e in valid)
        if max_end > best_max_end:
            best_max_end = max_end
            best_entries = valid
            best_curr = curr

    return best_entries, best_curr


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


def compute_instant(entries):
    if not entries:
        return None, None
    latest = max(entries, key=lambda x: (x["end"], x.get("filed", "")))
    return latest["val"], latest["end"]


def to_millions(val):
    if val is None:
        return ""
    return round(val / 1_000_000, 2)


def process_ticker(row):
    ticker = row["Ticker"].strip()
    exchange = row["Exchange"].strip()
    prefer_curr = row.get("Currency", "USD").strip().upper() or "USD"
    cik = row["CIK"].strip()

    try:
        facts_json = fetch_company_facts(cik)
    except Exception as exc:
        print(f"[ERROR] {ticker} (CIK {cik}): {exc}")
        return {
            "Ticker": ticker, "Exchange": exchange, "Report_Curr": prefer_curr,
            "Period_End": "", "Revenue": "", "Operating_Income": "", "DA": "",
            "Total_CapEx": "", "Net_Interest": "", "Income_Tax": "", "Net_Debt": "",
            "Shares_Out": "", "Data_Source": "EDGAR_ERROR",
            "Last_Updated": date.today().isoformat(), "Flag": f"FETCH_FAILED: {exc}",
        }

    # Anchor period from Revenue or Operating Income
    rev_entries, rev_curr = get_freshest_entries(facts_json, TAGS["Revenue"], prefer_curr)
    rev, rev_end, source_mode = compute_ttm(rev_entries)

    op_entries, op_curr = get_freshest_entries(facts_json, TAGS["Operating_Income"], prefer_curr)
    op_inc, op_end, op_mode = compute_ttm(op_entries)

    anchor_end = max([d for d in (rev_end, op_end) if d], default="")
    source_mode = source_mode or op_mode or "EDGAR"

    if rev is not None and not is_fresh(rev_end, anchor_end):
        rev = None
    if op_inc is not None and not is_fresh(op_end, anchor_end):
        op_inc = None

    da_entries, _ = get_freshest_entries(facts_json, TAGS["DA"], prefer_curr)
    da, da_end, _ = compute_ttm(da_entries)
    if da is not None and not is_fresh(da_end, anchor_end):
        da = None

    capex_entries, _ = get_freshest_entries(facts_json, TAGS["Total_CapEx"], prefer_curr)
    capex_raw, capex_end, _ = compute_ttm(capex_entries)
    capex = abs(capex_raw) if (capex_raw is not None and is_fresh(capex_end, anchor_end)) else None

    int_exp_entries, _ = get_freshest_entries(facts_json, TAGS["Interest_Expense"], prefer_curr)
    int_exp, ie_end, _ = compute_ttm(int_exp_entries)
    if int_exp is not None and not is_fresh(ie_end, anchor_end):
        int_exp = None

    int_inc_entries, _ = get_freshest_entries(facts_json, TAGS["Interest_Income"], prefer_curr)
    int_inc, ii_end, _ = compute_ttm(int_inc_entries)
    if int_inc is not None and not is_fresh(ii_end, anchor_end):
        int_inc = None

    net_interest = ((int_exp or 0) - (int_inc or 0)) if (int_exp is not None or int_inc is not None) else None

    derived_opinc = False
    if op_inc is None:
        pt_entries, _ = get_freshest_entries(facts_json, TAGS["PreTax_Income"], prefer_curr)
        pretax, pt_end, _ = compute_ttm(pt_entries)
        if pretax is not None and is_fresh(pt_end, anchor_end):
            op_inc = pretax + (net_interest or 0)
            anchor_end = anchor_end or pt_end
            derived_opinc = True

    tax_entries, _ = get_freshest_entries(facts_json, TAGS["Income_Tax"], prefer_curr)
    inc_tax, tax_end, _ = compute_ttm(tax_entries)
    if inc_tax is not None and not is_fresh(tax_end, anchor_end):
        inc_tax = None

    # ------------------------------------------------------------------
    # Balance Sheet: Total Debt
    # ------------------------------------------------------------------
    lt_entries, _ = get_freshest_entries(facts_json, TAGS["Long_Term_Debt"], prefer_curr)
    lt_debt, lt_end = compute_instant(lt_entries)
    if lt_debt is not None and not is_fresh(lt_end, anchor_end):
        lt_debt = None

    dc_entries, _ = get_freshest_entries(facts_json, TAGS["Debt_Current_Combined"], prefer_curr)
    st_debt, dc_end = compute_instant(dc_entries)
    if st_debt is not None and not is_fresh(dc_end, anchor_end):
        st_debt = None

    if st_debt is None:
        stb_entries, _ = get_freshest_entries(facts_json, TAGS["Short_Term_Borrowings"], prefer_curr)
        stb, stb_end = compute_instant(stb_entries)
        if stb is not None and not is_fresh(stb_end, anchor_end):
            stb = None

        cplt_entries, _ = get_freshest_entries(facts_json, TAGS["Current_Portion_LT_Debt"], prefer_curr)
        cplt, cplt_end = compute_instant(cplt_entries)
        if cplt is not None and not is_fresh(cplt_end, anchor_end):
            cplt = None

        if stb is not None or cplt is not None:
            st_debt = (stb or 0) + (cplt or 0)

    # ------------------------------------------------------------------
    # Balance Sheet: Cash + Marketable & Non-Marketable Securities
    # ------------------------------------------------------------------
    comb_entries, _ = get_freshest_entries(facts_json, TAGS["Cash_And_STI_Combined"], prefer_curr)
    comb_cash, comb_end = compute_instant(comb_entries)
    if comb_cash is not None and not is_fresh(comb_end, anchor_end):
        comb_cash, comb_end = None, None

    cash_entries, _ = get_freshest_entries(facts_json, TAGS["Cash"], prefer_curr)
    cash, cash_end = compute_instant(cash_entries)
    if cash is not None and not is_fresh(cash_end, anchor_end):
        cash, cash_end = None, None

    sti_entries, _ = get_freshest_entries(facts_json, TAGS["Short_Term_Investments"], prefer_curr)
    sti, sti_end = compute_instant(sti_entries)
    if sti is not None and not is_fresh(sti_end, anchor_end):
        sti = None

    # Use combined Cash+STI subtotal when fresh and at least as recent as Cash (prevents double-counting)
    if comb_cash is not None and (not cash_end or comb_end >= cash_end):
        curr_cash_and_sti = comb_cash
    else:
        curr_cash_and_sti = (cash or 0) + (sti or 0)

    nc_mkt_entries, _ = get_freshest_entries(facts_json, TAGS["Noncurrent_Marketable_Securities"], prefer_curr)
    nc_mkt, nc_mkt_end = compute_instant(nc_mkt_entries)
    if nc_mkt is not None and not is_fresh(nc_mkt_end, anchor_end):
        nc_mkt = None

    non_mkt_entries, _ = get_freshest_entries(facts_json, TAGS["Nonmarketable_Securities"], prefer_curr)
    non_mkt, non_mkt_end = compute_instant(non_mkt_entries)
    if non_mkt is not None and not is_fresh(non_mkt_end, anchor_end):
        non_mkt = None

    # Fallback to umbrella LongTermInvestments ONLY if both specific non-current buckets are absent
    lt_inv_fallback = None
    if nc_mkt is None and non_mkt is None:
        lt_inv_entries, _ = get_freshest_entries(facts_json, TAGS["Long_Term_Investments_Combined"], prefer_curr)
        lt_inv_fallback, lt_inv_end = compute_instant(lt_inv_entries)
        if lt_inv_fallback is not None and not is_fresh(lt_inv_end, anchor_end):
            lt_inv_fallback = None

    noncurr_securities = (nc_mkt or 0) + (non_mkt or 0) + (lt_inv_fallback or 0)
    total_cash_and_sec = curr_cash_and_sti + noncurr_securities

    if lt_debt is not None or st_debt is not None:
        total_debt = (lt_debt or 0) + (st_debt or 0)
        net_debt = total_debt - total_cash_and_sec
    else:
        total_debt = None
        net_debt = None

    shares_entries, _ = get_freshest_entries(facts_json, TAGS["Shares_Out"], prefer_curr, is_shares=True)
    shares, sh_end = compute_instant(shares_entries)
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

    print(
        f"[OK] {ticker} | {report_curr} | {anchor_end} | {flag} | "
        f"Debt={to_millions(total_debt)} | CurrCash={to_millions(curr_cash_and_sti)} | "
        f"NC_Mkt={to_millions(nc_mkt)} | NonMkt={to_millions(non_mkt or lt_inv_fallback)} | "
        f"NetDebt={to_millions(net_debt)}"
    )

    return {
        "Ticker": ticker, "Exchange": exchange, "Report_Curr": report_curr,
        "Period_End": anchor_end, "Revenue": to_millions(rev),
        "Operating_Income": to_millions(op_inc), "DA": to_millions(da),
        "Total_CapEx": to_millions(capex), "Net_Interest": to_millions(net_interest),
        "Income_Tax": to_millions(inc_tax), "Net_Debt": to_millions(net_debt),
        "Shares_Out": to_millions(shares), "Data_Source": source_mode,
        "Last_Updated": date.today().isoformat(), "Flag": flag,
    }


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

    for row in tickers:
        if row.get("Source", "").strip().upper() == "EDGAR" and row.get("CIK", "").strip():
            result = process_ticker(row)
            existing_rows[result["Ticker"]] = result
            time.sleep(0.15)

    with open(OUTPUT_CSV, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        for t in tickers:
            tk = t["Ticker"].strip()
            if tk in existing_rows:
                writer.writerow(existing_rows[tk])

    print(f"Done! Wrote {len(existing_rows)} rows to {OUTPUT_CSV}.")


if __name__ == "__main__":
    main()
