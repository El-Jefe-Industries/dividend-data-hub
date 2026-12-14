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
        ("us-gaap", "Revenues"),
        ("us-gaap", "RealEstateRevenueNet"),
        ("us-gaap", "RegulatedAndUnregulatedOperatingRevenue"),
        ("us-gaap", "RevenueFromContractWithCustomerExcludingAssessedTax"),
        ("us-gaap", "SalesRevenueNet"),
        ("us-gaap", "RevenueFromContractWithCustomerIncludingAssessedTax"),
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
    # NOTE: Do NOT include InterestAndDividendIncomeOperating here (that is bank loan revenue)
    "Interest_Income": [
        ("us-gaap", "InvestmentIncomeInterest"),
        ("us-gaap", "InterestIncomeOther"),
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
                raise exc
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
