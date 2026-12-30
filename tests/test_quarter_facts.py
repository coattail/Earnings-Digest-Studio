import unittest
from unittest.mock import patch

from app.services.local_data import get_companyfacts_quarter_supplement
from app.services.quarter_facts import extract_quarters


def flow(start, end, value, accession="A", **metadata):
    return dict(start=start, end=end, val=value, accn=accession, **metadata)


def unit(*facts, currency="USD"):
    return {"units": {currency: list(facts)}}


def rows(**tags):
    return extract_quarters({"facts": {"us-gaap": tags}})


class QuarterFactsTest(unittest.TestCase):
    def test_52_week_fiscal_year_and_fourth_quarter(self):
        prior = flow("2025-01-27", "2025-10-26", 170, "q3", fp="Q3", fy=2026, form="10-Q")
        full = flow("2025-01-27", "2026-01-25", 240, "fy", fp="FY", fy=2026, form="10-K", filed="2026-02-25")
        (row,) = rows(
            Revenues=unit(full, prior), EarningsPerShareDiluted=unit(full, prior, currency="USD/shares")
        )
        self.assertEqual(
            (row["period"], row["start"], row["fiscal_year"], row["fiscal_quarter"]),
            ("2025Q4", "2025-10-27", 2026, "Q4"),
        )
        self.assertEqual(row["revenue"], 70)
        self.assertEqual(row["sources"]["revenue"], ["fy", "q3"])
        self.assertEqual(row["filed"], "2026-02-25")
        self.assertEqual(row["derived"], ["revenue"])
        self.assertIsNone(row["eps"])

    def test_year_minus_three_exact_quarters(self):
        items = [
            flow("2024-01-01", "2024-03-31", 9),
            flow("2024-04-01", "2024-06-30", -4),
            flow("2024-07-01", "2024-09-30", 10),
            flow("2024-01-01", "2024-12-31", -5),
        ]
        result = rows(NetIncomeLoss=unit(*items))
        self.assertEqual([r["net_income"] for r in result], [9, -4, 10, -20])
        self.assertEqual(len(rows(NetIncomeLoss=unit(items[0], *items[2:]))), 2)
        self.assertEqual(rows(Revenues=unit(items[-1])), [])

    def test_cash_flow_does_not_cross_gaps_and_direct_overrides_ytd(self):
        q1 = flow("2025-01-01", "2025-03-31", 12)
        h1 = flow("2025-01-01", "2025-06-30", 9)
        nine = flow("2025-01-01", "2025-09-30", 8)
        q3 = flow("2025-07-01", "2025-09-30", 5)
        result = rows(
            Revenues=unit(q1, h1, nine, q3),
            NetCashProvidedByUsedInOperatingActivities=unit(q1, h1),
            PaymentsToAcquirePropertyPlantAndEquipment=unit(q1, nine),
        )
        self.assertEqual(result[-1]["revenue"], 5)
        self.assertNotIn("revenue", result[-1]["derived"])
        self.assertEqual(result[1]["operating_cash_flow"], -3)
        self.assertIsNone(result[-1]["capex"])

    def test_annual_does_not_mix_concepts_or_currencies(self):
        prior = flow("2025-01-01", "2025-09-30", 87)
        annual = flow("2025-01-01", "2025-12-31", 119)
        self.assertEqual(rows(Revenues=unit(annual), SalesRevenueNet=unit(prior)), [])
        self.assertEqual(rows(Revenues={"units": {"USD": [annual], "CAD": [prior]}}), [])

    def test_confirmed_misdated_annual_table_does_not_override_real_q4(self):
        ytd = flow("2023-01-01", "2023-09-30", 3100, "nine", form="10-Q", filed="2023-10-15")
        full = flow("2023-01-01", "2023-12-31", 4500, "full", form="10-K", filed="2024-01-26")
        wrong = dict(full, start="2023-10-01", val=900)
        confirmed = dict(wrong, val=1400, accn="comparative", filed="2025-01-28")
        (result,) = rows(
            Revenues=unit(ytd, full, wrong, confirmed),
            EarningsPerShareDiluted=unit(dict(wrong, val=7), currency="USD/shares"),
        )
        self.assertEqual(result["revenue"], 1400)
        self.assertEqual(result["accession"], "comparative")
        self.assertIsNone(result["eps"])
        self.assertTrue(result["notes"])

    def test_year_minus_nine_months_does_not_use_unrelated_later_recast(self):
        prior = flow("2022-01-01", "2022-09-30", 80, "9m", form="10-Q", filed="2023-11-01")
        annual = flow("2022-01-01", "2022-12-31", 125, "fy", form="10-K", filed="2024-02-01")
        recast = dict(annual, val=150, accn="later", filed="2025-02-01")
        (row,) = rows(Revenues=unit(recast, prior, annual))
        self.assertEqual(row["revenue"], 45)
        self.assertEqual(row["sources"]["revenue"], ["fy", "9m"])

        # A delayed comparative cannot override an original, contiguous FY/9M pair.
        prior["filed"], annual["filed"] = "2022-11-01", "2023-02-01"
        comparative = dict(recast, start="2022-10-01", val=70)
        (row,) = rows(
            Revenues=unit(annual, comparative, prior),
            EarningsPerShareDiluted=unit(dict(comparative, val=2.5), currency="USD/shares"),
        )
        self.assertEqual(row["revenue"], 45)
        self.assertEqual(row["sources"]["revenue"], ["fy", "9m"])
        self.assertIsNone(row["eps"])
        self.assertTrue(row["notes"])

    @patch("app.services.local_data._load_companyfacts")
    def test_supplement_preserves_negative_free_cash_flow(self, load):
        q1 = flow("2025-01-01", "2025-03-31", 3_000_000_000)
        h1 = flow("2025-01-01", "2025-06-30", 2_000_000_000)
        load.return_value = {
            "facts": {
                "us-gaap": {
                    "NetCashProvidedByUsedInOperatingActivities": unit(q1, h1),
                    "PaymentsToAcquirePropertyPlantAndEquipment": unit(q1, dict(h1, val=7_000_000_000)),
                }
            }
        }
        metrics = get_companyfacts_quarter_supplement("apple", "2025Q2")
        self.assertEqual(metrics["operating_cash_flow_bn"], -1)
        self.assertEqual(metrics["capital_expenditures_bn"], 4)
        self.assertEqual(metrics["free_cash_flow_bn"], -5)

    def test_ifrs_uses_same_unit_and_exact_end_date(self):
        quarter = flow("2025-01-01", "2025-03-31", 23, form="6-K")
        balance = {"end": "2025-03-31", "val": 100}
        (row,) = extract_quarters(
            {
                "facts": {
                    "ifrs-full": {
                        "Revenue": unit(quarter, currency="TWD"),
                        "CashAndCashEquivalents": unit(balance),
                        "Assets": unit(dict(balance, end="2025-03-30"), currency="TWD"),
                        "DilutedEarningsLossPerShare": unit(dict(quarter, val=1.25), currency="TWD/shares"),
                        "PurchaseOfPropertyPlantAndEquipmentClassifiedAsInvestingActivities": unit(
                            dict(quarter, val=-6), currency="TWD"
                        ),
                    }
                }
            }
        )
        self.assertEqual((row["currency"], row["eps"], row["capex"]), ("TWD", 1.25, 6))
        self.assertIsNone(row["cash"])
        self.assertIsNone(row["assets"])

    def test_amendment_supersedes_original_but_later_comparatives_do_not(self):
        old = flow("2024-07-01", "2024-09-30", 44, form="10-Q", fy=2024, fp="Q3", filed="2024-10-10")
        amendment = dict(old, val=45, accn="B", form="10-Q/A", filed="2024-11-10")
        comp = dict(old, val=46, accn="C", fy=2025, filed="2025-10-10")
        later = dict(old, val=47, accn="D", fp="FY", form="10-K", filed="2025-01-20")
        (row,) = rows(Revenues=unit(comp), SalesRevenueNet=unit(amendment, later, old))
        self.assertEqual(
            (row["revenue"], row["accession"], row["fiscal_quarter"], row["fiscal_year"]),
            (45, "B", "Q3", 2024),
        )

    def test_bank_contract_fees_are_not_total_revenue(self):
        interest = flow("2025-01-01", "2025-03-31", 20)
        fees = dict(interest, val=8, accn="B")
        tags = dict(
            InterestIncomeExpenseNet=unit(interest),
            RevenueFromContractWithCustomerExcludingAssessedTax=unit(fees),
        )
        self.assertEqual(rows(**tags), [])
        (row,) = rows(NoninterestIncome=unit(fees), **tags)
        self.assertEqual(row["revenue"], 28)
        self.assertEqual(row["sources"]["revenue"], ["A", "B"])
        (row,) = rows(
            NoninterestIncome=unit(fees), RevenuesNetOfInterestExpense=unit(dict(interest, val=29)), **tags
        )
        self.assertEqual(row["revenue"], 29)
        self.assertNotIn("revenue", row["derived"])

    def test_payment_network_nonoperating_interest_does_not_hide_revenue(self):
        sales = flow("2020-04-01", "2020-06-30", 4837)
        tags = {
            "RevenueFromContractWithCustomerExcludingAssessedTax": unit(sales),
            "InterestIncomeExpenseNet": unit(dict(sales, val=-67)),
            "OperatingIncomeLoss": unit(dict(sales, val=2999)),
            "CostsAndExpenses": unit(dict(sales, val=1838)),
            "NetIncomeLoss": unit(dict(sales, val=2373)),
        }
        (row,) = rows(**tags)
        self.assertEqual(row["revenue"], 4837)
        self.assertIsNone(row["net_interest_income"])
        tags["CostsAndExpenses"] = unit(dict(sales, val=1200))
        self.assertIsNone(rows(**tags)[0]["revenue"])

    def test_goods_sales_requires_consolidated_gross_profit_reconciliation(self):
        sales = flow("2016-01-04", "2016-04-03", 17482)
        tags = {
            "SalesRevenueGoodsNet": unit(sales),
            "CostOfGoodsSold": unit(dict(sales, val=5329)),
            "GrossProfit": unit(dict(sales, val=12153)),
            "NetIncomeLoss": unit(dict(sales, val=4292)),
        }
        (row,) = rows(**tags)
        self.assertEqual(row["period"], "2016Q1")
        self.assertEqual(row["revenue"], 17482)
        self.assertEqual(row["concepts"]["revenue"], "SalesRevenueGoodsNet")
        self.assertEqual(row["cost_of_revenue"], 5329)
        tags["SalesRevenueGoodsNet"] = unit(dict(sales, val=13000))
        self.assertIsNone(rows(**tags)[0]["revenue"])

    def test_debt_does_not_double_count_current_maturities(self):
        revenue = flow("2025-01-01", "2025-03-31", 25)
        end = {"end": "2025-03-31", "val": 10}
        tags = dict(Revenues=unit(revenue), LongTermDebtNoncurrent=unit(end), LongTermDebtCurrent=unit(end))
        (row,) = rows(DebtCurrent=unit(dict(end, val=12)), CostOfRevenue=unit(dict(revenue, val=15)), **tags)
        self.assertEqual(row["debt"], 22)
        self.assertEqual(row["gross_profit"], 10)
        self.assertIsNone(rows(**tags)[0]["debt"])

    def test_malformed_facts_and_nonquarterly_values_are_skipped(self):
        quarter = flow("2025-01-01", "2025-03-31", 0)
        self.assertEqual(
            rows(
                Revenues=unit(
                    None,
                    {},
                    dict(quarter, end="not a date"),
                    dict(quarter, val=True),
                    dict(quarter, val=float("nan")),
                    dict(quarter, val="10"),
                    dict(quarter, end="2025-01-31"),
                )
            ),
            [],
        )
        self.assertEqual(rows(Revenues=unit(quarter))[0]["revenue"], 0)
