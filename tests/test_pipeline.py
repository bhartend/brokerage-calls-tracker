import importlib.util
import json
import os
import sys
import tempfile
import types
import unittest
from datetime import datetime
from pathlib import Path
from unittest import mock


def _load_pipeline_module():
    if "requests" not in sys.modules:
        requests_mod = types.ModuleType("requests")
        requests_mod.get = lambda *a, **kw: None
        requests_mod.post = lambda *a, **kw: None
        sys.modules["requests"] = requests_mod

    if "gspread" not in sys.modules:
        gspread_mod = types.ModuleType("gspread")
        gspread_mod.authorize = lambda creds: None
        sys.modules["gspread"] = gspread_mod

    if "google.oauth2.service_account" not in sys.modules:
        google_mod = sys.modules.setdefault("google", types.ModuleType("google"))
        oauth2_mod = sys.modules.setdefault("google.oauth2", types.ModuleType("google.oauth2"))
        sa_mod = types.ModuleType("google.oauth2.service_account")
        sa_mod.Credentials = types.SimpleNamespace(
            from_service_account_info=lambda info, scopes=None: None
        )
        google_mod.oauth2 = oauth2_mod
        oauth2_mod.service_account = sa_mod
        sys.modules["google.oauth2.service_account"] = sa_mod

    script_path = Path(__file__).resolve().parents[1] / "scripts" / "fetch_brokerage_calls.py"
    spec = importlib.util.spec_from_file_location("fetch_brokerage_calls", script_path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


mod = _load_pipeline_module()


class FakeWS:
    def __init__(self, rows, ws_id=1):
        self.rows = [list(r) for r in rows]
        self.id = ws_id
        self.update_calls = []
        self.append_calls = []
        self.clear_calls = []
        self.reread_override = None

    def get_all_values(self, value_render_option="FORMATTED_VALUE"):
        if self.reread_override is not None:
            return self.reread_override
        return [list(r) for r in self.rows]

    def update(self, range_name=None, values=None, value_input_option=None, **kw):
        self.update_calls.append((range_name, values, value_input_option))
        if range_name == "P1:T1":
            while len(self.rows[0]) < 20:
                self.rows[0].append("")
            for i, v in enumerate(values[0]):
                self.rows[0][15 + i] = v
        elif range_name and range_name.startswith("A1:"):
            self.rows = [list(r) for r in values]
        elif range_name and range_name.startswith("A2:"):
            self.rows = [self.rows[0]] + [list(r) for r in values]

    def append_rows(self, values, value_input_option=None):
        self.append_calls.append((values, value_input_option))
        self.rows.extend([list(r) for r in values])

    def batch_clear(self, ranges):
        self.clear_calls.append(ranges)


class FakeSH:
    def __init__(self, sheets):
        self._sheets = sheets
        self.batch_updates = []

    def worksheet(self, name):
        return self._sheets[name]

    def batch_update(self, body):
        self.batch_updates.append(body)


def make_universe_rows():
    return [
        ["Company Name", "Industry", "Symbol", "Series", "ISIN Code"],
        ["Tata Consultancy Services Limited", "IT", "TCS", "EQ", "INE467B01029"],
        ["Infosys Limited", "IT", "INFY", "EQ", "INE009A01021"],
        ["HDFC Bank Limited", "Bank", "HDFCBANK", "EQ", "INE040A01034"],
        ["ICICI Bank Limited", "Bank", "ICICIBANK", "EQ", "INE090A01021"],
        ["Larsen & Toubro Limited", "Construction", "LT", "EQ", "INE018A01030"],
        ["L&T Finance Limited", "Financial", "LTF", "EQ", "INE498L01015"],
        ["Cholamandalam Investment and Finance Company Limited", "Financial", "CHOLAFIN", "EQ", "INE121A01024"],
        ["The Ramco Cements Limited", "Cement", "RAMCOCEM", "EQ", "INE331A01037"],
        ["Azad Engineering Limited", "Capital Goods", "AZAD", "EQ", "INE02IJ01035"],
        ["IIFL Finance Limited", "Financial", "IIFL", "EQ", "INE530B01024"],
        ["Dr. Reddy's Laboratories Limited", "Pharma", "DRREDDY", "EQ", "INE089A01031"],
        ["Indian Energy Exchange Limited", "Financial", "IEX", "EQ", "INE022Q01020"],
        ["360 ONE WAM Limited", "Financial", "360ONE", "EQ", "INE466L01038"],
        ["PI Industries Limited", "Chemicals", "PIIND", "EQ", "INE603J01030"],
    ]


BASE_CALLS_HEADER = [
    "Date", "Stock", "NSE_Symbol", "Brokerage", "Rating_Bucket", "Raw_Rating",
    "Call_Type", "Target_Price_INR", "CMP_At_Call", "Implied_Upside_%", "Tier",
    "Horizon", "Catalyst", "Note", "Link",
]


class TestCanonicalResolution(unittest.TestCase):
    def setUp(self):
        self.by_name, self.by_sym = mod.load_universe(FakeWS(make_universe_rows()))

    def test_canonical_brokerage_aliases(self):
        cases = {
            "MOFSL": "Motilal Oswal",
            "Motilal Oswal": "Motilal Oswal",
            "Motilal Oswal Financial Services Ltd.": "Motilal Oswal",
            "MOSL": "Motilal Oswal",
            "ICICI Sec": "ICICI Securities",
            "ICICI Securities": "ICICI Securities",
            "I-Sec": "ICICI Securities",
            "Kotak": "Kotak Institutional",
            "Kotak Institutional Equities": "Kotak Institutional",
            "Kotak Securities": "Kotak Institutional",
            "HDFC Sec": "HDFC Securities",
            "JM Fin": "JM Financial",
            "JM Financial Institutional Securities": "JM Financial",
            "J.P. Morgan": "JPMorgan",
            "JPM": "JPMorgan",
            "BofA": "BofA Securities",
            "Bank of America Securities": "BofA Securities",
            "PL Capital": "Prabhudas Lilladher",
            "Emkay": "Emkay Global",
            "Nuvama Institutional Equities": "Nuvama",
            "Unknown Boutique Research": "Unknown Boutique Research",
        }
        for raw, expected in cases.items():
            with self.subTest(raw=raw):
                self.assertEqual(mod.canonical_brokerage(raw), expected)
                self.assertEqual(mod.canonical_brokerage_key(raw), expected.lower())

    def test_headline_brokerage_does_not_misread_kotak_bank(self):
        # Bare "Kotak" must NOT turn "Kotak Bank" into a brokerage in free-text scanning
        self.assertEqual(mod.detect_brokerage("Kotak Bank shares jump 3% today"), "")
        self.assertEqual(
            mod.detect_brokerage("Kotak Institutional Equities maintains Buy on TCS"),
            "Kotak Institutional",
        )

    def test_symbol_aliasing_fixes_lt_finance(self):
        # Caught in production snapshot 2026-12-24
        parsed = mod.parse_headline(
            "Buy Larsen and toubro Finance; target of Rs 370: ICICI Securities - TradingView",
            "T2",
            self.by_name,
            self.by_sym,
        )
        self.assertEqual(len(parsed), 1)
        self.assertEqual(parsed[0]["symbol"], "LTF")
        self.assertEqual(parsed[0]["brokerage"], "ICICI Securities")
        self.assertEqual(parsed[0]["target"], 370.0)


class TestRevisionTracking(unittest.TestCase):
    def setUp(self):
        self.by_name, self.by_sym = mod.load_universe(FakeWS(make_universe_rows()))

    def test_compute_target_revision_all_states(self):
        self.assertEqual(mod.compute_target_revision(1200, None), ("", "", "New"))
        self.assertEqual(mod.compute_target_revision("", None), ("", "", "New"))
        self.assertEqual(mod.compute_target_revision(1200, 1000), (1000.0, 20.0, "Raise"))
        self.assertEqual(mod.compute_target_revision(900, 1000), (1000.0, -10.0, "Cut"))
        self.assertEqual(mod.compute_target_revision(1000, 1000), (1000.0, 0.0, "Maintain"))
        self.assertEqual(mod.compute_target_revision("", 1000), (1000.0, "", "Maintain"))

    def test_apply_revision_tracking_canonicalizes_brokerage_and_chains_dates(self):
        existing_calls = [
            ["2026-12-01", "TCS", "TCS", "MOFSL", "Buy/Bullish", "Buy", "Note", 4000.0, 3800.0, "", "T2", "Both", "Rating", "old", "https://ex/1"],
            ["2026-12-01", "TCS", "TCS", "Citi", "Buy/Bullish", "Buy", "Note", 5000.0, 3800.0, "", "T2", "Both", "Rating", "citi", "https://ex/c1"],
        ]
        history = mod.build_target_history(existing_calls, self.by_name, self.by_sym)

        # Out-of-order input rows must still chain chronologically
        row_later = mod.build_calls_log_row(
            "2026-12-20",
            {"stock": "TCS", "symbol": "TCS", "brokerage": "Motilal Oswal Financial Services", "bucket": "Buy/Bullish", "raw_rating": "Buy", "call_type": "Target Change", "target": 4050.0, "tier": "T2", "horizon": "Both", "catalyst": "Rating", "note": "cut", "extraction_source": "regex"},
            "https://ex/3",
        )
        row_earlier = mod.build_calls_log_row(
            "2026-12-10",
            {"stock": "TCS", "symbol": "TCS", "brokerage": "Motilal Oswal", "bucket": "Buy/Bullish", "raw_rating": "Buy", "call_type": "Target Change", "target": 4500.0, "tier": "T2", "horizon": "Both", "catalyst": "Rating", "note": "raise", "extraction_source": "regex"},
            "https://ex/2",
        )
        row_new_stock = mod.build_calls_log_row(
            "2026-12-15",
            {"stock": "Infosys", "symbol": "INFY", "brokerage": "Motilal Oswal", "bucket": "Buy/Bullish", "raw_rating": "Buy", "call_type": "Initiation", "target": 1900.0, "tier": "T2", "horizon": "Invest", "catalyst": "Rating", "note": "init", "extraction_source": "regex"},
            "https://ex/4",
        )

        new_calls = [row_later, row_earlier, row_new_stock]
        mod.apply_revision_tracking(new_calls, history, self.by_name, self.by_sym)

        # Dec 10 vs Dec 1 MOFSL (4000 -> 4500 = +12.5% Raise; ignores Citi 5000!)
        self.assertEqual(row_earlier[16:19], [4000.0, 12.5, "Raise"])
        # Dec 20 vs Dec 10 Motilal Oswal (4500 -> 4050 = -10.0% Cut)
        self.assertEqual(row_later[16:19], [4500.0, -10.0, "Cut"])
        # First ever call for INFY / Motilal Oswal
        self.assertEqual(row_new_stock[16:19], ["", "", "New"])


class TestGeminiFallbackAndReprocess(unittest.TestCase):
    def setUp(self):
        self.by_name, self.by_sym = mod.load_universe(FakeWS(make_universe_rows()))

    def test_gemini_skipped_safely_when_key_unset(self):
        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop("GEMINI_API_KEY", None)
            with mock.patch.object(mod.requests, "post", side_effect=AssertionError("HTTP must not be called")):
                parsed, reason = mod.extract_call_with_gemini(
                    "Unparsed weird headline about stocks", "T2", self.by_name, self.by_sym
                )
        self.assertIsNone(parsed)
        self.assertEqual(reason, "gemini_skipped_no_key")

    def test_gemini_promotes_only_high_confidence_valid_universe_symbol(self):
        good_payload = {
            "stock": "HDFC Bank",
            "nse_symbol": "HDFCBANK",
            "brokerage": "MOFSL",
            "raw_rating": "Buy",
            "call_type": "Target Change",
            "target_price_inr": 2150.0,
            "catalyst_type": "Earnings",
            "horizon_fit": "Invest",
            "confidence": "high",
        }
        mock_resp = types.SimpleNamespace(
            raise_for_status=lambda: None,
            json=lambda: {"candidates": [{"content": {"parts": [{"text": json.dumps(good_payload)}]}}]},
        )
        with mock.patch.object(mod.requests, "post", return_value=mock_resp) as post_mock:
            parsed, reason = mod.extract_call_with_gemini(
                "MOFSL sees HDFC Bank delivering strong Q3; TP 2150",
                "T2",
                self.by_name,
                self.by_sym,
                api_key="test-key",
            )
        self.assertEqual(reason, "ok")
        self.assertIsNotNone(parsed)
        self.assertEqual(parsed["symbol"], "HDFCBANK")
        self.assertEqual(parsed["brokerage"], "Motilal Oswal")
        self.assertEqual(parsed["target"], 2150.0)
        self.assertEqual(parsed["extraction_source"], "gemini_fallback")
        # API key passed via header, never query param
        _, kwargs = post_mock.call_args
        self.assertEqual(kwargs["headers"]["x-goog-api-key"], "test-key")
        self.assertNotIn("test-key", post_mock.call_args[0][0])

        # Medium confidence rejected
        low_payload = dict(good_payload, confidence="medium")
        parsed_low, reason_low = mod.validate_gemini_extraction(
            low_payload, "headline", "T2", self.by_name, self.by_sym
        )
        self.assertIsNone(parsed_low)
        self.assertIn("medium", reason_low)

        # Hallucinated symbol outside Universe_Map rejected
        bad_sym_payload = dict(good_payload, nse_symbol="FAKECO", stock="Fake Corp")
        parsed_bad, reason_bad = mod.validate_gemini_extraction(
            bad_sym_payload, "headline", "T2", self.by_name, self.by_sym
        )
        self.assertIsNone(parsed_bad)
        self.assertIn("FAKECO", reason_bad)

    def test_reprocess_review_dry_run_and_unset_key(self):
        review_rows = [
            ["2026-12-24", "Buy Larsen and toubro Finance; target of Rs 370: ICICI Securities", "https://ex/ltf", "Unmatched", "Pending"],
            ["2026-12-24", "Mysterious headline missing everything", "https://ex/unk", "Missing brokerage", "Pending"],
            ["2026-12-24", "Nifty 500 Rebalance (2026-12-24) — Added: FOO", "https://nse", "Index rebalance diff", "Pending"],
        ]
        result = mod.reprocess_review_rows(
            review_rows,
            self.by_name,
            self.by_sym,
            existing_calls=[],
            api_key="",
        )
        self.assertEqual(result["gemini_used"], 0)
        self.assertEqual(len(result["promoted"]), 1)
        self.assertEqual(result["promoted"][0][2], "LTF")
        self.assertEqual(result["promoted"][0][19], "regex")
        self.assertEqual(result["resolved_indices"], [0])
        self.assertEqual(len(result["remaining"]), 2)

    def test_parse_args_reprocess_review_defaults_to_dry_run(self):
        args = mod.parse_args(["--reprocess-review"])
        self.assertTrue(args.reprocess_review)
        self.assertFalse(args.apply)


class TestColumnPreservationAndSafety(unittest.TestCase):
    def test_columns_a_to_o_preserved_and_p_to_t_appended(self):
        parsed = {
            "stock": "Azad Engineering",
            "symbol": "AZAD",
            "brokerage": "MOFSL",
            "bucket": "Buy/Bullish",
            "raw_rating": "Buy",
            "call_type": "Note",
            "target": 2350.0,
            "tier": "T2",
            "horizon": "Both",
            "catalyst": "Rating",
            "note": "Buy Azad Engineering; target of Rs 2,350: Motilal Oswal",
            "extraction_source": "regex",
        }
        row = mod.build_calls_log_row(
            "2026-12-24",
            parsed,
            "https://ex/azad",
            call_date_close=1890.25,
            previous_target=2100.0,
            target_delta_pct=11.9,
            revision_type="Raise",
        )
        self.assertEqual(len(row), 20)
        # Exact A:O indices (0..14)
        self.assertEqual(row[0], "2026-12-24")
        self.assertEqual(row[1], "Azad Engineering")
        self.assertEqual(row[2], "AZAD")
        self.assertEqual(row[3], "Motilal Oswal")
        self.assertEqual(row[4], "Buy/Bullish")
        self.assertEqual(row[5], "Buy")
        self.assertEqual(row[6], "Note")
        self.assertEqual(row[7], 2350.0)
        self.assertEqual(row[8], "")
        self.assertEqual(row[9], "")
        self.assertEqual(row[10], "T2")
        self.assertEqual(row[11], "Both")
        self.assertEqual(row[12], "Rating")
        self.assertEqual(row[13], "Buy Azad Engineering; target of Rs 2,350: Motilal Oswal")
        self.assertEqual(row[14], "https://ex/azad")
        # Append-only P:T indices (15..19)
        self.assertEqual(row[15:], [1890.25, 2100.0, 11.9, "Raise", "regex"])

    def test_extra_headers_only_written_when_blank_and_custom_headers_protected(self):
        ws_blank = FakeWS([BASE_CALLS_HEADER])
        mod.ensure_calls_log_extra_headers(ws_blank, ws_blank.rows[0])
        self.assertEqual(len(ws_blank.update_calls), 1)
        rng, vals, _ = ws_blank.update_calls[0]
        self.assertEqual(rng, "P1:T1")
        self.assertEqual(vals[0], mod.CALLS_LOG_EXTRA_HEADERS)
        self.assertEqual(ws_blank.rows[0][:15], BASE_CALLS_HEADER)

        # Existing custom header in col P must NOT be overwritten
        ws_custom = FakeWS([BASE_CALLS_HEADER + ["MyCustomNotes"]])
        mod.ensure_calls_log_extra_headers(ws_custom, ws_custom.rows[0])
        self.assertEqual(len(ws_custom.update_calls), 0)

    def test_call_date_close_and_googlefinance_formulas_preserved(self):
        ws = FakeWS([
            BASE_CALLS_HEADER + mod.CALLS_LOG_EXTRA_HEADERS,
            ["2026-12-20", "TCS", "TCS", "Citi", "Buy/Bullish", "Buy", "Note", 4500.0, '=IF(C2="", "", IFERROR(GOOGLEFINANCE("NSE:"&C2, "price"), ""))', '=IF(AND(ISNUMBER(H2), ISNUMBER(I2), I2>0), (H2-I2)/I2, "")', "T2", "Both", "Rating", "old", "https://ex/1", 4123.5, "", "", "New", "regex"],
        ])
        sh = FakeSH({"Calls_Log": ws})
        new_row = mod.build_calls_log_row(
            "2026-12-24",
            {"stock": "Infosys", "symbol": "INFY", "brokerage": "Citi", "bucket": "Buy/Bullish", "raw_rating": "Buy", "call_type": "Note", "target": 1900.0, "tier": "T2", "horizon": "Both", "catalyst": "Rating", "note": "+15% upside", "extraction_source": "regex"},
            "https://ex/2",
            call_date_close=1650.0,
            revision_type="New",
        )
        mod.safe_merge_sort_write(
            sh,
            ws,
            expected_existing_count=1,
            new_rows=[new_row],
            min_cols=mod.CALLS_LOG_COLS,
            label="Calls_Log",
            value_render_option="FORMULA",
            post_process=mod._apply_calls_formulas,
            format_cols=mod.CALLS_LOG_BASE_COLS,
        )
        rng, vals, _ = ws.update_calls[0]
        self.assertEqual(rng, "A2:T3")
        # New row on top (2026-12-24): formula in I:J, static close in P, formula-injection escaped in N
        self.assertIn("GOOGLEFINANCE", vals[0][8])
        self.assertIn("ISNUMBER(H2)", vals[0][9])
        self.assertEqual(vals[0][13], "'+15% upside")
        self.assertEqual(vals[0][15], 1650.0)
        # Old row (2026-12-20): static Call_Date_Close 4123.5 preserved, row refs in I:J updated to row 3
        self.assertEqual(vals[1][15], 4123.5)
        self.assertIn("C3", vals[1][8])
        self.assertIn("I3", vals[1][9])
        # Row formatting copyPaste limited strictly to A:O (15 cols)
        dest_end_col = sh.batch_updates[0]["requests"][0]["copyPaste"]["destination"]["endColumnIndex"]
        self.assertEqual(dest_end_col, 15)

    def test_existing_regressions_and_overwrite_guards(self):
        # Malformed target rejected, transition rating correct, truncated re-read safe
        self.assertEqual(mod.parse_target("Buy TCS, target Rs 1200,50"), "")
        self.assertEqual(mod.parse_target("Buy TCS, target Rs 1,25"), "")
        by_name, by_sym = mod.load_universe(FakeWS(make_universe_rows()))
        res = mod.parse_headline("Goldman Sachs downgrades Infosys from Buy to Sell, cuts target to Rs 1,200", "T2", by_name, by_sym)
        self.assertEqual(res[0]["raw_rating"], "Sell")
        self.assertEqual(res[0]["target"], 1200.0)

        ws = FakeWS([BASE_CALLS_HEADER, ["2026-12-20"] + [""] * 14])
        ws.reread_override = [BASE_CALLS_HEADER]
        sh = FakeSH({"Calls_Log": ws})
        mod.safe_merge_sort_write(sh, ws, expected_existing_count=1, new_rows=[["2026-12-24"] + [""] * 19], min_cols=20, label="Calls_Log")
        self.assertEqual(len(ws.update_calls), 0)
        self.assertEqual(len(ws.append_calls), 1)


if __name__ == "__main__":
    unittest.main()
