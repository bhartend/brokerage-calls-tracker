import contextlib
import importlib.util
import io
import json
import os
import sys
import tempfile
import types
import unittest
from datetime import datetime, timedelta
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


class TestHeadersAndGeminiPrefilter(unittest.TestCase):
    def setUp(self):
        self.universe_rows = make_universe_rows()
        self.by_name, self.by_sym = mod.load_universe(FakeWS(self.universe_rows))
        self.now_ist = datetime(2026, 12, 25, 10, 0, tzinfo=mod.IST)

    def test_gemini_prefilter_reason_rules(self):
        # Out-of-range fallback pubDate (date_ok=False with non-empty raw_pub)
        self.assertEqual(
            mod.gemini_prefilter_reason(
                "Some brokerage backs TCS with target Rs 4500",
                date_str="2026-12-25",
                date_ok=False,
                raw_pub="Mon, 01 Jan 2024 00:00:00 GMT",
                now_ist=self.now_ist,
            ),
            "stale_or_bad_pubdate",
        )
        # Valid pubDate older than 45 days
        old_date = (self.now_ist.date() - timedelta(days=46)).strftime("%Y-%m-%d")
        self.assertEqual(
            mod.gemini_prefilter_reason(
                "Brokerage note on TCS target Rs 4500",
                date_str=old_date,
                date_ok=True,
                raw_pub="old",
                now_ist=self.now_ist,
            ),
            "stale_or_bad_pubdate",
        )
        # Recent date (10 days ago) is eligible
        recent_date = (self.now_ist.date() - timedelta(days=10)).strftime("%Y-%m-%d")
        self.assertEqual(
            mod.gemini_prefilter_reason(
                "Brokerage note on TCS target Rs 4500",
                date_str=recent_date,
                date_ok=True,
                raw_pub="recent",
                now_ist=self.now_ist,
            ),
            "",
        )
        # Missing pubDate (empty raw_pub) is not skipped as stale
        self.assertEqual(
            mod.gemini_prefilter_reason(
                "Brokerage note on TCS target Rs 4500",
                date_str="2026-12-25",
                date_ok=False,
                raw_pub="",
                now_ist=self.now_ist,
            ),
            "",
        )
        # Foreign exchange ticker prefixes skipped even with Buy/target cues
        for h in (
            "Morgan Stanley upgrades Microsoft (NASDAQ: MSFT) to Buy, target $500",
            "JPMorgan initiates NYSE: NVDA at Overweight",
            "Barclays cuts target on LSE: SHEL",
        ):
            with self.subTest(headline=h):
                self.assertEqual(
                    mod.gemini_prefilter_reason(h, date_str="2026-12-25", now_ist=self.now_ist),
                    "non_nse_ticker",
                )
        # Corporate filings/notices without call cues skipped
        for h in (
            "ABC Ltd - Disclosure under Regulation 30 - Related Party Transaction (RPT)",
            "Reliance Industries seeks nod for ₹1.45 lakh crore RPTs and new business - scanx.trade",
            "XYZ Industries: Outcome of 32nd AGM and Postal Ballot voting results",
            "Notice of the Board Meeting outcome and closure of trading window",
        ):
            with self.subTest(headline=h):
                self.assertEqual(
                    mod.gemini_prefilter_reason(h, date_str="2026-12-25", now_ist=self.now_ist),
                    "corp_non_call",
                )
        # Corporate word WITH recommendation/target cue stays eligible for Gemini
        self.assertEqual(
            mod.gemini_prefilter_reason(
                "Street sees HDFC Bank Buy after AGM update, target Rs 2,100",
                date_str="2026-12-25",
                now_ist=self.now_ist,
            ),
            "",
        )

    def test_reprocess_review_prefilters_before_gemini(self):
        old_date = (datetime.now(mod.IST).date() - timedelta(days=60)).strftime("%Y-%m-%d")
        today_str = datetime.now(mod.IST).strftime("%Y-%m-%d")
        review_rows = [
            [old_date, "Stale brokerage note on TCS", "https://ex/stale", "Unmatched", "Pending"],
            [today_str, "Goldman initiates NASDAQ: AAPL with Buy", "https://ex/us", "Unmatched", "Pending"],
            [today_str, "XYZ Ltd - Notice of the AGM and RPT filing", "https://ex/rpt", "Missing brokerage", "Pending"],
            [today_str, "Domestic desk bullish on mysterious Indian stock", "https://ex/ok", "Missing brokerage", "Pending"],
        ]
        with mock.patch.object(
            mod,
            "extract_calls_batch_with_gemini",
            side_effect=lambda items, *a, **kw: ({it["id"]: (None, "Gemini: confidence=low") for it in items}, ""),
        ) as gem_mock:
            result = mod.reprocess_review_rows(
                review_rows, self.by_name, self.by_sym, existing_calls=[], api_key="fake-key"
            )
        self.assertEqual(gem_mock.call_count, 1)
        self.assertEqual(len(gem_mock.call_args[0][0]), 1)
        self.assertEqual(gem_mock.call_args[0][0][0]["title"], "Domestic desk bullish on mysterious Indian stock")
        self.assertEqual(result["gemini_used"], 1)
        self.assertEqual(result["skipped_stale"], 1)
        self.assertEqual(result["skipped_non_nse"], 2)

    def test_main_writes_extra_headers_with_zero_new_calls_and_prefilters_gemini(self):
        today_rfc = datetime.now(mod.IST).strftime("%a, %d %b %Y 04:00:00 +0530")
        rss_xml = f"""<?xml version="1.0"?><rss><channel>
          <item><title>Ancient note on Infosys</title><link>https://ex/stale</link><pubDate>Mon, 01 Jan 2024 00:00:00 GMT</pubDate></item>
          <item><title>Citi upgrades NASDAQ: AAPL to Buy, target $260</title><link>https://ex/us</link><pubDate>{today_rfc}</pubDate></item>
          <item><title>ABC Ltd - Disclosure under Regulation 30 RPT and AGM notice</title><link>https://ex/rpt</link><pubDate>{today_rfc}</pubDate></item>
          <item><title>Street desk sees upside on Indian midcap</title><link>https://ex/ok</link><pubDate>{today_rfc}</pubDate></item>
        </channel></rss>"""

        ws_u = FakeWS(self.universe_rows)
        ws_c = FakeWS([list(BASE_CALLS_HEADER)])
        ws_r = FakeWS([["Date", "Headline", "Link", "Reason", "Status"]])
        ws_n = FakeWS([["Date", "Stock", "Channel", "Sentiment", "Headline", "Link"]])
        fake_sh = FakeSH({
            "Calls_Log": ws_c,
            "Review_Queue": ws_r,
            "Noise_Meter": ws_n,
            "Universe_Map": ws_u,
        })

        def _fake_get(url, *a, **kw):
            if "nseindia" in url:
                raise RuntimeError("skip nse")
            body = rss_xml if "3053611.cms" in url else "<rss><channel></channel></rss>"
            return types.SimpleNamespace(content=body.encode("utf-8"), raise_for_status=lambda: None)

        with tempfile.TemporaryDirectory() as td:
            orig_cwd = os.getcwd()
            os.chdir(td)
            buf = io.StringIO()
            try:
                with (
                    mock.patch.dict(os.environ, {"GEMINI_API_KEY": "fake-key"}, clear=False),
                    mock.patch.object(mod, "_open_sheets", return_value=(fake_sh, ws_c, ws_r, ws_n, ws_u)),
                    mock.patch.object(mod.requests, "get", side_effect=_fake_get),
                    mock.patch.object(
                        mod,
                        "extract_calls_batch_with_gemini",
                        side_effect=lambda items, *a, **kw: ({it["id"]: (None, "Gemini: confidence=low") for it in items}, ""),
                    ) as gem_mock,
                    contextlib.redirect_stdout(buf),
                ):
                    mod.main([])
                snap = json.loads(Path("data/latest_calls_snapshot.json").read_text(encoding="utf-8"))
            finally:
                os.chdir(orig_cwd)

        # 0 calls promoted, yet P1:T1 headers were still written cleanly without touching A1:O1
        self.assertEqual(snap["new_calls"], [])
        self.assertEqual(len(ws_c.update_calls), 1)
        self.assertEqual(ws_c.update_calls[0][0], "P1:T1")
        self.assertEqual(ws_c.rows[0][:15], BASE_CALLS_HEADER)
        self.assertEqual(ws_c.rows[0][15:20], mod.CALLS_LOG_EXTRA_HEADERS)

        # Only the 1 eligible recent Indian headline hit Gemini (as a batch of 1)
        self.assertEqual(gem_mock.call_count, 1)
        self.assertEqual(len(gem_mock.call_args[0][0]), 1)
        self.assertEqual(gem_mock.call_args[0][0][0]["title"], "Street desk sees upside on Indian midcap")
        self.assertEqual(snap["gemini_calls_used"], 1)
        self.assertEqual(snap["gemini_promoted"], 0)
        self.assertEqual(snap["date_parse_failures"], 0)
        self.assertEqual(snap["rss_skipped_stale"], 1)
        self.assertEqual(snap["gemini_skipped_stale"], 0)
        self.assertEqual(snap["gemini_skipped_non_nse"], 2)
        review_titles = [r[1] for r in ws_r.rows[1:]]
        self.assertNotIn("Ancient note on Infosys", review_titles)
        self.assertIn(
            "1 Gemini calls (0 promoted, 0 skipped stale, 2 skipped non-NSE/non-call, 0 skipped circuit-open), "
            "1 RSS stale skipped, 0 RSS dup URLs skipped.",
            buf.getvalue(),
        )

    def test_gemini_http_error_logs_sanitized_status_and_snippet_without_key(self):
        secret_key = "AIzaSyFakeSecretKey1234567890abcdef"

        class FakeHTTPError(Exception):
            def __init__(self, response):
                super().__init__("http error")
                self.response = response

        def _make_err_resp(status_code, payload):
            def _raise():
                raise FakeHTTPError(resp)

            resp = types.SimpleNamespace(
                status_code=status_code,
                json=lambda: payload,
                text=json.dumps(payload),
                raise_for_status=_raise,
            )
            return resp

        err_resp = _make_err_resp(
            403,
            {"error": {"status": "PERMISSION_DENIED", "message": f"Invalid key {secret_key} for key=othersecret"}},
        )
        buf = io.StringIO()
        with (
            mock.patch.object(mod.requests, "post", return_value=err_resp) as post_mock,
            contextlib.redirect_stdout(buf),
        ):
            parsed, reason = mod.extract_call_with_gemini(
                "Street desk sees upside on Indian midcap",
                "T2",
                self.by_name,
                self.by_sym,
                api_key=secret_key,
            )
        self.assertIsNone(parsed)
        self.assertEqual(post_mock.call_count, 1)  # 403 must NOT retry fallback model
        self.assertIn("HTTPError 403", reason)
        self.assertIn("PERMISSION_DENIED", reason)
        self.assertNotIn(secret_key, reason)
        self.assertNotIn("othersecret", reason)
        self.assertNotIn(secret_key, buf.getvalue())
        self.assertIn("HTTP 403", buf.getvalue())

    def test_gemini_404_retries_once_with_fallback_model(self):
        secret_key = "test-secret-key-xyz"

        class FakeHTTPError(Exception):
            def __init__(self, response):
                super().__init__("404 not found")
                self.response = response

        def _raise_404():
            raise FakeHTTPError(resp_404)

        resp_404 = types.SimpleNamespace(
            status_code=404,
            json=lambda: {"error": {"status": "NOT_FOUND", "message": "models/gemini-3.5-flash-lite is not found"}},
            text="not found",
            raise_for_status=_raise_404,
        )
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
        resp_ok = types.SimpleNamespace(
            status_code=200,
            raise_for_status=lambda: None,
            json=lambda: {"candidates": [{"content": {"parts": [{"text": json.dumps(good_payload)}]}}]},
        )
        buf = io.StringIO()
        with (
            mock.patch.object(mod.requests, "post", side_effect=[resp_404, resp_ok]) as post_mock,
            contextlib.redirect_stdout(buf),
        ):
            parsed, reason = mod.extract_call_with_gemini(
                "MOFSL bullish on HDFC Bank; TP 2150",
                "T2",
                self.by_name,
                self.by_sym,
                api_key=secret_key,
            )
        self.assertEqual(reason, "ok")
        self.assertIsNotNone(parsed)
        self.assertEqual(parsed["symbol"], "HDFCBANK")
        self.assertEqual(post_mock.call_count, 2)
        self.assertIn(mod.DEFAULT_GEMINI_MODEL, post_mock.call_args_list[0][0][0])
        self.assertIn(mod.FALLBACK_GEMINI_MODEL, post_mock.call_args_list[1][0][0])
        self.assertNotIn(secret_key, buf.getvalue())
        self.assertIn("retrying with gemini-2.5-flash", buf.getvalue())


class TestGeminiCircuitBreakerAndPacing(unittest.TestCase):
    def setUp(self):
        self.universe_rows = make_universe_rows()
        self.by_name, self.by_sym = mod.load_universe(FakeWS(self.universe_rows))

    @staticmethod
    def _make_err_resp(status_code, payload, headers=None):
        class FakeHTTPError(Exception):
            def __init__(self, response):
                super().__init__(f"HTTP {status_code}")
                self.response = response

        def _raise():
            raise FakeHTTPError(resp)

        resp = types.SimpleNamespace(
            status_code=status_code,
            headers=headers or {},
            json=lambda: payload,
            text=json.dumps(payload),
            raise_for_status=_raise,
        )
        return resp

    def test_hard_429_resource_exhausted_fails_fast_without_retry_or_key_leak(self):
        secret_key = "AIzaSyFakeQuotaSecret9876543210abcde"
        sleeps = []
        resp_429 = self._make_err_resp(
            429,
            {
                "error": {
                    "status": "RESOURCE_EXHAUSTED",
                    "message": f"You exceeded your current quota for {secret_key} (key=othersecret).",
                }
            },
        )
        buf = io.StringIO()
        with (
            mock.patch.object(mod.requests, "post", return_value=resp_429) as post_mock,
            contextlib.redirect_stdout(buf),
        ):
            parsed, reason = mod.extract_call_with_gemini(
                "Street desk sees upside on Indian midcap",
                "T2",
                self.by_name,
                self.by_sym,
                api_key=secret_key,
                max_retries=2,
                sleep_fn=sleeps.append,
            )
        self.assertIsNone(parsed)
        self.assertEqual(post_mock.call_count, 1)
        self.assertEqual(sleeps, [])
        self.assertIn("HTTPError 429", reason)
        self.assertIn("RESOURCE_EXHAUSTED", reason)
        self.assertTrue(mod._is_circuit_breaker_error(reason))
        self.assertNotIn(secret_key, reason)
        self.assertNotIn("othersecret", reason)
        self.assertNotIn(secret_key, buf.getvalue())

    def test_reprocess_review_429_circuit_breaker_logs_once_and_skips_rest(self):
        secret_key = "AIzaSyFakeBreakerSecret1234567890abcd"
        today_str = datetime.now(mod.IST).strftime("%Y-%m-%d")
        review_rows = [
            [today_str, f"Unmatched Indian brokerage call #{i}", f"https://ex/{i}", "Missing rating", "Pending"]
            for i in range(1, 5)
        ]
        resp_429 = self._make_err_resp(
            429,
            {
                "error": {
                    "status": "RESOURCE_EXHAUSTED",
                    "message": f"Quota exceeded for {secret_key}",
                }
            },
        )
        sleeps = []
        buf = io.StringIO()
        with (
            mock.patch.object(mod.requests, "post", return_value=resp_429) as post_mock,
            contextlib.redirect_stdout(buf),
        ):
            result = mod.reprocess_review_rows(
                review_rows,
                self.by_name,
                self.by_sym,
                existing_calls=[],
                api_key=secret_key,
                batch_size=1,
                pacing_seconds=0.5,
                sleep_fn=sleeps.append,
            )
        self.assertEqual(post_mock.call_count, 1)
        self.assertEqual(result["gemini_used"], 1)
        self.assertTrue(result["circuit_open"])
        self.assertEqual(result["skipped_circuit_open"], 3)
        self.assertEqual(sleeps, [])
        out = buf.getvalue()
        self.assertEqual(out.count("Gemini HTTP 429"), 1)
        self.assertEqual(out.count("circuit-breaker OPEN"), 1)
        self.assertNotIn(secret_key, out)
        for item in result["remaining"][1:]:
            self.assertIn("circuit_breaker_open", item["reason"])
            self.assertNotIn(secret_key, item["reason"])

    def test_main_429_circuit_breaker_halts_remaining_calls_and_records_snapshot(self):
        secret_key = "AIzaSyFakeMainSecret0000111122223333"
        today_rfc = datetime.now(mod.IST).strftime("%a, %d %b %Y 04:00:00 +0530")
        rss_xml = f"""<?xml version="1.0"?><rss><channel>
          <item><title>Desk note A on midcap stock</title><link>https://ex/a</link><pubDate>{today_rfc}</pubDate></item>
          <item><title>Desk note B on midcap stock</title><link>https://ex/b</link><pubDate>{today_rfc}</pubDate></item>
          <item><title>Desk note C on midcap stock</title><link>https://ex/c</link><pubDate>{today_rfc}</pubDate></item>
        </channel></rss>"""
        ws_u = FakeWS(self.universe_rows)
        ws_c = FakeWS([list(BASE_CALLS_HEADER)])
        ws_r = FakeWS([["Date", "Headline", "Link", "Reason", "Status"]])
        ws_n = FakeWS([["Date", "Stock", "Channel", "Sentiment", "Headline", "Link"]])
        fake_sh = FakeSH({"Calls_Log": ws_c, "Review_Queue": ws_r, "Noise_Meter": ws_n, "Universe_Map": ws_u})

        def _fake_get(url, *a, **kw):
            if "nseindia" in url:
                raise RuntimeError("skip nse")
            body = rss_xml if "3053611.cms" in url else "<rss><channel></channel></rss>"
            return types.SimpleNamespace(content=body.encode("utf-8"), raise_for_status=lambda: None)

        resp_429 = self._make_err_resp(
            429,
            {"error": {"status": "RESOURCE_EXHAUSTED", "message": f"Quota hit {secret_key}"}},
        )

        with tempfile.TemporaryDirectory() as td:
            orig_cwd = os.getcwd()
            os.chdir(td)
            buf = io.StringIO()
            try:
                with (
                    mock.patch.dict(
                        os.environ,
                        {
                            "GEMINI_API_KEY": secret_key,
                            "GEMINI_MIN_CALL_INTERVAL_SECONDS": "0",
                            "GEMINI_BATCH_SIZE": "1",
                        },
                        clear=False,
                    ),
                    mock.patch.object(mod, "_open_sheets", return_value=(fake_sh, ws_c, ws_r, ws_n, ws_u)),
                    mock.patch.object(mod.requests, "get", side_effect=_fake_get),
                    mock.patch.object(mod.requests, "post", return_value=resp_429) as post_mock,
                    contextlib.redirect_stdout(buf),
                ):
                    mod.main([])
                snap = json.loads(Path("data/latest_calls_snapshot.json").read_text(encoding="utf-8"))
            finally:
                os.chdir(orig_cwd)

        self.assertEqual(post_mock.call_count, 1)
        self.assertTrue(snap["gemini_circuit_open"])
        self.assertEqual(snap["gemini_calls_used"], 1)
        self.assertEqual(snap["gemini_skipped_circuit_open"], 2)
        out = buf.getvalue()
        self.assertEqual(out.count("Gemini HTTP 429"), 1)
        self.assertNotIn(secret_key, out)
        self.assertIn("2 skipped circuit-open", out)

    def test_transient_503_retries_with_capped_backoff_and_succeeds(self):
        sleeps = []
        resp_503 = self._make_err_resp(
            503,
            {"error": {"status": "UNAVAILABLE", "message": "High demand, retry later"}},
            headers={"Retry-After": "999"},
        )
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
        resp_ok = types.SimpleNamespace(
            status_code=200,
            raise_for_status=lambda: None,
            json=lambda: {"candidates": [{"content": {"parts": [{"text": json.dumps(good_payload)}]}}]},
        )
        with mock.patch.object(mod.requests, "post", side_effect=[resp_503, resp_ok]) as post_mock:
            parsed, reason = mod.extract_call_with_gemini(
                "MOFSL bullish on HDFC Bank; TP 2150",
                "T2",
                self.by_name,
                self.by_sym,
                api_key="test-key",
                max_retries=2,
                backoff_base=1.0,
                max_backoff=4.0,
                sleep_fn=sleeps.append,
            )
        self.assertEqual(reason, "ok")
        self.assertIsNotNone(parsed)
        self.assertEqual(post_mock.call_count, 2)
        self.assertEqual(sleeps, [4.0])  # Retry-After=999 capped at max_backoff=4.0

    def test_pacing_sleeps_between_sequential_gemini_calls_only(self):
        today_str = datetime.now(mod.IST).strftime("%Y-%m-%d")
        review_rows = [
            [today_str, f"Unmatched Indian call #{i}", f"https://ex/p{i}", "Missing rating", "Pending"]
            for i in range(1, 4)
        ]
        sleeps = []
        with mock.patch.object(
            mod,
            "extract_calls_batch_with_gemini",
            side_effect=lambda items, *a, **kw: ({it["id"]: (None, "Gemini: confidence=low") for it in items}, ""),
        ):
            mod.reprocess_review_rows(
                review_rows,
                self.by_name,
                self.by_sym,
                existing_calls=[],
                api_key="test-key",
                batch_size=1,
                pacing_seconds=0.75,
                sleep_fn=sleeps.append,
            )
        self.assertEqual(sleeps, [0.75, 0.75])  # Only between batch calls (3 calls -> 2 sleeps)


class TestGeminiBatchExtraction(unittest.TestCase):
    def setUp(self):
        self.universe_rows = make_universe_rows()
        self.by_name, self.by_sym = mod.load_universe(FakeWS(self.universe_rows))

    @staticmethod
    def _make_ok_resp(payload):
        return types.SimpleNamespace(
            status_code=200,
            raise_for_status=lambda: None,
            json=lambda: {"candidates": [{"content": {"parts": [{"text": json.dumps(payload)}]}}]},
        )

    @staticmethod
    def _make_err_resp(status_code, payload, headers=None):
        class FakeHTTPError(Exception):
            def __init__(self, response):
                super().__init__(f"HTTP {status_code}")
                self.response = response

        def _raise():
            raise FakeHTTPError(resp)

        resp = types.SimpleNamespace(
            status_code=status_code,
            headers=headers or {},
            json=lambda: payload,
            text=json.dumps(payload),
            raise_for_status=_raise,
        )
        return resp

    @staticmethod
    def _good_item(item_id, stock="HDFC Bank", symbol="HDFCBANK", brokerage="MOFSL", target=2150.0, confidence="high"):
        return {
            "id": item_id,
            "stock": stock,
            "nse_symbol": symbol,
            "brokerage": brokerage,
            "raw_rating": "Buy",
            "call_type": "Target Change",
            "target_price_inr": target,
            "catalyst_type": "Earnings",
            "horizon_fit": "Invest",
            "confidence": confidence,
        }

    def test_batch_size_default_and_invalid_env_fallback(self):
        self.assertEqual(mod.DEFAULT_GEMINI_BATCH_SIZE, 12)
        for bad in ("", "0", "-4", "abc"):
            with mock.patch.dict(os.environ, {"GEMINI_BATCH_SIZE": bad}, clear=False):
                self.assertEqual(mod._env_pos_int("GEMINI_BATCH_SIZE", mod.DEFAULT_GEMINI_BATCH_SIZE), 12)
        with mock.patch.dict(os.environ, {"GEMINI_BATCH_SIZE": "15"}, clear=False):
            self.assertEqual(mod._env_pos_int("GEMINI_BATCH_SIZE", mod.DEFAULT_GEMINI_BATCH_SIZE), 15)

        today_str = datetime.now(mod.IST).strftime("%Y-%m-%d")
        review_rows = [
            [today_str, f"Unmatched Indian brokerage headline #{i}", f"https://ex/{i}", "Missing rating", "Pending"]
            for i in range(26)
        ]
        batch_sizes_seen = []
        sleeps = []

        def _fake_batch(items, *a, **kw):
            batch_sizes_seen.append(len(items))
            return {it["id"]: (None, "Gemini: confidence=low") for it in items}, ""

        with (
            mock.patch.dict(os.environ, {"GEMINI_BATCH_SIZE": ""}, clear=False),
            mock.patch.object(mod, "extract_calls_batch_with_gemini", side_effect=_fake_batch),
        ):
            result = mod.reprocess_review_rows(
                review_rows,
                self.by_name,
                self.by_sym,
                existing_calls=[],
                api_key="test-key",
                pacing_seconds=0.5,
                sleep_fn=sleeps.append,
            )

        self.assertEqual(batch_sizes_seen, [12, 12, 2])
        self.assertEqual(result["gemini_used"], 3)
        self.assertEqual(sleeps, [0.5, 0.5])

    def test_batch_skipped_safely_when_key_unset(self):
        items = [{"id": 0, "title": "Desk note A", "tier": "T2"}]
        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop("GEMINI_API_KEY", None)
            with mock.patch.object(mod.requests, "post", side_effect=AssertionError("HTTP must not be called")):
                results, err = mod.extract_calls_batch_with_gemini(items, self.by_name, self.by_sym)
        self.assertEqual(err, "gemini_skipped_no_key")
        self.assertEqual(results, {0: (None, "gemini_skipped_no_key")})

    def test_json_array_parsing_by_id_handles_out_of_order_string_unknown_bool_and_duplicates(self):
        items = [
            {"id": 10, "title": "Headline 10 HDFC Bank", "tier": "T2"},
            {"id": 20, "title": "Headline 20 Infosys", "tier": "T2"},
            {"id": 30, "title": "Headline 30 TCS", "tier": "T2"},
            {"id": 40, "title": "Headline 40 ICICI Bank", "tier": "T2"},
        ]
        # Out-of-order response with string numeric ID, unknown extra ID, duplicate ID, and boolean ID
        payload = [
            self._good_item("20", stock="Infosys", symbol="INFY", brokerage="Citi", target=1950.0),
            self._good_item(999, stock="TCS", symbol="TCS", brokerage="Citi", target=4200.0),
            self._good_item(10, stock="HDFC Bank", symbol="HDFCBANK", brokerage="MOFSL", target=2150.0),
            self._good_item(30, stock="TCS", symbol="TCS", brokerage="Citi", target=4100.0),
            self._good_item(30, stock="TCS", symbol="TCS", brokerage="Citi", target=4300.0),
            self._good_item(True, stock="ICICI Bank", symbol="ICICIBANK", brokerage="Citi", target=1500.0),
        ]
        with mock.patch.object(mod.requests, "post", return_value=self._make_ok_resp(payload)) as post_mock:
            results, err = mod.extract_calls_batch_with_gemini(
                items, self.by_name, self.by_sym, api_key="batch-secret-key"
            )

        self.assertEqual(err, "")
        self.assertEqual(post_mock.call_count, 1)
        url = post_mock.call_args[0][0]
        kwargs = post_mock.call_args[1]
        self.assertEqual(kwargs["headers"]["x-goog-api-key"], "batch-secret-key")
        self.assertNotIn("batch-secret-key", url)
        self.assertEqual(kwargs["json"]["generationConfig"]["responseSchema"]["type"], "ARRAY")

        self.assertEqual(results[10][0]["symbol"], "HDFCBANK")
        self.assertEqual(results[10][0]["brokerage"], "Motilal Oswal")
        self.assertEqual(results[10][0]["extraction_source"], "gemini_fallback")
        self.assertEqual(results[20][0]["symbol"], "INFY")
        self.assertEqual(results[20][0]["target"], 1950.0)
        self.assertIsNone(results[30][0])
        self.assertIn("duplicate", results[30][1])
        self.assertIsNone(results[40][0])
        self.assertIn("missing item id", results[40][1])
        self.assertNotIn(999, results)

    def test_partial_batch_fallback_preserves_valid_and_regex_calls(self):
        today_str = datetime.now(mod.IST).strftime("%Y-%m-%d")
        review_rows = [
            [today_str, "Goldman Sachs maintains Buy on TCS, target Rs 4,500", "https://ex/regex", "Unmatched", "Pending"],
            [today_str, "Desk bullish on HDFC Bank; TP 2150", "https://ex/good", "Missing brokerage", "Pending"],
            [today_str, "Street lukewarm on Infosys", "https://ex/med", "Missing brokerage", "Pending"],
            [today_str, "Desk likes FakeCorp; TP 900", "https://ex/fake", "Missing brokerage", "Pending"],
            [today_str, "Headline omitted by Gemini", "https://ex/omit", "Missing brokerage", "Pending"],
        ]
        # Only IDs 1, 2, 3 returned; ID 4 omitted
        payload = [
            self._good_item(1, stock="HDFC Bank", symbol="HDFCBANK", brokerage="MOFSL", target=2150.0, confidence="high"),
            self._good_item(2, stock="Infosys", symbol="INFY", brokerage="Citi", target=1800.0, confidence="medium"),
            self._good_item(3, stock="FakeCorp", symbol="FAKECO", brokerage="Citi", target=900.0, confidence="high"),
        ]
        with mock.patch.object(mod.requests, "post", return_value=self._make_ok_resp(payload)) as post_mock:
            result = mod.reprocess_review_rows(
                review_rows,
                self.by_name,
                self.by_sym,
                existing_calls=[],
                api_key="test-key",
                batch_size=12,
                pacing_seconds=0,
            )

        self.assertEqual(post_mock.call_count, 1)
        self.assertEqual(result["gemini_used"], 1)
        promoted_syms = sorted(r[2] for r in result["promoted"])
        self.assertEqual(promoted_syms, ["HDFCBANK", "TCS"])
        sources = {r[2]: r[19] for r in result["promoted"]}
        self.assertEqual(sources["TCS"], "regex")
        self.assertEqual(sources["HDFCBANK"], "gemini_fallback")
        self.assertEqual(result["resolved_indices"], [0, 1])

        rem_by_idx = {item["index"]: item["reason"] for item in result["remaining"]}
        self.assertEqual(sorted(rem_by_idx.keys()), [2, 3, 4])
        self.assertIn("medium", rem_by_idx[2])
        self.assertIn("FAKECO", rem_by_idx[3])
        self.assertIn("missing item id", rem_by_idx[4])

    def test_batch_non_array_json_and_http_500_preserve_regex_calls(self):
        today_str = datetime.now(mod.IST).strftime("%Y-%m-%d")
        review_rows = [
            [today_str, "Goldman Sachs maintains Buy on TCS, target Rs 4,500", "https://ex/regex", "Unmatched", "Pending"],
            [today_str, "Desk note A on midcap", "https://ex/a", "Missing rating", "Pending"],
            [today_str, "Desk note B on midcap", "https://ex/b", "Missing rating", "Pending"],
        ]
        # Non-array JSON object for batch 1, HTTP 500 for batch 2
        resp_obj = self._make_ok_resp({"unexpected": "object"})
        resp_500 = self._make_err_resp(500, {"error": {"status": "INTERNAL", "message": "boom"}})
        with mock.patch.object(mod.requests, "post", side_effect=[resp_obj, resp_500]) as post_mock:
            result = mod.reprocess_review_rows(
                review_rows,
                self.by_name,
                self.by_sym,
                existing_calls=[],
                api_key="test-key",
                batch_size=1,
                pacing_seconds=0,
            )

        self.assertEqual(post_mock.call_count, 2)
        self.assertFalse(result["circuit_open"])
        self.assertEqual(len(result["promoted"]), 1)
        self.assertEqual(result["promoted"][0][2], "TCS")
        self.assertEqual(result["promoted"][0][19], "regex")
        rem_by_idx = {item["index"]: item["reason"] for item in result["remaining"]}
        self.assertIn("non-array batch JSON response", rem_by_idx[1])
        self.assertIn("HTTPError 500", rem_by_idx[2])

    def test_batched_main_429_circuit_breaker_preserves_regex_and_prior_batch_and_prefilters_rpts(self):
        secret_key = "AIzaSyFakeBatchBreakerSecret55556666"
        today_rfc = datetime.now(mod.IST).strftime("%a, %d %b %Y 04:00:00 +0530")
        # 1 regex-matched, 1 RPT filing (filtered), 1 RPT with Buy cue (kept), 1 dup headline (deduped), + 4 more eligible = 6 eligible -> 3 batches of 2
        rss_xml = f"""<?xml version="1.0"?><rss><channel>
          <item><title>Goldman Sachs maintains Buy on TCS, target Rs 4,500</title><link>https://ex/tcs</link><pubDate>{today_rfc}</pubDate></item>
          <item><title>ABC Ltd - Approval of ₹500 cr RPTs and AGM notice</title><link>https://ex/rpt-skip</link><pubDate>{today_rfc}</pubDate></item>
          <item><title>Street desk sees HDFC Bank Buy post RPT clarity, TP 2150</title><link>https://ex/b1-a</link><pubDate>{today_rfc}</pubDate></item>
          <item><title>Desk note 1 on Indian midcap</title><link>https://ex/b1-b</link><pubDate>{today_rfc}</pubDate></item>
          <item><title>Desk note 1 on Indian midcap</title><link>https://ex/b1-b-dup</link><pubDate>{today_rfc}</pubDate></item>
          <item><title>Desk note 2 on Indian midcap</title><link>https://ex/b2-a</link><pubDate>{today_rfc}</pubDate></item>
          <item><title>Desk note 3 on Indian midcap</title><link>https://ex/b2-b</link><pubDate>{today_rfc}</pubDate></item>
          <item><title>Desk note 4 on Indian midcap</title><link>https://ex/b3-a</link><pubDate>{today_rfc}</pubDate></item>
          <item><title>Desk note 5 on Indian midcap</title><link>https://ex/b3-b</link><pubDate>{today_rfc}</pubDate></item>
        </channel></rss>"""

        ws_u = FakeWS(self.universe_rows)
        ws_c = FakeWS([list(BASE_CALLS_HEADER)])
        ws_r = FakeWS([["Date", "Headline", "Link", "Reason", "Status"]])
        ws_n = FakeWS([["Date", "Stock", "Channel", "Sentiment", "Headline", "Link"]])
        fake_sh = FakeSH({"Calls_Log": ws_c, "Review_Queue": ws_r, "Noise_Meter": ws_n, "Universe_Map": ws_u})

        def _fake_get(url, *a, **kw):
            if "nseindia" in url or "yahoo" in url:
                raise RuntimeError("skip external")
            body = rss_xml if "3053611.cms" in url else "<rss><channel></channel></rss>"
            return types.SimpleNamespace(content=body.encode("utf-8"), raise_for_status=lambda: None)

        batch1_resp = self._make_ok_resp([
            self._good_item(0, stock="HDFC Bank", symbol="HDFCBANK", brokerage="MOFSL", target=2150.0, confidence="high"),
            self._good_item(1, stock="Infosys", symbol="INFY", brokerage="Citi", target=1800.0, confidence="low"),
        ])
        batch2_429 = self._make_err_resp(
            429,
            {"error": {"status": "RESOURCE_EXHAUSTED", "message": f"Quota exhausted for {secret_key}"}},
        )

        with tempfile.TemporaryDirectory() as td:
            orig_cwd = os.getcwd()
            os.chdir(td)
            buf = io.StringIO()
            try:
                with (
                    mock.patch.dict(
                        os.environ,
                        {
                            "GEMINI_API_KEY": secret_key,
                            "GEMINI_MIN_CALL_INTERVAL_SECONDS": "0",
                            "GEMINI_BATCH_SIZE": "2",
                        },
                        clear=False,
                    ),
                    mock.patch.object(mod, "_open_sheets", return_value=(fake_sh, ws_c, ws_r, ws_n, ws_u)),
                    mock.patch.object(mod.requests, "get", side_effect=_fake_get),
                    mock.patch.object(mod.requests, "post", side_effect=[batch1_resp, batch2_429]) as post_mock,
                    contextlib.redirect_stdout(buf),
                ):
                    mod.main([])
                snap = json.loads(Path("data/latest_calls_snapshot.json").read_text(encoding="utf-8"))
            finally:
                os.chdir(orig_cwd)

        # Batch 1 succeeded, Batch 2 hit 429, Batch 3 (2 items) skipped by circuit-breaker
        self.assertEqual(post_mock.call_count, 2)
        self.assertTrue(snap["gemini_circuit_open"])
        self.assertEqual(snap["gemini_calls_used"], 2)
        self.assertEqual(snap["gemini_promoted"], 1)
        self.assertEqual(snap["gemini_skipped_non_nse"], 1)
        self.assertEqual(snap["gemini_skipped_circuit_open"], 2)

        # Both regex TCS call AND batch-1 Gemini HDFCBANK call preserved
        saved_syms = sorted(r[2] for r in snap["new_calls"])
        self.assertEqual(saved_syms, ["HDFCBANK", "TCS"])
        saved_sources = {r[2]: r[19] for r in snap["new_calls"]}
        self.assertEqual(saved_sources["TCS"], "regex")
        self.assertEqual(saved_sources["HDFCBANK"], "gemini_fallback")

        # RPT headline without call cue never reached Gemini prompt; duplicate headline sent only once
        sent_prompts = [call[1]["json"]["contents"][0]["parts"][0]["text"] for call in post_mock.call_args_list]
        for p in sent_prompts:
            self.assertNotIn("Approval of ₹500 cr RPTs", p)
        self.assertEqual(sum(p.count("Desk note 1 on Indian midcap") for p in sent_prompts), 1)
        self.assertIn("post RPT clarity", sent_prompts[0])

        # Sanitized logs, no secret leak
        out = buf.getvalue()
        self.assertEqual(out.count("Gemini HTTP 429"), 1)
        self.assertEqual(out.count("circuit-breaker OPEN"), 1)
        self.assertNotIn(secret_key, out)
        for row in ws_r.rows[1:]:
            self.assertNotIn(secret_key, " ".join(str(c) for c in row))

    def test_batch_transient_503_retries_with_capped_backoff(self):
        sleeps = []
        resp_503 = self._make_err_resp(
            503,
            {"error": {"status": "UNAVAILABLE", "message": "Overloaded"}},
            headers={"Retry-After": "120"},
        )
        resp_ok = self._make_ok_resp([
            self._good_item(0, stock="HDFC Bank", symbol="HDFCBANK", brokerage="MOFSL", target=2150.0, confidence="high"),
        ])
        with mock.patch.object(mod.requests, "post", side_effect=[resp_503, resp_ok]) as post_mock:
            results, err = mod.extract_calls_batch_with_gemini(
                [{"id": 0, "title": "MOFSL bullish on HDFC Bank; TP 2150", "tier": "T2"}],
                self.by_name,
                self.by_sym,
                api_key="test-key",
                max_retries=2,
                backoff_base=1.0,
                max_backoff=5.0,
                sleep_fn=sleeps.append,
            )
        self.assertEqual(err, "")
        self.assertEqual(results[0][0]["symbol"], "HDFCBANK")
        self.assertEqual(post_mock.call_count, 2)
        self.assertEqual(sleeps, [5.0])


class TestExpandedRSSFeedsHeadersAndDedup(unittest.TestCase):
    def setUp(self):
        self.universe_rows = make_universe_rows()
        self.by_name, self.by_sym = mod.load_universe(FakeWS(self.universe_rows))
        self.now_ist = datetime(2026, 12, 25, 10, 0, tzinfo=mod.IST)

    def test_feeds_list_sanity_and_blocked_feeds_excluded(self):
        names = [name for name, _, _ in mod.FEEDS]
        tiers = [tier for _, tier, _ in mod.FEEDS]
        urls = [url for _, _, url in mod.FEEDS]

        self.assertEqual(len(mod.FEEDS), 11)
        self.assertEqual(len(names), len(set(names)))
        self.assertEqual(len(urls), len(set(urls)))
        self.assertTrue(all(t == "T2" for t in tiers))
        self.assertTrue(all(u.startswith("https://") for u in urls))

        expected_urls = {
            "ET Markets Recos": "https://economictimes.indiatimes.com/markets/stocks/recos/rssfeeds/3053611.cms",
            "ET Results": "https://economictimes.indiatimes.com/markets/stocks/earnings/rssfeeds/2146843.cms",
            "Business Standard Markets": "https://www.business-standard.com/rss/markets-106.rss",
            "Business Standard Companies": "https://www.business-standard.com/rss/companies-101.rss",
            "CNBC-TV18 Market": "https://www.cnbctv18.com/commonfeeds/v1/cne/rss/market.xml",
            "CNBC-TV18 Business": "https://www.cnbctv18.com/commonfeeds/v1/cne/rss/business.xml",
            "Hindu BusinessLine Markets": "https://www.thehindubusinessline.com/markets/feeder/default.rss",
            "Hindu BusinessLine Companies": "https://www.thehindubusinessline.com/companies/feeder/default.rss",
        }
        feed_map = {name: url for name, _, url in mod.FEEDS}
        for name, expected_url in expected_urls.items():
            with self.subTest(feed=name):
                self.assertEqual(feed_map.get(name), expected_url)

        blocked_tokens = (
            "moneycontrol",
            "financialexpress",
            "ndtvprofit",
            "bloombergquint",
            "zeebiz",
            "quarterly-results",
        )
        for name, _, url in mod.FEEDS:
            low = f"{name} {url}".lower()
            for tok in blocked_tokens:
                self.assertNotIn(tok, low)

    def test_rss_request_headers_use_browser_user_agent_and_accept(self):
        ua = mod.RSS_REQUEST_HEADERS["User-Agent"]
        accept = mod.RSS_REQUEST_HEADERS["Accept"]
        self.assertIn("Mozilla/5.0", ua)
        self.assertIn("Chrome/", ua)
        self.assertNotIn("EquityTrackerBot", ua)
        self.assertIn("application/rss+xml", accept)
        self.assertIn("application/xml", accept)

    def test_normalize_url_and_existing_links_dedup(self):
        u1 = "HTTPS://www.Business-Standard.com/article/tcs-123/?utm_source=rss&utm_medium=feed&id=42#top"
        u2 = "https://www.business-standard.com/article/tcs-123?id=42&fbclid=abc&gclid=xyz"
        self.assertEqual(mod.normalize_url(u1), mod.normalize_url(u2))
        self.assertEqual(
            mod.normalize_url(u1),
            "https://www.business-standard.com/article/tcs-123?id=42",
        )
        self.assertEqual(mod.normalize_url(""), "")
        self.assertEqual(
            mod.normalize_url("https://example.com/path/"),
            "https://example.com/path",
        )

        existing_calls = [
            ["2026-12-20", "TCS", "TCS", "Citi", "Buy/Bullish", "Buy", "Note", 4500.0, "", "", "T2", "Both", "Rating", "old", u1]
        ]
        _, _, _, existing_links, _, _ = mod._build_dedup_state(existing_calls, self.by_name, self.by_sym)
        self.assertIn(mod.normalize_url(u2), existing_links)

    def test_is_rss_item_fresh_strict_ist_filtering(self):
        self.assertTrue(mod.is_rss_item_fresh("2026-12-25", date_ok=True, now_ist=self.now_ist))
        self.assertTrue(mod.is_rss_item_fresh("2026-12-18", date_ok=True, now_ist=self.now_ist))  # exactly 7 days old
        self.assertTrue(mod.is_rss_item_fresh("2026-12-26", date_ok=True, now_ist=self.now_ist))  # +1 day tolerance
        self.assertFalse(mod.is_rss_item_fresh("2026-12-17", date_ok=True, now_ist=self.now_ist))  # 8 days old
        self.assertFalse(mod.is_rss_item_fresh("2026-12-27", date_ok=True, now_ist=self.now_ist))  # 2 days future
        self.assertFalse(mod.is_rss_item_fresh("2026-12-25", date_ok=False, now_ist=self.now_ist))  # missing/unparseable

        # Late UTC timestamp (2026-12-24 20:00 UTC = 2026-12-25 01:30 IST) parses to today IST
        d_ist, ok = mod.parse_pub_date("Thu, 24 Dec 2026 20:00:00 +0000", now_ist=self.now_ist)
        self.assertTrue(ok)
        self.assertEqual(d_ist, "2026-12-25")
        self.assertTrue(mod.is_rss_item_fresh(d_ist, date_ok=ok, now_ist=self.now_ist))

        # Out-of-range valid dates (>365d old and far future) keep actual IST date instead of falling back to today
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            d_old, ok_old = mod.parse_pub_date("Mon, 01 Jan 2024 00:00:00 GMT", now_ist=self.now_ist)
            d_future, ok_future = mod.parse_pub_date("Thu, 01 Jan 2099 00:00:00 GMT", now_ist=self.now_ist)
        self.assertEqual((d_old, ok_old), ("2024-01-01", True))
        self.assertEqual((d_future, ok_future), ("2099-01-01", True))
        self.assertFalse(mod.is_rss_item_fresh(d_old, date_ok=ok_old, now_ist=self.now_ist))
        self.assertFalse(mod.is_rss_item_fresh(d_future, date_ok=ok_future, now_ist=self.now_ist))
        self.assertNotIn("falling back to", buf.getvalue())

    def test_main_sends_browser_headers_filters_stale_ist_and_dedups_urls_across_feeds(self):
        now_ist = datetime.now(mod.IST)
        today_rfc = now_ist.strftime("%a, %d %b %Y 04:00:00 +0530")
        old_rfc = (now_ist - timedelta(days=10)).strftime("%a, %d %b %Y 04:00:00 +0530")
        ancient_rfc = "Mon, 01 Jan 2024 00:00:00 GMT"
        shared_url_a = "https://www.business-standard.com/markets/tcs-call-101/?utm_source=rss&id=7"
        shared_url_b = "https://www.business-standard.com/markets/tcs-call-101?id=7&utm_campaign=daily&fbclid=123#frag"

        bs_xml = f"""<?xml version="1.0"?><rss><channel>
          <item><title>Goldman Sachs maintains Buy on TCS, target Rs 4,500</title><link>{shared_url_a.replace('&', '&amp;')}</link><pubDate>{today_rfc}</pubDate></item>
          <item><title>Goldman Sachs maintains Buy on Infosys, target Rs 1,900</title><link>https://www.business-standard.com/markets/old-infy</link><pubDate>{old_rfc}</pubDate></item>
          <item><title>Goldman Sachs maintains Buy on HDFC Bank, target Rs 2,100</title><link>https://www.business-standard.com/markets/ancient-hdfc</link><pubDate>{ancient_rfc}</pubDate></item>
          <item><title>Desk note missing pubdate</title><link>https://www.business-standard.com/markets/nodate</link></item>
          <item><title>Desk note bad pubdate</title><link>https://www.business-standard.com/markets/baddate</link><pubDate>not-a-date</pubDate></item>
        </channel></rss>"""
        cnbc_xml = f"""<?xml version="1.0"?><rss><channel>
          <item><title>Goldman Sachs maintains Buy on TCS, target Rs 4,500</title><link>{shared_url_b.replace('&', '&amp;')}</link><pubDate>{today_rfc}</pubDate></item>
        </channel></rss>"""

        ws_u = FakeWS(self.universe_rows)
        ws_c = FakeWS([list(BASE_CALLS_HEADER)])
        ws_r = FakeWS([["Date", "Headline", "Link", "Reason", "Status"]])
        ws_n = FakeWS([["Date", "Stock", "Channel", "Sentiment", "Headline", "Link"]])
        fake_sh = FakeSH({"Calls_Log": ws_c, "Review_Queue": ws_r, "Noise_Meter": ws_n, "Universe_Map": ws_u})

        seen_headers = []

        def _fake_get(url, *a, **kw):
            if "nseindia" in url or "yahoo" in url:
                raise RuntimeError("skip external")
            seen_headers.append((url, kw.get("headers")))
            if "business-standard.com/rss/markets-106.rss" in url:
                body = bs_xml
            elif "cnbctv18.com/commonfeeds/v1/cne/rss/market.xml" in url:
                body = cnbc_xml
            else:
                body = "<rss><channel></channel></rss>"
            return types.SimpleNamespace(content=body.encode("utf-8"), raise_for_status=lambda: None)

        with tempfile.TemporaryDirectory() as td:
            orig_cwd = os.getcwd()
            os.chdir(td)
            buf = io.StringIO()
            try:
                with (
                    mock.patch.dict(os.environ, {"GEMINI_API_KEY": ""}, clear=False),
                    mock.patch.object(mod, "_open_sheets", return_value=(fake_sh, ws_c, ws_r, ws_n, ws_u)),
                    mock.patch.object(mod.requests, "get", side_effect=_fake_get),
                    contextlib.redirect_stdout(buf),
                ):
                    mod.main([])
                snap = json.loads(Path("data/latest_calls_snapshot.json").read_text(encoding="utf-8"))
            finally:
                os.chdir(orig_cwd)

        self.assertEqual(snap["feeds_succeeded"], len(mod.FEEDS))
        self.assertEqual(len(seen_headers), len(mod.FEEDS))
        for url, hdrs in seen_headers:
            with self.subTest(url=url):
                self.assertEqual(hdrs, mod.RSS_REQUEST_HEADERS)

        # Only the fresh TCS call kept; 10d old INFY, 2024 HDFC, missing pubDate, and bad pubDate all skipped as stale.
        # Only missing + unparseable pubDate count as date_parse_failures (2, not 3).
        self.assertEqual([r[2] for r in snap["new_calls"]], ["TCS"])
        self.assertEqual(snap["date_parse_failures"], 2)
        self.assertEqual(snap["rss_skipped_stale"], 4)
        self.assertEqual(snap["rss_skipped_dup_url"], 1)
        self.assertEqual(len(ws_r.rows), 1)  # no stale/bad-date items leaked into Review_Queue
        self.assertIn("4 RSS stale skipped, 1 RSS dup URLs skipped.", buf.getvalue())

    def test_default_gemini_model_selection_and_env_override(self):
        self.assertEqual(mod.DEFAULT_GEMINI_MODEL, "gemini-3.5-flash-lite")
        self.assertEqual(mod.FALLBACK_GEMINI_MODEL, "gemini-2.5-flash")

        resp_ok = types.SimpleNamespace(
            status_code=200,
            raise_for_status=lambda: None,
            json=lambda: {"candidates": [{"content": {"parts": [{"text": json.dumps([])}]}}]},
        )
        items = [{"id": 0, "title": "Desk note A", "tier": "T2"}]

        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop("GEMINI_MODEL", None)
            with mock.patch.object(mod.requests, "post", return_value=resp_ok) as post_mock:
                mod.extract_calls_batch_with_gemini(items, self.by_name, self.by_sym, api_key="test-key")
        self.assertIn("models/gemini-3.5-flash-lite:generateContent", post_mock.call_args[0][0])

        with mock.patch.dict(os.environ, {"GEMINI_MODEL": "gemini-custom-override"}, clear=False):
            with mock.patch.object(mod.requests, "post", return_value=resp_ok) as post_mock:
                mod.extract_calls_batch_with_gemini(items, self.by_name, self.by_sym, api_key="test-key")
        self.assertIn("models/gemini-custom-override:generateContent", post_mock.call_args[0][0])


if __name__ == "__main__":
    unittest.main()
