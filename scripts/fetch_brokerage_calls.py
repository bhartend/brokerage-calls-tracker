import csv
import html
import io
import json
import os
import re
import xml.etree.ElementTree as ET
from datetime import datetime, timezone, timedelta
from email.utils import parsedate_to_datetime
from urllib.parse import quote_plus

import gspread
import requests
from google.oauth2.service_account import Credentials

IST = timezone(timedelta(hours=5, minutes=30))
NIFTY500_CSV_URL = "https://archives.nseindia.com/content/indices/ind_nifty500list.csv"

FEEDS = [
    ("ET Markets Recos", "T2", "https://economictimes.indiatimes.com/markets/stocks/recos/rssfeeds/3053611.cms"),
    (
        "Google News Ratings",
        "T2",
        "https://news.google.com/rss/search?q="
        + quote_plus('("maintains buy" OR "maintains sell" OR "outperform" OR "underweight" OR "overweight" OR "downgrade" OR "upgrade") "target price" NSE when:7d')
        + "&hl=en-IN&gl=IN&ceid=IN:en",
    ),
    (
        "Google News Global Brokerages",
        "T2",
        "https://news.google.com/rss/search?q="
        + quote_plus('("Goldman Sachs" OR "Morgan Stanley" OR "Citi" OR "JPMorgan" OR "Macquarie" OR "CLSA" OR "Jefferies" OR "HSBC" OR "Nomura" OR "UBS" OR "BofA") ("target" OR "buy" OR "sell" OR "hold") India stock when:7d')
        + "&hl=en-IN&gl=IN&ceid=IN:en",
    ),
    (
        "Google News Domestic Brokerages",
        "T2",
        "https://news.google.com/rss/search?q="
        + quote_plus('("Motilal Oswal" OR "Nuvama" OR "ICICI Securities" OR "HDFC Securities" OR "Emkay" OR "Elara Capital" OR "Axis Direct" OR "Kotak Institutional" OR "Anand Rathi") ("buy" OR "sell" OR "target") when:7d')
        + "&hl=en-IN&gl=IN&ceid=IN:en",
    ),
]

# Canonical brokerage name -> regex pattern to match in headline
BROKERAGE_ALLOWLIST = [
    ("Goldman Sachs", r"\bgoldman\s+sachs\b|\bgoldman\b"),
    ("Morgan Stanley", r"\bmorgan\s+stanley\b"),
    ("Citi", r"\bciti\b|\bcitigroup\b"),
    ("JPMorgan", r"\bjp\s*morgan\b|\bjpm\b"),
    ("Macquarie", r"\bmacquarie\b"),
    ("CLSA", r"\bclsa\b"),
    ("Jefferies", r"\bjefferies\b"),
    ("HSBC", r"\bhsbc\b"),
    ("Nomura", r"\bnomura\b"),
    ("UBS", r"\bubs\b"),
    ("BofA Securities", r"\bbofa\b|\bbank\s+of\s+america\b"),
    ("Bernstein", r"\bbernstein\b"),
    ("Motilal Oswal", r"\bmotilal\s+oswal\b|\bmofsl\b"),
    ("Nuvama", r"\bnuvama\b"),
    ("ICICI Securities", r"\bicici\s+securities\b|\bi-?sec\b"),
    ("HDFC Securities", r"\bhdfc\s+securities\b"),
    ("Kotak Institutional", r"\bkotak\s+institutional\b|\bkotak\s+securities\b"),
    ("Emkay Global", r"\bemkay(?:\s+global)?\b"),
    ("Elara Capital", r"\belara(?:\s+capital)?\b"),
    ("Axis Direct", r"\baxis\s+direct\b|\baxis\s+securities\b"),
    ("BOB Capital Markets", r"\bbob\s+capital\b|\bbobcaps\b"),
    ("Anand Rathi", r"\banand\s+rathi\b"),
    ("JM Financial", r"\bjm\s+financial\b"),
    ("Prabhudas Lilladher", r"\bprabhudas\s+lilladher\b|\bpl\s+capital\b"),
    ("Sharekhan", r"\bsharekhan\b"),
    ("Nirmal Bang", r"\bnirmal\s+bang\b"),
    ("Systematix", r"\bsystematix\b"),
    ("Antique Stock Broking", r"\bantique\b"),
    ("Centrum", r"\bcentrum\b"),
    ("Geojit", r"\bgeojit\b"),
]

# Business-channel & media outlets routed to Noise_Meter
NOISE_CHANNELS = [
    ("Zee Business", r"\bzee\s+business\b"),
    ("CNBC Awaaz", r"\bcnbc\s+awaaz\b"),
    ("CNBC-TV18", r"\bcnbc[- ]?tv18\b"),
    ("ET Now Swadesh", r"\bet\s+now\s+swadesh\b"),
    ("ET Now", r"\bet\s+now\b"),
    ("NDTV Profit", r"\bndtv\s+profit\b"),
    ("Biz Tak", r"\bbiz\s+tak\b"),
    ("Livemint", r"\blivemint\b|\bmint\b"),
    ("Business Standard", r"\bbusiness\s+standard\b"),
    ("Economic Times", r"\beconomic\s+times\b|\betmarkets\b"),
    ("Moneycontrol", r"\bmoneycontrol\b"),
    ("Business Today", r"\bbusiness\s+today\b"),
    ("Financial Express", r"\bfinancial\s+express\b"),
]

BULLISH_RE = re.compile(
    r"\b(buy|bullish|rally|zoom|jump|surge|soar|upside|upgrade|outperform|overweight|top\s+pick|accumulate|record\s+high|multibagger)\b",
    re.I,
)
BEARISH_RE = re.compile(
    r"\b(sell|bearish|fall|drop|plunge|slip|downside|downgrade|underperform|underweight|reduce|weak|stress|loss|cut)\b",
    re.I,
)

EXCLUDE_RE = re.compile(
    r"\b(fpi|fii|dii|foreign portfolio|foreign institutional|domestic institutional|"
    r"nifty\s*50?\s*closes?|sensex\s*closes?|opening bell|closing bell|market wrap|"
    r"stocks to buy for \d{4}|top \d+ stocks|multibagger|commodity bets?)\b",
    re.I,
)

RATING_RE = re.compile(
    r"\b(High Conviction Outperform|Strong Buy|Buy|Accumulate|Outperform|Overweight|Add|"
    r"Equal[- ]?weight|Hold|Neutral|Market Perform|Reduce|Sell|Underperform|Underweight)\b",
    re.I,
)

TARGET_RE = re.compile(r"(?:Rs\.?|₹)\s*([\d,]+(?:\.\d+)?)", re.I)

PUBLISHER_SUFFIX_RE = re.compile(
    r"\s*(?:-|\||—)\s*(?:Livemint|Mint|Moneycontrol|Economic Times|ETMarkets|ET|"
    r"Business Standard|CNBC[- ]?TV18|CNBC Awaaz|ET Now Swadesh|ET Now|NDTV Profit|"
    r"Financial Express|Business Today|Business Upturn|Reuters|Bloomberg|Zee Business|"
    r"Biz Tak|Goodreturns|Upstox|Groww|Invezz|Investment Guru India|TechnoSports Media Group)\s*$",
    re.I,
)

JUNK_STOCK_RE = re.compile(
    r"(?:\b(?:after|rally|which|exchange|stocks?|share\s*price|market|sensex|nifty|"
    r"upside|downside|month|week|year|here|why|experts?|decode|under|above|below|today|"
    r"tomorrow|monday|tuesday|wednesday|thursday|friday|saturday|sunday|target|rs|inr|"
    r"short[- ]?term|long[- ]?term|dips?|likes?|picks?|bets?|value|that|these|those|"
    r"gold|silver|copper|crude|commodity|for|with|from|into|over)\b|₹|\b20\d{2}\b)",
    re.I,
)

ALIASES = {
    "sbi": "SBIN",
    "hul": "HINDUNILVR",
    "tcs": "TCS",
    "l&t": "LT",
    "l&t finance": "LTF",
    "lt finance": "LTF",
    "m&m": "M&M",
    "bpcl": "BPCL",
    "hpcl": "HINDPETRO",
    "ioc": "IOC",
    "ril": "RELIANCE",
    "reliance": "RELIANCE",
    "sun pharma": "SUNPHARMA",
    "sun pharmaceutical": "SUNPHARMA",
    "cg power": "CGPOWER",
    "icici pru life": "ICICIPRULI",
    "icici prudential life": "ICICIPRULI",
    "alkem labs": "ALKEM",
    "zen technologies": "ZENTEC",
    "indegene": "INDGN",
    "ultratech": "ULTRACEMCO",
    "ultratech cement": "ULTRACEMCO",
    "ultratech cements": "ULTRACEMCO",
    "kotak bank": "KOTAKBANK",
    "hdfc bank": "HDFCBANK",
    "icici bank": "ICICIBANK",
    "yes bank": "YESBANK",
    "bank of baroda": "BANKBARODA",
    "bob": "BANKBARODA",
    "indigo": "INDIGO",
    "dixon": "DIXON",
    "bajaj finance": "BAJFINANCE",
    "hindustan zinc": "HINDZINC",
    "page industries": "PAGEIND",
    "tata consumer": "TATACONSUM",
    "tata elxsi": "TATAELXSI",
    "castrol india": "CASTROLIND",
    "devyani international": "DEVYANI",
    "hyundai motor": "HYUNDAI",
    "chalet hotels": "CHALET",
    "bharat forge": "BHARATFORG",
    "hdfc amc": "HDFCAMC",
    "manappuram finance": "MANAPPURAM",
    "indusind bank": "INDUSINDBK",
    "nestle": "NESTLEIND",
    "bse": "BSE",
    "r r kabel": "RRKABEL",
    "rr kabel": "RRKABEL",
    "shaily engineering": "SHAILY",
    "unimech aerospace": "UNIMECH",
}


def norm_name(s: str) -> str:
    s = re.sub(r"\b(limited|ltd|india|industries|industry|corp|corporation|co|the)\b\.?", " ", (s or "").lower())
    return re.sub(r"\s+", " ", re.sub(r"[^a-z0-9\s]", " ", s)).strip()


def inherit_row_formatting(sh, ws, last_row: int, last_col_idx: int):
    """Copies cell formatting & dropdown validation from Row 2 to all rows (never touches column widths/row heights)."""
    if last_row <= 2:
        return
    sh.batch_update({
        "requests": [
            {
                "copyPaste": {
                    "source": {
                        "sheetId": ws.id,
                        "startRowIndex": 1,
                        "endRowIndex": 2,
                        "startColumnIndex": 0,
                        "endColumnIndex": last_col_idx,
                    },
                    "destination": {
                        "sheetId": ws.id,
                        "startRowIndex": 2,
                        "endRowIndex": last_row,
                        "startColumnIndex": 0,
                        "endColumnIndex": last_col_idx,
                    },
                    "pasteType": "PASTE_FORMAT",
                }
            },
            {
                "copyPaste": {
                    "source": {
                        "sheetId": ws.id,
                        "startRowIndex": 1,
                        "endRowIndex": 2,
                        "startColumnIndex": 0,
                        "endColumnIndex": last_col_idx,
                    },
                    "destination": {
                        "sheetId": ws.id,
                        "startRowIndex": 2,
                        "endRowIndex": last_row,
                        "startColumnIndex": 0,
                        "endColumnIndex": last_col_idx,
                    },
                    "pasteType": "PASTE_DATA_VALIDATION",
                }
            },
        ]
    })


def sync_nifty500_universe(sh, ws_universe, review_headlines: set, new_reviews: list):
    """
    Fetches official NSE Nifty 500 CSV, diffs against Universe_Map by ISIN Code
    (catching additions, removals, and renames), updates Universe_Map if changed,
    and queues a concise rebalance alert in Review_Queue.
    """
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
        "Accept": "text/csv,*/*;q=0.8",
    }
    try:
        resp = requests.get(NIFTY500_CSV_URL, headers=headers, timeout=20)
        resp.raise_for_status()
        parsed_rows = [r for r in csv.reader(io.StringIO(resp.text)) if len(r) >= 5]
        if len(parsed_rows) < 400:
            print(f"Universe sync skipped: unexpected row count ({len(parsed_rows)}).")
            return

        new_header = [c.strip() for c in parsed_rows[0][:5]]
        new_body = [[c.strip() for c in r[:5]] for r in parsed_rows[1:] if r[2].strip() and r[4].strip()]

        existing_all = ws_universe.get_all_values()
        existing_body = [r[:5] for r in existing_all[1:] if len(r) >= 5 and r[4].strip()]

        old_by_isin = {r[4].strip().upper(): (r[0].strip(), r[2].strip().upper()) for r in existing_body}
        new_by_isin = {r[4].strip().upper(): (r[0].strip(), r[2].strip().upper()) for r in new_body}

        added = [new_by_isin[i][1] for i in sorted(set(new_by_isin) - set(old_by_isin))]
        removed = [old_by_isin[i][1] for i in sorted(set(old_by_isin) - set(new_by_isin))]
        renamed = []
        for isin in sorted(set(old_by_isin) & set(new_by_isin)):
            old_name, old_sym = old_by_isin[isin]
            new_name, new_sym = new_by_isin[isin]
            if old_sym != new_sym or old_name != new_name:
                renamed.append(f"{old_sym}->{new_sym}" if old_sym != new_sym else f"{new_sym} (name: {old_name} -> {new_name})")

        if not existing_body or added or removed or renamed:
            last_row = len(new_body) + 1
            ws_universe.update(f"A1:E{last_row}", [new_header] + new_body, value_input_option="USER_ENTERED")
            if len(existing_all) > last_row:
                ws_universe.batch_clear([f"A{last_row + 1}:E{len(existing_all)}"])
            inherit_row_formatting(sh, ws_universe, last_row, 5)
            print(f"Universe_Map updated ({len(new_body)} stocks): +{len(added)} / -{len(removed)} / ~{len(renamed)}.")

            today_str = datetime.now(IST).strftime("%Y-%m-%d")
            parts = []
            if added:
                parts.append(f"Added: {', '.join(added[:15])}{'...' if len(added) > 15 else ''}")
            if removed:
                parts.append(f"Removed: {', '.join(removed[:15])}{'...' if len(removed) > 15 else ''}")
            if renamed:
                parts.append(f"Renamed: {', '.join(renamed[:15])}{'...' if len(renamed) > 15 else ''}")
            if parts:
                msg = f"Nifty 500 Rebalance ({today_str}) — " + " | ".join(parts)
                if msg.lower() not in review_headlines:
                    review_headlines.add(msg.lower())
                    new_reviews.append([today_str, msg, NIFTY500_CSV_URL, "Index rebalance diff (verify renames in Calls_Log)", "Pending"])
        else:
            print("Universe_Map already up to date (no Nifty 500 changes).")
    except Exception as exc:
        print(f"Universe sync warning: {exc}")


def load_universe(ws_universe):
    rows = ws_universe.get_all_values()[1:]
    by_name, by_sym = {}, {}
    for r in rows:
        if len(r) < 3:
            continue
        company, _, sym = r[0].strip(), r[1].strip(), r[2].strip().upper()
        if not sym:
            continue
        by_sym[sym.lower()] = sym
        if company:
            by_name[company.lower()] = sym
            by_name[norm_name(company)] = sym
    by_name.update(ALIASES)
    return by_name, by_sym


def resolve_symbol(stock: str, by_name: dict, by_sym: dict) -> str:
    low = stock.lower().strip()
    if low in by_sym:
        return by_sym[low]
    if low in by_name:
        return by_name[low]
    n = norm_name(stock)
    if not n or len(n) < 2:
        return ""
    if n in by_name:
        return by_name[n]
    for k, v in by_name.items():
        if len(k) >= 4 and (n.startswith(k) or k.startswith(n)):
            return v
    return ""


def detect_brokerage(text: str) -> str:
    for canonical, pat in BROKERAGE_ALLOWLIST:
        if re.search(pat, text, re.I):
            return canonical
    return ""


def detect_noise_channel(text: str) -> str:
    for canonical, pat in NOISE_CHANNELS:
        if re.search(pat, text, re.I):
            return canonical
    return ""


def infer_sentiment(text: str) -> str:
    bull = bool(BULLISH_RE.search(text))
    bear = bool(BEARISH_RE.search(text))
    if bull and not bear:
        return "Bullish"
    if bear and not bull:
        return "Bearish"
    return "Neutral"


def extract_stock_from_headline(title: str, by_name: dict, by_sym: dict) -> str:
    clean = PUBLISHER_SUFFIX_RE.sub("", html.unescape(title)).strip()
    for alias in sorted(ALIASES.keys(), key=len, reverse=True):
        if len(alias) >= 3 and re.search(rf"\b{re.escape(alias)}\b", clean, re.I):
            return ALIASES[alias]
    for token in re.findall(r"\b[A-Z&]{3,12}\b", clean):
        if token.lower() in by_sym:
            return by_sym[token.lower()]
    return ""


def clean_stock(raw: str) -> str:
    s = html.unescape(raw or "").strip()
    s = re.sub(r"^(?:on|for|in)\s+", "", s, flags=re.I)
    s = re.sub(r"\s+(?:ltd|limited)\.?(?:\s+.*)?$", "", s, flags=re.I)
    s = re.sub(r"\s+(?:shares?|stock|target|with|post|after|ahead|says?|sees?|gets?|at|to)\b.*$", "", s, flags=re.I)
    s = s.strip(" .,:;-–—'\"")
    if not s or len(s) < 2 or len(s) > 45:
        return ""
    if re.match(r"^\d", s) or JUNK_STOCK_RE.search(s):
        return ""
    return s


def parse_clause(clause: str, full_title: str, tier: str, by_name: dict, by_sym: dict):
    brokerage = detect_brokerage(clause) or detect_brokerage(full_title)
    if not brokerage:
        return None

    m = RATING_RE.search(clause)
    if not m:
        return None
    raw_rating = m.group(1)
    low = raw_rating.lower()
    if low in {"high conviction outperform", "strong buy", "buy", "accumulate", "outperform", "overweight", "add"}:
        bucket = "Buy/Bullish"
    elif low in {"sell", "reduce", "underperform", "underweight"}:
        bucket = "Sell/Reduce"
    else:
        bucket = "Neutral/Hold"

    if re.search(r"\binitiat", clause, re.I):
        call_type = "Initiation"
    elif re.search(r"\bupgrad", clause, re.I):
        call_type = "Upgrade"
    elif re.search(r"\bdowngrad", clause, re.I):
        call_type = "Downgrade"
    elif re.search(r"\brais|hike|cut|lower|revis|lifts?|trims?", clause, re.I):
        call_type = "Target Change"
    elif re.search(r"\bmaintain|retain|reiterate|keeps?|remains?", clause, re.I):
        call_type = "Reiterate"
    else:
        call_type = "Note"

    if re.search(r"\bearning|q[1-4]|fy\d{2}|result|margin|ebitda|pat\b", clause, re.I):
        catalyst = "Earnings"
    elif re.search(r"\bcapex|expansion|capacity|plant|semiconductor", clause, re.I):
        catalyst = "Capex"
    elif re.search(r"\bdeal|acquir|merger|m&a", clause, re.I):
        catalyst = "M&A"
    elif re.search(r"\border\s+win|contract|tender", clause, re.I):
        catalyst = "Order Win"
    elif re.search(r"\bsebi|rbi|regulat|notice|audit", clause, re.I):
        catalyst = "Regulatory"
    elif re.search(r"\bgovernance|resign|pledge", clause, re.I):
        catalyst = "Governance"
    else:
        catalyst = "Rating"

    horizon = "Invest" if (call_type == "Initiation" or catalyst in {"Capex", "M&A", "Governance"}) else "Both"
    if re.search(r"\btactical|intraday|weekly|short[- ]term|momentum\b", clause, re.I):
        horizon = "Trade"

    tm = TARGET_RE.search(clause)
    target = float(tm.group(1).replace(",", "")) if tm else ""

    stock = ""
    sm = re.search(r"\b(?:on|for)\s+([A-Za-z0-9 &'.()-]+?)(?:,|;|\s+target|\s+with|\s+post|\s+after|\s+at|\s+tp\b|$)", clause, re.I)
    if sm:
        stock = clean_stock(sm.group(1))

    if not stock:
        sm2 = re.search(r"\b(?:upgrades?|downgrades?|initiates?(?:\s+coverage)?(?:\s+on)?|backs?)\s+([A-Za-z0-9 &'.()-]+?)\s+to\s+", clause, re.I)
        if sm2:
            stock = clean_stock(sm2.group(1))

    if not stock:
        sm3 = re.search(rf"{re.escape(raw_rating)}\s+([A-Za-z0-9 &'.()-]+?)(?:,|;|\s+target|\s+with|:|$)", clause, re.I)
        if sm3:
            stock = clean_stock(sm3.group(1))

    if not stock:
        return None

    symbol = resolve_symbol(stock, by_name, by_sym)
    if not symbol:
        return None

    return {
        "stock": stock,
        "symbol": symbol,
        "brokerage": brokerage,
        "bucket": bucket,
        "raw_rating": raw_rating,
        "call_type": call_type,
        "target": target,
        "tier": tier,
        "horizon": horizon,
        "catalyst": catalyst,
        "note": clause.strip(),
    }


def parse_headline(title: str, tier: str, by_name: dict, by_sym: dict):
    clean = PUBLISHER_SUFFIX_RE.sub("", html.unescape(title)).strip()
    clean = re.sub(r"^buy,\s*sell\s*(?:or|/)\s*hold\s*:\s*", "", clean, flags=re.I)

    clauses = [c.strip() for c in clean.split(";") if c.strip()]
    results = []
    for clause in clauses:
        parsed = parse_clause(clause, clean, tier, by_name, by_sym)
        if parsed:
            results.append(parsed)
    return results


def main():
    creds_info = json.loads(os.environ["GCP_SERVICE_ACCOUNT_JSON"])
    scopes = ["https://www.googleapis.com/auth/spreadsheets"]
    creds = Credentials.from_service_account_info(creds_info, scopes=scopes)
    gc = gspread.authorize(creds)

    sh = gc.open_by_key(os.environ["GSHEET_ID"])
    ws_calls = sh.worksheet("Calls_Log")
    ws_review = sh.worksheet("Review_Queue")
    ws_noise = sh.worksheet("Noise_Meter")
    ws_universe = sh.worksheet("Universe_Map")

    existing_review = ws_review.get_all_values()[1:]
    review_headlines = {r[1].lower().strip() for r in existing_review if len(r) >= 2}

    new_calls, new_reviews, new_noise, snapshot = [], [], [], []

    # 1. Auto-sync Nifty 500 Universe_Map & log any rebalance diff (Added/Removed/Renamed)
    sync_nifty500_universe(sh, ws_universe, review_headlines, new_reviews)

    by_name, by_sym = load_universe(ws_universe)

    existing_calls = ws_calls.get_all_values()[1:]
    date_keys = {f"{r[0]}|{(r[2] or r[1]).lower()}|{r[3].lower()}" for r in existing_calls if len(r) >= 4}
    call_keys = {f"{(r[2] or r[1]).lower()}|{r[3].lower()}|{r[5].lower()}|{r[7]}" for r in existing_calls if len(r) >= 8}

    existing_noise = ws_noise.get_all_values()[1:]
    noise_keys = {f"{r[0]}|{r[4].lower().strip()}" for r in existing_noise if len(r) >= 5}

    headers = {"User-Agent": "Mozilla/5.0 (compatible; EquityTrackerBot/1.0)"}

    for source_name, tier, url in FEEDS:
        try:
            resp = requests.get(url, headers=headers, timeout=20)
            resp.raise_for_status()
            root = ET.fromstring(resp.content)
            for item in root.findall("./channel/item"):
                title = html.unescape((item.findtext("title") or "").strip())
                link = (item.findtext("link") or "").strip()
                pub = (item.findtext("pubDate") or "").strip()
                if not title or EXCLUDE_RE.search(title):
                    continue
                date_str = datetime.now(IST).strftime("%Y-%m-%d")
                if pub:
                    try:
                        date_str = parsedate_to_datetime(pub).astimezone(IST).strftime("%Y-%m-%d")
                    except Exception:
                        pass

                parsed_list = parse_headline(title, tier, by_name, by_sym)
                if not parsed_list:
                    channel = detect_noise_channel(title)
                    if channel:
                        nk = f"{date_str}|{title.lower().strip()}"
                        if nk not in noise_keys:
                            noise_keys.add(nk)
                            stock_guess = extract_stock_from_headline(title, by_name, by_sym)
                            sentiment = infer_sentiment(title)
                            new_noise.append([date_str, stock_guess, channel, sentiment, title, link])
                    else:
                        hk = title.lower()
                        if hk not in review_headlines:
                            review_headlines.add(hk)
                            new_reviews.append([date_str, title, link, "Unmatched symbol or missing rating/brokerage", "Pending"])
                    continue

                for parsed in parsed_list:
                    id_key = (parsed["symbol"] or parsed["stock"]).lower()
                    dk = f"{date_str}|{id_key}|{parsed['brokerage'].lower()}"
                    ck = f"{id_key}|{parsed['brokerage'].lower()}|{parsed['raw_rating'].lower()}|{parsed['target']}"
                    if dk in date_keys or ck in call_keys:
                        continue
                    date_keys.add(dk)
                    call_keys.add(ck)

                    row = [
                        date_str,
                        parsed["stock"],
                        parsed["symbol"],
                        parsed["brokerage"],
                        parsed["bucket"],
                        parsed["raw_rating"],
                        parsed["call_type"],
                        parsed["target"],
                        "",  # CMP_At_Call (formula added after sort)
                        "",  # Implied_Upside_% (formula added after sort)
                        parsed["tier"],
                        parsed["horizon"],
                        parsed["catalyst"],
                        parsed["note"],
                        link,
                    ]
                    new_calls.append(row)
                    snapshot.append(row)
        except Exception as exc:
            print(f"Feed warning ({source_name}): {exc}")

    if new_calls:
        ws_calls.append_rows(new_calls, value_input_option="USER_ENTERED")
        all_rows = ws_calls.get_all_values()
        body = sorted(all_rows[1:], key=lambda x: x[0], reverse=True)
        for idx, r in enumerate(body, start=2):
            while len(r) < 15:
                r.append("")
            r[8] = f'=IF(C{idx}="", "", IFERROR(GOOGLEFINANCE("NSE:"&C{idx}, "price"), ""))'
            r[9] = f'=IF(AND(ISNUMBER(H{idx}), ISNUMBER(I{idx}), I{idx}>0), (H{idx}-I{idx})/I{idx}, "")'
        last_calls_row = len(body) + 1
        ws_calls.update(f"A2:O{last_calls_row}", body, value_input_option="USER_ENTERED")
        inherit_row_formatting(sh, ws_calls, last_calls_row, 15)
        print(f"Appended {len(new_calls)} new calls, sorted Calls_Log, and preserved formatting.")

    if new_noise:
        ws_noise.append_rows(new_noise, value_input_option="USER_ENTERED")
        noise_rows = ws_noise.get_all_values()
        noise_body = sorted(noise_rows[1:], key=lambda x: x[0], reverse=True)
        last_noise_row = len(noise_body) + 1
        ws_noise.update(f"A2:F{last_noise_row}", noise_body, value_input_option="USER_ENTERED")
        inherit_row_formatting(sh, ws_noise, last_noise_row, 6)
        print(f"Appended {len(new_noise)} media mentions, sorted Noise_Meter, and preserved formatting.")

    if new_reviews:
        ws_review.append_rows(new_reviews, value_input_option="USER_ENTERED")
        rev_rows = ws_review.get_all_values()
        rev_body = sorted(rev_rows[1:], key=lambda x: x[0], reverse=True)
        last_rev_row = len(rev_body) + 1
        ws_review.update(f"A2:E{last_rev_row}", rev_body, value_input_option="USER_ENTERED")
        inherit_row_formatting(sh, ws_review, last_rev_row, 5)
        print(f"Queued {len(new_reviews)} review items, sorted Review_Queue, and preserved formatting.")

    os.makedirs("data", exist_ok=True)
    with open("data/latest_calls_snapshot.json", "w", encoding="utf-8") as f:
        json.dump({"synced_at": datetime.now(IST).isoformat(), "new_calls": snapshot}, f, indent=2)


if __name__ == "__main__":
    main()
