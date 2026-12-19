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

FEEDS = [
    ("ET Markets Recos", "T2", "https://economictimes.indiatimes.com/markets/stocks/recos/rssfeeds/3053611.cms"),
    (
        "Google News Brokerage",
        "T2",
        "https://news.google.com/rss/search?q="
        + quote_plus('(buy OR sell OR hold OR neutral OR outperform OR overweight OR downgrade) "target price" NSE when:7d')
        + "&hl=en-IN&gl=IN&ceid=IN:en",
    ),
]

EXCLUDE_RE = re.compile(
    r"\b(fpi|fii|dii|foreign portfolio|foreign institutional|domestic institutional|"
    r"nifty\s*50?\s*closes?|sensex\s*closes?|opening bell|closing bell|market wrap)\b",
    re.I,
)
RATING_RE = re.compile(
    r"\b(Buy|Accumulate|Outperform|Overweight|Add|Hold|Neutral|Reduce|Sell|Underperform)\b",
    re.I,
)
TARGET_RE = re.compile(r"(?:Rs\.?|₹)\s*([\d,]+(?:\.\d+)?)", re.I)
BROKER_RE = re.compile(r"(?::|\s-\s|\bby\s)\s*([A-Za-z0-9 &'.]+?)(?:\s*$|\s*\()")

ALIASES = {
    "sbi": "SBIN",
    "hul": "HINDUNILVR",
    "tcs": "TCS",
    "l&t": "LT",
    "m&m": "M&M",
    "bpcl": "BPCL",
    "hpcl": "HINDPETRO",
    "ril": "RELIANCE",
    "reliance": "RELIANCE",
    "sun pharma": "SUNPHARMA",
}


def norm_name(s: str) -> str:
    s = re.sub(r"\b(limited|ltd|india|industries|industry|corp|corporation|co|the)\b\.?", " ", (s or "").lower())
    return re.sub(r"\s+", " ", re.sub(r"[^a-z0-9\s]", " ", s)).strip()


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
    if n in by_name:
        return by_name[n]
    for k, v in by_name.items():
        if len(k) >= 4 and (n.startswith(k) or k.startswith(n)):
            return v
    return ""


def parse_headline(title: str, tier: str, by_name: dict, by_sym: dict):
    m = RATING_RE.search(title)
    if not m:
        return None
    raw_rating = m.group(1)
    low = raw_rating.lower()
    if low in {"buy", "accumulate", "outperform", "overweight", "add"}:
        bucket = "Buy/Bullish"
    elif low in {"sell", "reduce", "underperform"}:
        bucket = "Sell/Reduce"
    else:
        bucket = "Neutral/Hold"

    if re.search(r"\binitiat", title, re.I):
        call_type = "Initiation"
    elif re.search(r"\bupgrad", title, re.I):
        call_type = "Upgrade"
    elif re.search(r"\bdowngrad", title, re.I):
        call_type = "Downgrade"
    elif re.search(r"\brais|hike|cut|lower|revis", title, re.I):
        call_type = "Target Change"
    elif re.search(r"\bmaintain|retain|reiterate", title, re.I):
        call_type = "Reiterate"
    else:
        call_type = "Note"

    if re.search(r"\bearning|q[1-4]|fy\d{2}|result|margin|ebitda|pat\b", title, re.I):
        catalyst = "Earnings"
    elif re.search(r"\bcapex|expansion|capacity|plant|semiconductor", title, re.I):
        catalyst = "Capex"
    elif re.search(r"\bdeal|acquir|merger|m&a", title, re.I):
        catalyst = "M&A"
    elif re.search(r"\border\s+win|contract|tender", title, re.I):
        catalyst = "Order Win"
    elif re.search(r"\bsebi|rbi|regulat|notice|audit", title, re.I):
        catalyst = "Regulatory"
    elif re.search(r"\bgovernance|resign|pledge", title, re.I):
        catalyst = "Governance"
    else:
        catalyst = "Rating"

    horizon = "Invest" if (call_type == "Initiation" or catalyst in {"Capex", "M&A", "Governance"}) else "Both"
    if re.search(r"\btactical|intraday|weekly|short[- ]term|momentum\b", title, re.I):
        horizon = "Trade"

    tm = TARGET_RE.search(title)
    target = float(tm.group(1).replace(",", "")) if tm else ""

    bm = BROKER_RE.search(title)
    brokerage = bm.group(1).strip() if bm else ""

    sm = re.search(rf"{re.escape(raw_rating)}\s+([A-Za-z0-9 &.()-]+?)(?:,|\s+target|\s+with|:)", title, re.I)
    stock = sm.group(1).strip() if sm else title[:40].strip()
    symbol = resolve_symbol(stock, by_name, by_sym)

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
    }


def main():
    creds_info = json.loads(os.environ["GCP_SERVICE_ACCOUNT_JSON"])
    scopes = ["https://www.googleapis.com/auth/spreadsheets"]
    creds = Credentials.from_service_account_info(creds_info, scopes=scopes)
    gc = gspread.authorize(creds)

    sh = gc.open_by_key(os.environ["GSHEET_ID"])
    ws_calls = sh.worksheet("Calls_Log")
    ws_review = sh.worksheet("Review_Queue")
    ws_universe = sh.worksheet("Universe_Map")

    by_name, by_sym = load_universe(ws_universe)

    existing_calls = ws_calls.get_all_values()[1:]
    date_keys = {f"{r[0]}|{r[1].lower()}|{r[3].lower()}" for r in existing_calls if len(r) >= 4}
    call_keys = {f"{r[1].lower()}|{r[3].lower()}|{r[5].lower()}|{r[7]}" for r in existing_calls if len(r) >= 8}

    existing_review = ws_review.get_all_values()[1:]
    review_headlines = {r[1].lower().strip() for r in existing_review if len(r) >= 2}

    headers = {"User-Agent": "Mozilla/5.0 (compatible; EquityTrackerBot/1.0)"}
    new_calls, new_reviews, snapshot = [], [], []

    for source_name, tier, url in FEEDS:
        try:
            resp = requests.get(url, headers=headers, timeout=20)
            resp.raise_for_status()
            root = ET.fromstring(resp.content)
            for item in root.findall("./channel/item"):
                title = (item.findtext("title") or "").strip()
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

                parsed = parse_headline(title, tier, by_name, by_sym)
                if not parsed or not parsed["brokerage"]:
                    hk = title.lower()
                    if hk not in review_headlines:
                        review_headlines.add(hk)
                        new_reviews.append([date_str, title, link, "Missing rating/brokerage", "Pending"])
                    continue

                dk = f"{date_str}|{parsed['stock'].lower()}|{parsed['brokerage'].lower()}"
                ck = f"{parsed['stock'].lower()}|{parsed['brokerage'].lower()}|{parsed['raw_rating'].lower()}|{parsed['target']}"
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
                    "",
                    "",
                    parsed["tier"],
                    parsed["horizon"],
                    parsed["catalyst"],
                    title,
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
        ws_calls.update(f"A2:O{len(body) + 1}", body, value_input_option="USER_ENTERED")
        print(f"Appended {len(new_calls)} new calls.")

    if new_reviews:
        ws_review.append_rows(new_reviews, value_input_option="USER_ENTERED")
        print(f"Queued {len(new_reviews)} review items.")

    os.makedirs("data", exist_ok=True)
    with open("data/latest_calls_snapshot.json", "w", encoding="utf-8") as f:
        json.dump({"synced_at": datetime.now(IST).isoformat(), "new_calls": snapshot}, f, indent=2)


if __name__ == "__main__":
    main()
