import argparse
import csv
import html
import io
import json
import os
import random
import re
import sys
import time
import xml.etree.ElementTree as ET
from datetime import datetime, timezone, timedelta
from email.utils import parsedate_to_datetime
from urllib.parse import parse_qsl, quote_plus, urlencode, urlsplit, urlunsplit

import gspread
import requests
from google.oauth2.service_account import Credentials

IST = timezone(timedelta(hours=5, minutes=30))
NIFTY500_CSV_URL = "https://archives.nseindia.com/content/indices/ind_nifty500list.csv"
YAHOO_CHART_URL_TEMPLATE = "https://query1.finance.yahoo.com/v8/finance/chart/{symbol}.NS?range=5d&interval=1d"
RSS_USER_AGENT = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)
RSS_REQUEST_HEADERS = {
    "User-Agent": RSS_USER_AGENT,
    "Accept": "application/rss+xml, application/xml, text/xml;q=0.9, */*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
}
RSS_MAX_ITEM_AGE_DAYS = 7
DEFAULT_GEMINI_MODEL = "gemini-3.5-flash-lite"
FALLBACK_GEMINI_MODEL = "gemini-2.5-flash"
GEMINI_API_URL_TEMPLATE = "https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent"
MAX_GEMINI_FALLBACK_PER_RUN = 25
DEFAULT_GEMINI_BATCH_SIZE = 12
GEMINI_MAX_HEADLINE_AGE_DAYS = 45
GEMINI_MIN_CALL_INTERVAL_SECONDS = 1.0
GEMINI_MAX_TRANSIENT_RETRIES = 2
GEMINI_BACKOFF_BASE_SECONDS = 1.5
GEMINI_MAX_BACKOFF_SECONDS = 8.0
NON_NSE_TICKER_RE = re.compile(
    r"\b(?:NASDAQ|NYSE|AMEX|LSE|TSX|ASX|HKEX|HKG|SSE|SZSE|SGX|OTCMKTS|OTCBB|CRYPTO|BINANCE)\s*:",
    re.I,
)
CORP_NON_CALL_RE = re.compile(
    r"\b(?:related\s+party\s+transaction|rpts?\b|agm\b|egm\b|annual\s+general\s+meeting|"
    r"extraordinary\s+general\s+meeting|board\s+meeting\s+outcome|postal\s+ballot|"
    r"voting\s+results?|scrutinizer|book\s+closure|record\s+date|dividend\s+record|"
    r"trading\s+window|closure\s+of\s+trading\s+window|newspaper\s+publication|"
    r"investor\s+presentation|earnings\s+call\s+transcript|audio\s+recording|"
    r"disclosure\s+under\s+regulation\s+\d+|reg\.?\s*30\b|sebi\s*\(lodr\)|"
    r"compliance\s+certificate|loss\s+of\s+share\s+certificate|duplicate\s+share\s+certificate|"
    r"allotment\s+of\s+equity|esop\s+allotment|intimation\s+of\s+schedule|"
    r"analyst\s+meet\s+intimation|press\s+release|notice\s+of\s+the\b)\b",
    re.I,
)
CALL_CUE_RE = re.compile(
    r"\b(?:buy|sell|hold|neutral|reduce|accumulate|add|overweight|underweight|"
    r"outperform|underperform|equal[- ]?weight|market\s+perform|strong\s+buy|"
    r"upgrade\w*|downgrade\w*|initiat\w*|reiterate\w*|maintain\w*|retain\w*|"
    r"target(?:\s+price)?|tp\b|upside|downside|brokerage|rating\w*|coverage|reco(?:s|mmendation)?)\b",
    re.I,
)
MIN_NIFTY500_ROWS = 450
MAX_NIFTY500_REMOVALS_PER_RUN = 60
BLANK_TARGET_DEDUP_DAYS = 14
MAX_VALID_TARGET = 1_000_000.0
SHEETS_EPOCH = datetime(1899, 12, 30)
_AMBIGUOUS = "__AMBIGUOUS__"

CALLS_LOG_BASE_COLS = 15  # Existing A:O preserved identically
CALLS_LOG_EXTRA_HEADERS = [
    "Call_Date_Close",
    "Previous_Target_INR",
    "Target_Delta_Pct",
    "Revision_Type",
    "Extraction_Source",
]
CALLS_LOG_COLS = CALLS_LOG_BASE_COLS + len(CALLS_LOG_EXTRA_HEADERS)  # A:T (20 cols)

GEMINI_RESPONSE_SCHEMA = {
    "type": "OBJECT",
    "properties": {
        "stock": {"type": "STRING"},
        "nse_symbol": {"type": "STRING"},
        "brokerage": {"type": "STRING"},
        "raw_rating": {"type": "STRING"},
        "call_type": {"type": "STRING"},
        "target_price_inr": {"type": "NUMBER", "nullable": True},
        "catalyst_type": {"type": "STRING"},
        "horizon_fit": {"type": "STRING"},
        "confidence": {"type": "STRING", "enum": ["high", "medium", "low"]},
    },
    "required": [
        "stock",
        "nse_symbol",
        "brokerage",
        "raw_rating",
        "call_type",
        "target_price_inr",
        "catalyst_type",
        "horizon_fit",
        "confidence",
    ],
}

GEMINI_BATCH_RESPONSE_SCHEMA = {
    "type": "ARRAY",
    "items": {
        "type": "OBJECT",
        "properties": {
            "id": {"type": "INTEGER"},
            **GEMINI_RESPONSE_SCHEMA["properties"],
        },
        "required": ["id", *GEMINI_RESPONSE_SCHEMA["required"]],
    },
}

# Verified active public Indian market/company RSS feeds (Dec 2026) synced from business-news-agent.
# Intentionally skipped dead/stale/403-blocked feeds:
# - Moneycontrol XMLs (stale Apr 2024; brokeragerecommendations.xml returns HTTP 503)
# - Financial Express / ZeeBiz (HTTP 403)
# - NDTV Profit (HTTP 403 Akamai; legacy bloombergquint S3 feed stale Jan 2026)
# - Business Standard Quarterly Results (stale Apr 2022)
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
    ("ET Results", "T2", "https://economictimes.indiatimes.com/markets/stocks/earnings/rssfeeds/2146843.cms"),
    ("Business Standard Markets", "T2", "https://www.business-standard.com/rss/markets-106.rss"),
    ("Business Standard Companies", "T2", "https://www.business-standard.com/rss/companies-101.rss"),
    ("CNBC-TV18 Market", "T2", "https://www.cnbctv18.com/commonfeeds/v1/cne/rss/market.xml"),
    ("CNBC-TV18 Business", "T2", "https://www.cnbctv18.com/commonfeeds/v1/cne/rss/business.xml"),
    ("Hindu BusinessLine Markets", "T2", "https://www.thehindubusinessline.com/markets/feeder/default.rss"),
    ("Hindu BusinessLine Companies", "T2", "https://www.thehindubusinessline.com/companies/feeder/default.rss"),
]

# Canonical brokerage name -> regex pattern to match in headline
BROKERAGE_ALLOWLIST = [
    ("Goldman Sachs", r"\bgoldman\s+sachs\b|\bgoldman\b"),
    ("Morgan Stanley", r"\bmorgan\s+stanley\b"),
    ("Citi", r"\bciti\b|\bcitigroup\b"),
    ("JPMorgan", r"\bj\.?p\.?\s*morgan\b|\bjpm\b"),
    ("Macquarie", r"\bmacquarie\b"),
    ("CLSA", r"\bclsa\b"),
    ("Jefferies", r"\bjefferies\b"),
    ("HSBC", r"\bhsbc\b"),
    ("Nomura", r"\bnomura\b"),
    ("UBS", r"\bubs\b"),
    ("BofA Securities", r"\bbofa(?:\s+sec(?:urities)?)?\b|\bbank\s+of\s+america\b|\bbaml\b"),
    ("Bernstein", r"\bbernstein\b"),
    ("Motilal Oswal", r"\bmotilal\s+oswal(?:\s+financial(?:\s+services)?)?\b|\bmofsl\b|\bmosl\b"),
    ("Nuvama", r"\bnuvama\b"),
    ("ICICI Securities", r"\bicici\s+sec(?:urities)?\b|\bi-?sec\b|\bicici\s+direct\b"),
    ("HDFC Securities", r"\bhdfc\s+sec(?:urities)?\b"),
    ("Kotak Institutional", r"\bkotak\s+institutional(?:\s+equities)?\b|\bkotak\s+sec(?:urities)?\b"),
    ("Emkay Global", r"\bemkay(?:\s+global)?\b"),
    ("Elara Capital", r"\belara(?:\s+(?:capital|securities))?\b"),
    ("Axis Direct", r"\baxis\s+direct\b|\baxis\s+sec(?:urities)?\b|\baxis\s+capital\b"),
    ("BOB Capital Markets", r"\bbob\s+capital(?:\s+markets)?\b|\bbobcaps\b"),
    ("Anand Rathi", r"\banand\s+rathi\b"),
    ("JM Financial", r"\bjm\s+fin(?:ancial)?\b|\bjmfl\b"),
    ("Prabhudas Lilladher", r"\bprabhudas\s+lilladher\b|\bpl\s+capital\b"),
    ("Sharekhan", r"\bsharekhan\b"),
    ("Nirmal Bang", r"\bnirmal\s+bang\b"),
    ("Systematix", r"\bsystematix\b"),
    ("Antique Stock Broking", r"\bantique(?:\s+stock\s+broking)?\b"),
    ("Centrum", r"\bcentrum\b"),
    ("Geojit", r"\bgeojit\b"),
]

# Explicit alias table for canonicalizing already-extracted brokerage names (column D, Gemini output, etc.)
# Safe to include bare names like "kotak" here since this table is never used for free-text headline scanning.
BROKERAGE_ALIASES = {
    "goldman sachs": "Goldman Sachs",
    "goldman": "Goldman Sachs",
    "gs": "Goldman Sachs",
    "morgan stanley": "Morgan Stanley",
    "ms": "Morgan Stanley",
    "citi": "Citi",
    "citigroup": "Citi",
    "citi research": "Citi",
    "jpmorgan": "JPMorgan",
    "jp morgan": "JPMorgan",
    "j p morgan": "JPMorgan",
    "jpm": "JPMorgan",
    "macquarie": "Macquarie",
    "macquarie research": "Macquarie",
    "clsa": "CLSA",
    "jefferies": "Jefferies",
    "hsbc": "HSBC",
    "nomura": "Nomura",
    "ubs": "UBS",
    "bofa": "BofA Securities",
    "bofa sec": "BofA Securities",
    "bofa securities": "BofA Securities",
    "bank of america": "BofA Securities",
    "bank of america securities": "BofA Securities",
    "baml": "BofA Securities",
    "bernstein": "Bernstein",
    "bernstein research": "Bernstein",
    "motilal oswal": "Motilal Oswal",
    "motilal oswal financial": "Motilal Oswal",
    "motilal oswal financial services": "Motilal Oswal",
    "motilal oswal securities": "Motilal Oswal",
    "motilal": "Motilal Oswal",
    "mofsl": "Motilal Oswal",
    "mosl": "Motilal Oswal",
    "nuvama": "Nuvama",
    "nuvama institutional": "Nuvama",
    "nuvama institutional equities": "Nuvama",
    "nuvama wealth": "Nuvama",
    "icici securities": "ICICI Securities",
    "icici sec": "ICICI Securities",
    "i sec": "ICICI Securities",
    "isec": "ICICI Securities",
    "icici direct": "ICICI Securities",
    "hdfc securities": "HDFC Securities",
    "hdfc sec": "HDFC Securities",
    "hsl": "HDFC Securities",
    "kotak": "Kotak Institutional",
    "kotak institutional": "Kotak Institutional",
    "kotak institutional equities": "Kotak Institutional",
    "kotak securities": "Kotak Institutional",
    "kotak sec": "Kotak Institutional",
    "kie": "Kotak Institutional",
    "emkay": "Emkay Global",
    "emkay global": "Emkay Global",
    "emkay global financial services": "Emkay Global",
    "elara": "Elara Capital",
    "elara capital": "Elara Capital",
    "elara securities": "Elara Capital",
    "axis direct": "Axis Direct",
    "axis sec": "Axis Direct",
    "axis securities": "Axis Direct",
    "axis capital": "Axis Direct",
    "bob capital": "BOB Capital Markets",
    "bob capital markets": "BOB Capital Markets",
    "bobcaps": "BOB Capital Markets",
    "anand rathi": "Anand Rathi",
    "anand rathi shares": "Anand Rathi",
    "jm financial": "JM Financial",
    "jm fin": "JM Financial",
    "jm financial institutional": "JM Financial",
    "jm financial institutional securities": "JM Financial",
    "jmfl": "JM Financial",
    "prabhudas lilladher": "Prabhudas Lilladher",
    "prabhudas": "Prabhudas Lilladher",
    "pl capital": "Prabhudas Lilladher",
    "pl": "Prabhudas Lilladher",
    "sharekhan": "Sharekhan",
    "mirae asset sharekhan": "Sharekhan",
    "nirmal bang": "Nirmal Bang",
    "nirmal bang institutional": "Nirmal Bang",
    "systematix": "Systematix",
    "systematix institutional": "Systematix",
    "antique": "Antique Stock Broking",
    "antique broking": "Antique Stock Broking",
    "antique stock broking": "Antique Stock Broking",
    "centrum": "Centrum",
    "centrum broking": "Centrum",
    "geojit": "Geojit",
    "geojit financial": "Geojit",
    "geojit financial services": "Geojit",
}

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

_RATING_GROUP = (
    r"(High Conviction Outperform|Strong Buy|Buy|Accumulate|Outperform|Overweight|Add|"
    r"Equal[- ]?weight|Hold|Neutral|Market Perform|Reduce|Sell|Underperform|Underweight)"
)
RATING_RE = re.compile(rf"\b{_RATING_GROUP}\b", re.I)
RATING_FROM_TO_RE = re.compile(
    rf"\bfrom\s+['\"‘’“”]?{_RATING_GROUP}['\"‘’“”]?\s+to\s+['\"‘’“”]?{_RATING_GROUP}\b",
    re.I,
)
RATING_ACTION_TO_RE = re.compile(
    rf"\b(?:upgrad\w*|downgrad\w*|revis\w*|cut\w*|mov\w*|shift\w*|rais\w*|initiat\w*)\b[^;\n]{{0,60}}?\bto\s+['\"‘’“”]?{_RATING_GROUP}\b",
    re.I,
)

_NUM_PAT = r"(?:\d{1,2}(?:,\d{2})*,\d{3}|\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?"
_NUM_GUARD = r"(?![.,]\d|,,|\.\.|\d)(?!\s*(?:cr|crore|crores|lakh|lakhs|mn|million|bn|billion|%|bps|x)\b)"
_CURR_PAT = r"(?:rs\.?|₹|inr)"

TARGET_TO_RE = re.compile(
    rf"(?:target(?:\s+price)?|tp|pt)\b[^;\n]{{0,45}}?\bto\s+{_CURR_PAT}?\s*({_NUM_PAT}){_NUM_GUARD}",
    re.I,
)
TARGET_DIRECT_RE = re.compile(
    rf"(?:target(?:\s+price)?(?:\s+(?:of|at|is|:))?|tp(?:\s+(?:of|at|is|:))?)\s*{_CURR_PAT}?\s*({_NUM_PAT}){_NUM_GUARD}",
    re.I,
)
TARGET_BEFORE_WORD_RE = re.compile(
    rf"{_CURR_PAT}\s*({_NUM_PAT}){_NUM_GUARD}\s+(?:target(?:\s+price)?|tp)\b",
    re.I,
)
TARGET_CURR_RE = re.compile(
    rf"(?<!from\s)(?<!cmp\s)(?<!at\s){_CURR_PAT}\s*({_NUM_PAT}){_NUM_GUARD}",
    re.I,
)
# Retained for callers importing TARGET_RE
TARGET_RE = TARGET_CURR_RE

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

NOISE_SYMBOL_STOPWORDS = {
    "ALL", "AND", "ANY", "ARE", "BIG", "BUY", "CAN", "FOR", "GET", "HAS", "HAD",
    "HOW", "KEY", "LOW", "MAY", "NEW", "NOT", "NOW", "OUT", "OWN", "PAY", "PUT",
    "RUN", "SAY", "SEE", "SET", "TOP", "TWO", "USE", "WAS", "WAY", "WHO", "WHY",
    "WIN", "YES", "YET", "YOU", "BEST", "CALL", "DATA", "DEAL", "FUND", "HIGH",
    "HOLD", "INTO", "LIVE", "MORE", "NEWS", "NEXT", "OVER", "RATE", "SELL", "TECH",
    "THAT", "THIS", "TIME", "WEEK", "WILL", "WITH", "YEAR", "BANK", "AUTO", "FROM",
}

ISIN_RE = re.compile(r"^IN[A-Z0-9]{10}$")

_NAME_DROP_TOKENS = {
    "limited", "ltd", "pvt", "private", "india", "industries", "industry",
    "corp", "corporation", "co", "the", "plc", "inc", "and",
}
_NAME_CANON_TOKENS = {
    "labs": "laboratories",
    "lab": "laboratories",
    "laboratory": "laboratories",
    "tech": "technologies",
    "technology": "technologies",
    "pharma": "pharmaceuticals",
    "pharmaceutical": "pharmaceuticals",
    "intl": "international",
    "infra": "infrastructure",
    "hospitals": "hospital",
    "cements": "cement",
    "paints": "paint",
    "foods": "food",
    "hotels": "hotel",
    "tyres": "tyre",
    "cables": "cable",
    "pipes": "pipe",
    "motors": "motor",
    "chemicals": "chemical",
    "communications": "communication",
    "telecommunications": "telecom",
    "enterprises": "enterprise",
    "services": "service",
    "solutions": "solution",
    "holdings": "holding",
    "properties": "property",
    "developers": "developer",
    "financiers": "financier",
    "jewellers": "jeweller",
}

ALIASES = {
    "sbi": "SBIN",
    "state bank of india": "SBIN",
    "state bank": "SBIN",
    "hul": "HINDUNILVR",
    "hindustan unilever": "HINDUNILVR",
    "tcs": "TCS",
    "l&t": "LT",
    "larsen & toubro": "LT",
    "larsen and toubro": "LT",
    "l&t finance": "LTF",
    "l&t fin": "LTF",
    "lt finance": "LTF",
    "larsen & toubro finance": "LTF",
    "larsen and toubro finance": "LTF",
    "larsen and toubro fin": "LTF",
    "ltts": "LTTS",
    "m&m": "M&M",
    "mahindra & mahindra": "M&M",
    "mahindra and mahindra": "M&M",
    "m&m fin": "M&MFIN",
    "m&m finance": "M&MFIN",
    "bpcl": "BPCL",
    "hpcl": "HINDPETRO",
    "ioc": "IOC",
    "ril": "RELIANCE",
    "reliance": "RELIANCE",
    "sun pharma": "SUNPHARMA",
    "sun pharmaceutical": "SUNPHARMA",
    "dr reddy": "DRREDDY",
    "dr reddys": "DRREDDY",
    "dr reddy's": "DRREDDY",
    "divis": "DIVISLAB",
    "divi's": "DIVISLAB",
    "divis labs": "DIVISLAB",
    "cg power": "CGPOWER",
    "icici pru life": "ICICIPRULI",
    "icici prudential life": "ICICIPRULI",
    "icici lombard": "ICICIGI",
    "alkem labs": "ALKEM",
    "zen technologies": "ZENTEC",
    "indegene": "INDGN",
    "ultratech": "ULTRACEMCO",
    "ultratech cement": "ULTRACEMCO",
    "ultratech cements": "ULTRACEMCO",
    "kotak bank": "KOTAKBANK",
    "kotak mahindra": "KOTAKBANK",
    "hdfc bank": "HDFCBANK",
    "hdfc life": "HDFCLIFE",
    "sbi life": "SBILIFE",
    "sbi card": "SBICARD",
    "sbi cards": "SBICARD",
    "icici bank": "ICICIBANK",
    "idfc first": "IDFCFIRSTB",
    "yes bank": "YESBANK",
    "bank of baroda": "BANKBARODA",
    "bob": "BANKBARODA",
    "pnb": "PNB",
    "au bank": "AUBANK",
    "au small finance": "AUBANK",
    "chola finance": "CHOLAFIN",
    "cholamandalam": "CHOLAFIN",
    "indigo": "INDIGO",
    "dixon": "DIXON",
    "bajaj finance": "BAJFINANCE",
    "bajaj finserv": "BAJAJFINSV",
    "bajaj auto": "BAJAJ-AUTO",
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
    "iex": "IEX",
    "mcx": "MCX",
    "cdsl": "CDSL",
    "cams": "CAMS",
    "lic": "LICI",
    "airtel": "BHARTIARTL",
    "maruti": "MARUTI",
    "power grid": "POWERGRID",
    "powergrid": "POWERGRID",
    "coal india": "COALINDIA",
    "concor": "CONCOR",
    "gcpl": "GODREJCP",
    "jspl": "JINDALSTEL",
    "vbl": "VBL",
    "dmart": "DMART",
    "naukri": "NAUKRI",
    "paytm": "PAYTM",
    "nykaa": "NYKAA",
    "policybazaar": "POLICYBZR",
    "ihcl": "INDHOTEL",
    "indian hotels": "INDHOTEL",
    "vodafone idea": "IDEA",
    "r r kabel": "RRKABEL",
    "rr kabel": "RRKABEL",
    "shaily engineering": "SHAILY",
    "unimech aerospace": "UNIMECH",
    "hindustan aeronautics": "HAL",
    "jio financial": "JIOFIN",
    "jio fin": "JIOFIN",
    "motherson": "MOTHERSON",
    "lodha": "LODHA",
    "macrotech": "LODHA",
    "rec": "RECLTD",
    "pfc": "PFC",
    "irctc": "IRCTC",
    "irfc": "IRFC",
    "rvnl": "RVNL",
    "bhel": "BHEL",
    "bel": "BEL",
    "hal": "HAL",
    "max health": "MAXHEALTH",
    "gsk pharma": "GLAXO",
    "zydus": "ZYDUSLIFE",
    "mankind": "MANKIND",
    "pidilite": "PIDILITIND",
    "360 one": "360ONE",
    "3m india": "3MINDIA",
}

CALL_TYPE_RANK = {
    "Note": 0,
    "Reiterate": 1,
    "Target Change": 2,
    "Downgrade": 3,
    "Upgrade": 3,
    "Initiation": 4,
}


def norm_name(s: str) -> str:
    s = html.unescape(s or "").lower()
    s = s.replace("’", "'").replace("‘", "'")
    s = re.sub(r"'s\b", "", s)
    s = s.replace("'", "").replace("&", " ")
    s = re.sub(r"[^a-z0-9\s]", " ", s)
    tokens = []
    for tok in s.split():
        if tok in _NAME_DROP_TOKENS:
            continue
        tokens.append(_NAME_CANON_TOKENS.get(tok, tok))
    return " ".join(tokens)


def normalize_rating_key(raw_rating: str) -> str:
    return re.sub(r"[\s-]+", " ", (raw_rating or "").strip().lower())


def normalize_target_number(val):
    """Parse a target/CMP value into a clean positive float (< MAX_VALID_TARGET) or None."""
    if val is None or val == "":
        return None
    if isinstance(val, (int, float)) and not isinstance(val, bool):
        f = float(val)
        return f if 0 < f < MAX_VALID_TARGET else None
    s = html.unescape(str(val)).strip()
    if not s:
        return None
    s = re.sub(r"^(?:rs\.?|₹|inr)\s*", "", s, flags=re.I).strip()
    if not re.fullmatch(_NUM_PAT, s):
        return None
    try:
        f = float(s.replace(",", ""))
    except ValueError:
        return None
    return f if 0 < f < MAX_VALID_TARGET else None


def normalize_target_key(val) -> str:
    num = normalize_target_number(val)
    return f"{num:.2f}" if num is not None else ""


def parse_target(text: str):
    """Extract target price from headline/clause text, prioritizing explicit target context."""
    for pat in (TARGET_TO_RE, TARGET_DIRECT_RE, TARGET_BEFORE_WORD_RE, TARGET_CURR_RE):
        matches = list(pat.finditer(text or ""))
        if not matches:
            continue
        # For bare currency fallback, prefer the last valid price in the clause
        candidates = reversed(matches) if pat is TARGET_CURR_RE else matches
        for m in candidates:
            num = normalize_target_number(m.group(1))
            if num is not None:
                return num
    return ""


def parse_pub_date(pub: str, now_ist: datetime = None):
    """
    Parse RSS/Atom pubDate into (YYYY-MM-DD in IST, ok_flag).
    Valid dates outside RSS_MAX_ITEM_AGE_DAYS (including >365d old or future dates)
    return their actual IST date with ok_flag=True so callers can skip them as stale
    under rss_skipped_stale instead of falling back to today's IST date.
    """
    if now_ist is None:
        now_ist = datetime.now(IST)
    today_str = now_ist.strftime("%Y-%m-%d")
    raw = (pub or "").strip()
    if not raw:
        return today_str, False

    normalized = re.sub(r"\bIST\b", "+0530", raw)
    dt = None
    try:
        dt = parsedate_to_datetime(normalized)
    except Exception:
        dt = None

    if dt is None:
        try:
            dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        except Exception:
            dt = None

    if dt is None:
        for fmt in ("%Y-%m-%d", "%d %b %Y", "%d %B %Y", "%d/%m/%Y", "%d-%m-%Y"):
            try:
                dt = datetime.strptime(raw, fmt).replace(tzinfo=IST)
                break
            except ValueError:
                continue

    if dt is None:
        print(f"Date parse warning: could not parse pubDate={raw!r}; falling back to {today_str}.")
        return today_str, False

    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    dt_ist = dt.astimezone(IST)
    return dt_ist.strftime("%Y-%m-%d"), True


def normalize_url(url: str) -> str:
    """Normalize a URL for deduplication while preserving meaningful query params."""
    cleaned = (url or "").strip()
    if not cleaned:
        return ""
    parsed = urlsplit(cleaned)
    if not parsed.scheme or not parsed.netloc:
        return cleaned.lower()
    filtered_query = [
        (k, v)
        for k, v in parse_qsl(parsed.query, keep_blank_values=True)
        if not (k.lower().startswith("utm_") or k.lower() in {"fbclid", "gclid"})
    ]
    return urlunsplit((
        parsed.scheme.lower(),
        parsed.netloc.lower(),
        parsed.path.rstrip("/") or "/",
        urlencode(filtered_query),
        "",
    ))


def is_rss_item_fresh(
    date_str: str,
    date_ok: bool,
    now_ist: datetime = None,
    max_age_days: int = RSS_MAX_ITEM_AGE_DAYS,
) -> bool:
    """
    Strict IST date filter for RSS items. Returns True only when pubDate parsed
    cleanly (date_ok=True) and its IST calendar date is within [-1, max_age_days] days.
    """
    if not date_ok:
        return False
    if now_ist is None:
        now_ist = datetime.now(IST)
    norm_d = normalize_sheet_date(date_str)
    if not norm_d:
        return False
    try:
        parsed_date = datetime.strptime(norm_d, "%Y-%m-%d").date()
    except ValueError:
        return False
    age_days = (now_ist.date() - parsed_date).days
    return -1 <= age_days <= max_age_days


def is_stale_for_gemini(
    date_str: str,
    date_ok: bool = True,
    raw_pub: str = "",
    now_ist: datetime = None,
    max_age_days: int = GEMINI_MAX_HEADLINE_AGE_DAYS,
) -> bool:
    """Return True if a headline had an out-of-range/unparseable pubDate or is older than max_age_days."""
    if now_ist is None:
        now_ist = datetime.now(IST)
    if not date_ok and (raw_pub or "").strip():
        return True
    norm_d = normalize_sheet_date(date_str)
    if not norm_d:
        return False
    try:
        parsed_date = datetime.strptime(norm_d, "%Y-%m-%d").date()
    except ValueError:
        return True
    age_days = (now_ist.date() - parsed_date).days
    return age_days < -1 or age_days > max_age_days


def gemini_prefilter_reason(
    title: str,
    date_str: str = "",
    date_ok: bool = True,
    raw_pub: str = "",
    now_ist: datetime = None,
    max_age_days: int = GEMINI_MAX_HEADLINE_AGE_DAYS,
) -> str:
    """
    Return a skip reason if a headline should not consume Gemini fallback budget,
    or "" if it is eligible for Gemini extraction.
    """
    if is_stale_for_gemini(date_str, date_ok=date_ok, raw_pub=raw_pub, now_ist=now_ist, max_age_days=max_age_days):
        return "stale_or_bad_pubdate"
    text = html.unescape(title or "")
    if NON_NSE_TICKER_RE.search(text):
        return "non_nse_ticker"
    if CORP_NON_CALL_RE.search(text) and not CALL_CUE_RE.search(text):
        return "corp_non_call"
    return ""


def normalize_sheet_date(val) -> str:
    """Normalize a Google Sheet date cell (serial number, ISO, DD/MM/YYYY, etc.) to YYYY-MM-DD."""
    if val is None or val == "":
        return ""
    if isinstance(val, (int, float)) and not isinstance(val, bool):
        if 20000 <= val <= 80000:
            return (SHEETS_EPOCH + timedelta(days=int(val))).strftime("%Y-%m-%d")
        return ""
    s = str(val).strip()
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}", s):
        return s
    for fmt in ("%Y-%m-%d %H:%M:%S", "%d/%m/%Y", "%d-%m-%Y", "%d-%b-%Y", "%d %b %Y", "%Y/%m/%d"):
        try:
            return datetime.strptime(s, fmt).strftime("%Y-%m-%d")
        except ValueError:
            continue
    return s


def sanitize_cell_text(val):
    """Prevent USER_ENTERED from treating untrusted text starting with =/+/-/@ as a formula."""
    if isinstance(val, str) and val and val[0] in ("=", "+", "-", "@", "\t", "\r"):
        return "'" + val
    return val


def sanitize_row(row: list, formula_cols: set = None) -> list:
    formula_cols = formula_cols or set()
    return [
        val if idx in formula_cols else sanitize_cell_text(val)
        for idx, val in enumerate(row)
    ]


def col_idx_to_letter(col_count: int) -> str:
    """Convert 1-indexed column count to A1 column letters (e.g. 15 -> 'O')."""
    letters = []
    n = col_count
    while n > 0:
        n, rem = divmod(n - 1, 26)
        letters.append(chr(ord("A") + rem))
    return "".join(reversed(letters))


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
    Fetches official NSE Nifty 500 CSV, validates header/ISIN/row counts,
    diffs against Universe_Map by ISIN Code (catching additions, removals, and renames),
    updates Universe_Map if changed, and queues a concise rebalance alert in Review_Queue.
    """
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
        "Accept": "text/csv,*/*;q=0.8",
    }
    try:
        resp = requests.get(NIFTY500_CSV_URL, headers=headers, timeout=20)
        resp.raise_for_status()
        text = resp.content.decode("utf-8-sig", errors="replace")
        parsed_rows = [r for r in csv.reader(io.StringIO(text)) if len(r) >= 5]
        if len(parsed_rows) < MIN_NIFTY500_ROWS:
            print(f"Universe sync skipped: unexpected raw row count ({len(parsed_rows)}).")
            return

        header_raw = [c.strip() for c in parsed_rows[0]]
        header_low = [c.lower() for c in header_raw]

        def _find_col(needle: str):
            for i, h in enumerate(header_low):
                if needle in h:
                    return i
            return None

        idx_company = _find_col("company")
        idx_industry = _find_col("industry")
        idx_symbol = _find_col("symbol")
        idx_series = _find_col("series")
        idx_isin = _find_col("isin")
        if None in (idx_company, idx_industry, idx_symbol, idx_series, idx_isin):
            print(f"Universe sync skipped: unexpected CSV headers ({header_raw[:6]}).")
            return

        new_header = [
            header_raw[idx_company],
            header_raw[idx_industry],
            header_raw[idx_symbol],
            header_raw[idx_series],
            header_raw[idx_isin],
        ]
        new_body = []
        seen_isins = set()
        for r in parsed_rows[1:]:
            if max(idx_company, idx_industry, idx_symbol, idx_series, idx_isin) >= len(r):
                continue
            sym = r[idx_symbol].strip().upper()
            isin = r[idx_isin].strip().upper()
            if not sym or not ISIN_RE.match(isin) or isin in seen_isins:
                continue
            seen_isins.add(isin)
            new_body.append([
                r[idx_company].strip(),
                r[idx_industry].strip(),
                sym,
                r[idx_series].strip().upper(),
                isin,
            ])

        if len(new_body) < MIN_NIFTY500_ROWS:
            print(f"Universe sync skipped: unexpected valid row count after validation ({len(new_body)}).")
            return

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

        if len(existing_body) >= 400 and len(removed) > MAX_NIFTY500_REMOVALS_PER_RUN:
            print(
                f"Universe sync aborted: suspiciously large removal count ({len(removed)} removed, "
                f"old={len(existing_body)}, new={len(new_body)})."
            )
            return

        if not existing_body or added or removed or renamed:
            last_row = len(new_body) + 1
            ws_universe.update(
                range_name=f"A1:E{last_row}",
                values=[new_header] + new_body,
                value_input_option="USER_ENTERED",
            )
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


def _set_unique(mapping: dict, key: str, sym: str):
    if not key:
        return
    if key not in mapping:
        mapping[key] = sym
    elif mapping[key] != sym:
        mapping[key] = _AMBIGUOUS


def load_universe(ws_universe):
    rows = ws_universe.get_all_values()[1:]
    by_name, by_sym = {}, {}
    for r in rows:
        if len(r) < 3:
            continue
        company, sym = r[0].strip(), r[2].strip().upper()
        if not sym:
            continue
        by_sym[sym.lower()] = sym
        if company:
            _set_unique(by_name, company.lower(), sym)
            _set_unique(by_name, norm_name(company), sym)
    # Apply curated aliases (preserve exact alias keys + normalized variants)
    missing_aliases = []
    for alias, sym in ALIASES.items():
        low_alias = alias.lower().strip()
        by_name[low_alias] = sym
        n_alias = norm_name(alias)
        if n_alias:
            by_name[n_alias] = sym
        if sym.lower() not in by_sym:
            missing_aliases.append(f"{alias}->{sym}")
    if missing_aliases and by_sym:
        print(f"Universe note: {len(missing_aliases)} alias targets outside current Universe_Map: {', '.join(missing_aliases[:10])}")
    return by_name, by_sym


def resolve_symbol(stock: str, by_name: dict, by_sym: dict) -> str:
    low = html.unescape(stock or "").lower().strip()
    low = low.replace("’", "'").replace("‘", "'")
    if not low:
        return ""
    if low in by_sym:
        return by_sym[low]
    if low in by_name and by_name[low] != _AMBIGUOUS:
        return by_name[low]
    n = norm_name(stock)
    if not n or len(n) < 2:
        return ""
    if n in by_name and by_name[n] != _AMBIGUOUS:
        return by_name[n]

    # Unambiguous compact (spaceless) match handles "PowerGrid" vs "Power Grid"
    compact = n.replace(" ", "")
    if len(compact) >= 4:
        compact_matches = {
            v for k, v in by_name.items()
            if v != _AMBIGUOUS and k and k.replace(" ", "") == compact
        }
        if len(compact_matches) == 1:
            return next(iter(compact_matches))

    # Strict word-boundary prefix match, requiring both sides >= 4 chars and a unique symbol
    if len(n) >= 4:
        prefix_matches = {
            v for k, v in by_name.items()
            if v != _AMBIGUOUS and len(k) >= 4 and (n.startswith(k + " ") or k.startswith(n + " "))
        }
        if len(prefix_matches) == 1:
            return next(iter(prefix_matches))
    return ""


def is_ambiguous_symbol(stock: str, by_name: dict) -> bool:
    low = html.unescape(stock or "").lower().strip()
    n = norm_name(stock)
    if by_name.get(low) == _AMBIGUOUS or by_name.get(n) == _AMBIGUOUS:
        return True
    if len(n) >= 4:
        prefix_matches = {
            v for k, v in by_name.items()
            if v != _AMBIGUOUS and len(k) >= 4 and (n.startswith(k + " ") or k.startswith(n + " "))
        }
        return len(prefix_matches) > 1
    return False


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
        if token in NOISE_SYMBOL_STOPWORDS:
            continue
        if token.lower() in by_sym:
            return by_sym[token.lower()]
    return ""


def clean_stock(raw: str, by_name: dict = None, by_sym: dict = None) -> str:
    s = html.unescape(raw or "").strip()
    s = s.replace("’", "'").replace("‘", "'")
    s = re.sub(r"^(?:on|for|in)\s+", "", s, flags=re.I)
    s = re.sub(r"\s+(?:ltd|limited)\.?(?:\s+.*)?$", "", s, flags=re.I)
    s = re.sub(r"\s+(?:shares?|stock|target|with|post|after|ahead|says?|sees?|gets?|at|to)\b.*$", "", s, flags=re.I)
    s = re.sub(r"'s$", "", s, flags=re.I)
    s = s.strip(" .,:;-–—'\"")
    if not s or len(s) < 2 or len(s) > 45:
        return ""
    if re.fullmatch(r"[\d.,%\s]+", s):
        return ""
    # Allow real companies that start with digits (3M India, 360 ONE) or contain
    # words like "exchange" (IEX, MCX) when they directly resolve in Universe_Map.
    if by_name is not None and by_sym is not None and resolve_symbol(s, by_name, by_sym):
        return s
    if re.match(r"^\d", s) or JUNK_STOCK_RE.search(s):
        return ""
    return s


def _is_false_rating_match(clause: str, m: re.Match) -> bool:
    word = m.group(1).lower()
    before = clause[:m.start()]
    after = clause[m.end():]
    if word == "buy" and re.match(r"^\s+back\b", after, re.I):
        return True
    if word == "sell" and re.match(r"^[-\s]off\b", after, re.I):
        return True
    if word == "hold" and re.match(r"^\s+(?:on|steady|up|back|firm|onto)\b", after, re.I):
        return True
    if word == "add" and (re.search(r"\bvalue\s+$", before, re.I) or re.match(r"^\s+(?:more|to|on)\b", after, re.I)):
        return True
    return False


def extract_rating(clause: str) -> str:
    """Extract the resulting rating, handling 'from X to Y' transitions accurately."""
    m = RATING_FROM_TO_RE.search(clause)
    if m:
        return m.group(2)
    m = RATING_ACTION_TO_RE.search(clause)
    if m:
        return m.group(1)
    for match in RATING_RE.finditer(clause):
        if not _is_false_rating_match(clause, match):
            return match.group(1)
    return ""


def merge_continuation_clauses(raw_clauses: list) -> list:
    """
    Merge semicolon continuation fragments (e.g. ET's 'Buy X; target of Rs 500: Broker')
    back onto their preceding rating clause without merging distinct stock calls.
    """
    merged = []
    for c in raw_clauses:
        if merged and not extract_rating(c):
            merged[-1] = f"{merged[-1]}; {c}"
        else:
            merged.append(c)
    return merged


def _norm_brokerage_alias_key(name: str) -> str:
    s = html.unescape(name or "").lower().strip()
    s = re.sub(r"\b(?:limited|ltd|pvt|private|india)\b\.?", " ", s)
    s = re.sub(r"[^a-z0-9\s]", " ", s)
    return re.sub(r"\s+", " ", s).strip()


def canonical_brokerage(name: str) -> str:
    """Resolve brokerage aliases/abbreviations/legal names to a single canonical display name."""
    raw = (name or "").strip()
    if not raw:
        return ""
    key = _norm_brokerage_alias_key(raw)
    if key in BROKERAGE_ALIASES:
        return BROKERAGE_ALIASES[key]
    detected = detect_brokerage(raw)
    if detected:
        return detected
    return raw


def rating_to_bucket(raw_rating: str) -> str:
    low = normalize_rating_key(raw_rating)
    if low in {"high conviction outperform", "strong buy", "buy", "accumulate", "outperform", "overweight", "add"}:
        return "Buy/Bullish"
    if low in {"sell", "reduce", "underperform", "underweight"}:
        return "Sell/Reduce"
    if low in {"equal weight", "hold", "neutral", "market perform"}:
        return "Neutral/Hold"
    return ""


def _canonical_call_type(val: str) -> str:
    low = (val or "").strip().lower()
    if "initiat" in low:
        return "Initiation"
    if "upgrad" in low:
        return "Upgrade"
    if "downgrad" in low:
        return "Downgrade"
    if any(k in low for k in ("target", "rais", "hike", "cut", "lower", "revis", "lift", "trim")):
        return "Target Change"
    if any(k in low for k in ("maintain", "retain", "reiterat", "keep", "remain")):
        return "Reiterate"
    return "Note"


def _canonical_catalyst(val: str) -> str:
    low = (val or "").strip().lower()
    if any(k in low for k in ("earning", "q1", "q2", "q3", "q4", "fy", "result", "margin", "ebitda", "pat")):
        return "Earnings"
    if any(k in low for k in ("capex", "expansion", "capacity", "plant", "semiconductor")):
        return "Capex"
    if any(k in low for k in ("deal", "acquir", "merger", "m&a")):
        return "M&A"
    if any(k in low for k in ("order", "contract", "tender")):
        return "Order Win"
    if any(k in low for k in ("sebi", "rbi", "regulat", "notice", "audit")):
        return "Regulatory"
    if any(k in low for k in ("governance", "resign", "pledge")):
        return "Governance"
    return "Rating"


def _canonical_horizon(val: str, call_type: str, catalyst: str) -> str:
    low = (val or "").strip().lower()
    if low in {"trade", "invest", "both"}:
        return low.capitalize()
    if any(k in low for k in ("tactical", "intraday", "weekly", "short", "momentum")):
        return "Trade"
    if call_type == "Initiation" or catalyst in {"Capex", "M&A", "Governance"}:
        return "Invest"
    return "Both"


def compute_target_revision(new_target, prior_target):
    """
    Compute (Previous_Target_INR, Target_Delta_Pct, Revision_Type).
    Revision_Type is strictly one of: New | Raise | Cut | Maintain.
    """
    new_num = normalize_target_number(new_target)
    prior_num = normalize_target_number(prior_target)
    if prior_num is None:
        return "", "", "New"
    if new_num is None:
        return prior_num, "", "Maintain"
    delta_pct = round(((new_num - prior_num) / prior_num) * 100.0, 2)
    if abs(new_num - prior_num) < 1e-6:
        return prior_num, 0.0, "Maintain"
    if new_num > prior_num:
        return prior_num, delta_pct, "Raise"
    return prior_num, delta_pct, "Cut"


def fetch_nse_close_price(symbol: str, call_date: str = None, cache: dict = None):
    """
    Fetch static NSE daily close price via Yahoo Finance chart API for point-in-time
    storage in Call_Date_Close (column P). Returns float or "" on failure.
    """
    sym = (symbol or "").strip().upper()
    if not sym:
        return ""
    cache_key = (sym, call_date or "")
    if cache is not None and cache_key in cache:
        return cache[cache_key]
    url = YAHOO_CHART_URL_TEMPLATE.format(symbol=quote_plus(sym))
    headers = {"User-Agent": "Mozilla/5.0 (compatible; EquityTrackerBot/1.0)"}
    close_val = ""
    try:
        resp = requests.get(url, headers=headers, timeout=10)
        resp.raise_for_status()
        payload = resp.json()
        result = ((payload.get("chart") or {}).get("result") or [None])[0] or {}
        timestamps = result.get("timestamp") or []
        closes = (((result.get("indicators") or {}).get("quote") or [{}])[0]).get("close") or []
        bars = []
        for ts, px in zip(timestamps, closes):
            if px is None:
                continue
            num = normalize_target_number(px)
            if num is None:
                continue
            bar_date = datetime.fromtimestamp(ts, tz=timezone.utc).astimezone(IST).strftime("%Y-%m-%d")
            bars.append((bar_date, round(num, 2)))
        if bars:
            if call_date:
                eligible = [b for b in bars if b[0] <= call_date]
                close_val = eligible[-1][1] if eligible else bars[-1][1]
            else:
                close_val = bars[-1][1]
    except Exception as exc:
        print(f"Close price fetch warning ({sym}): {exc}")
        close_val = ""
    if cache is not None:
        cache[cache_key] = close_val
    return close_val


def _parse_gemini_json_text(text: str):
    raw = (text or "").strip()
    if raw.startswith("```"):
        raw = re.sub(r"^```(?:json)?\s*|\s*```$", "", raw, flags=re.I | re.S).strip()
    return json.loads(raw)


def validate_gemini_extraction(payload, title: str, tier: str, by_name: dict, by_sym: dict):
    """
    Validate strict Gemini JSON schema and verify stock resolves to a valid Universe_Map
    symbol with high confidence. Returns (parsed_dict, reason).
    """
    if not isinstance(payload, dict):
        return None, "Gemini: non-object JSON response"

    confidence = str(payload.get("confidence") or "").strip().lower()
    if confidence != "high":
        return None, f"Gemini: confidence={confidence or 'missing'} (requires high)"

    raw_sym = str(payload.get("nse_symbol") or "").strip().upper()
    raw_stock = str(payload.get("stock") or "").strip()
    resolved_sym = ""
    if raw_sym and raw_sym.lower() in by_sym:
        resolved_sym = by_sym[raw_sym.lower()]
    if not resolved_sym and raw_stock:
        candidate_sym = resolve_symbol(raw_stock, by_name, by_sym)
        if candidate_sym and candidate_sym.lower() in by_sym:
            resolved_sym = by_sym[candidate_sym.lower()]
    if not resolved_sym:
        return None, f"Gemini: unresolved or non-Universe_Map symbol ({raw_sym or raw_stock or 'blank'})"

    raw_brok = str(payload.get("brokerage") or "").strip()
    if not raw_brok or raw_brok.lower() in {"unknown", "n/a", "na", "none", "null"}:
        return None, "Gemini: missing brokerage"
    brok = canonical_brokerage(raw_brok)

    raw_rating = str(payload.get("raw_rating") or "").strip()
    bucket = rating_to_bucket(raw_rating)
    if not bucket:
        return None, f"Gemini: unrecognized rating ({raw_rating or 'blank'})"

    target_raw = payload.get("target_price_inr")
    target = ""
    if target_raw is not None and target_raw != "":
        parsed_t = normalize_target_number(target_raw)
        if parsed_t is None:
            return None, f"Gemini: invalid target_price_inr ({target_raw!r})"
        target = parsed_t

    call_type = _canonical_call_type(payload.get("call_type") or "")
    catalyst = _canonical_catalyst(payload.get("catalyst_type") or "")
    horizon = _canonical_horizon(payload.get("horizon_fit") or "", call_type, catalyst)

    return {
        "stock": raw_stock or resolved_sym,
        "symbol": resolved_sym,
        "brokerage": brok,
        "bucket": bucket,
        "raw_rating": raw_rating,
        "call_type": call_type,
        "target": target,
        "tier": tier,
        "horizon": horizon,
        "catalyst": catalyst,
        "note": title.strip(),
        "extraction_source": "gemini_fallback",
    }, "ok"


def _sanitize_gemini_error(resp, api_key: str = "", max_len: int = 240):
    """Extract (status_code, sanitized_snippet) from a Gemini error response without leaking keys."""
    status = getattr(resp, "status_code", None)
    raw = ""
    if resp is not None:
        try:
            err_json = resp.json()
            if isinstance(err_json, dict) and isinstance(err_json.get("error"), dict):
                err_obj = err_json["error"]
                err_status = str(err_obj.get("status") or "").strip()
                err_msg = str(err_obj.get("message") or "").strip()
                raw = f"{err_status}: {err_msg}" if (err_status and err_msg) else (err_msg or err_status)
        except Exception:
            raw = ""
        if not raw:
            raw = str(getattr(resp, "text", "") or "")
    snippet = re.sub(r"\s+", " ", raw).strip()
    if api_key:
        snippet = snippet.replace(api_key, "***")
    snippet = re.sub(r"(key=)[^&\s\"']+", r"\1***", snippet, flags=re.I)
    snippet = re.sub(r"AIza[A-Za-z0-9_-]{16,}", "***", snippet)
    if len(snippet) > max_len:
        snippet = snippet[: max_len - 3].rstrip() + "..."
    return status, snippet


def _should_retry_with_fallback_model(status, snippet: str) -> bool:
    if status == 404:
        return True
    if status == 400:
        low = (snippet or "").lower()
        return any(tok in low for tok in ("model", "not found", "not supported", "is deprecated"))
    return False


def _post_gemini_request(model_name: str, api_key: str, body: dict, timeout: int):
    url = GEMINI_API_URL_TEMPLATE.format(model=quote_plus(model_name))
    return requests.post(
        url,
        headers={"Content-Type": "application/json", "x-goog-api-key": api_key},
        json=body,
        timeout=timeout,
    )


def _env_nonneg_float(name: str, default: float) -> float:
    raw = (os.environ.get(name) or "").strip()
    if not raw:
        return default
    try:
        val = float(raw)
        return val if val >= 0 else default
    except ValueError:
        return default


def _env_nonneg_int(name: str, default: int) -> int:
    raw = (os.environ.get(name) or "").strip()
    if not raw:
        return default
    try:
        val = int(raw)
        return val if val >= 0 else default
    except ValueError:
        return default


def _env_pos_int(name: str, default: int) -> int:
    raw = (os.environ.get(name) or "").strip()
    if not raw:
        return default
    try:
        val = int(raw)
        return val if val >= 1 else default
    except ValueError:
        return default


def _is_hard_quota_429(status, snippet: str) -> bool:
    if status != 429:
        return False
    low = (snippet or "").lower()
    return any(tok in low for tok in ("resource_exhausted", "quota", "billing", "limit: 0", "per day"))


def _is_transient_gemini_error(status, snippet: str) -> bool:
    if status == 503:
        return True
    if status == 429 and not _is_hard_quota_429(status, snippet):
        return True
    return False


def _is_circuit_breaker_error(reason: str) -> bool:
    return bool(re.search(r"\bHTTPError\s+429\b", reason or ""))


def _compute_backoff_seconds(attempt: int, base: float, max_backoff: float, resp=None) -> float:
    headers = getattr(resp, "headers", None) or {}
    retry_after = None
    if isinstance(headers, dict):
        for k, v in headers.items():
            if str(k).lower() == "retry-after":
                try:
                    retry_after = float(str(v).strip())
                except ValueError:
                    retry_after = None
                break
    if retry_after is not None and retry_after >= 0:
        return min(max_backoff, retry_after)
    return min(max_backoff, base * (2 ** attempt) + random.uniform(0.0, 0.5))


def _sanitize_error_text(raw: str, api_key: str = "", max_len: int = 240) -> str:
    snippet = re.sub(r"\s+", " ", str(raw or "")).strip()
    if api_key:
        snippet = snippet.replace(api_key, "***")
    snippet = re.sub(r"(key=)[^&\s\"']+", r"\1***", snippet, flags=re.I)
    snippet = re.sub(r"AIza[A-Za-z0-9_-]{16,}", "***", snippet)
    if len(snippet) > max_len:
        snippet = snippet[: max_len - 3].rstrip() + "..."
    return snippet


def _call_gemini_json(
    prompt: str,
    response_schema: dict,
    api_key: str,
    model: str = None,
    timeout: int = 20,
    max_retries: int = None,
    backoff_base: float = None,
    max_backoff: float = None,
    sleep_fn=time.sleep,
):
    """
    Send a structured-JSON Gemini generateContent request using x-goog-api-key header.
    Falls back to FALLBACK_GEMINI_MODEL once if the primary model returns 404 or a
    model-unavailable 400 error. Fails fast on HTTP 429 RESOURCE_EXHAUSTED so the
    caller's circuit-breaker can halt further Gemini calls for the run; retries
    transient 503 / non-quota 429 errors with capped exponential backoff + jitter.
    Returns (parsed_json_or_None, error_reason_str).
    """
    primary_model = (model or os.environ.get("GEMINI_MODEL") or DEFAULT_GEMINI_MODEL).strip()
    fallback_model = (os.environ.get("GEMINI_FALLBACK_MODEL") or FALLBACK_GEMINI_MODEL).strip()
    retries = _env_nonneg_int("GEMINI_MAX_TRANSIENT_RETRIES", GEMINI_MAX_TRANSIENT_RETRIES) if max_retries is None else max(0, int(max_retries))
    base_delay = _env_nonneg_float("GEMINI_BACKOFF_BASE_SECONDS", GEMINI_BACKOFF_BASE_SECONDS) if backoff_base is None else max(0.0, float(backoff_base))
    cap_delay = _env_nonneg_float("GEMINI_MAX_BACKOFF_SECONDS", GEMINI_MAX_BACKOFF_SECONDS) if max_backoff is None else max(0.0, float(max_backoff))

    body = {
        "contents": [{"parts": [{"text": prompt}]}],
        "generationConfig": {
            "temperature": 0,
            "responseMimeType": "application/json",
            "responseSchema": response_schema,
        },
    }

    models_to_try = [primary_model]
    if fallback_model and fallback_model != primary_model:
        models_to_try.append(fallback_model)

    data = None
    for attempt_idx, model_name in enumerate(models_to_try):
        transient_attempt = 0
        switch_to_fallback = False
        while True:
            resp = None
            try:
                resp = _post_gemini_request(model_name, api_key, body, timeout)
                resp.raise_for_status()
                data = resp.json()
                break
            except Exception as exc:
                err_resp = getattr(exc, "response", None) or resp
                status, snippet = _sanitize_gemini_error(err_resp, api_key=api_key)
                is_http_err = status is not None or type(exc).__name__ == "HTTPError"
                if is_http_err:
                    can_fallback = (
                        attempt_idx == 0
                        and len(models_to_try) > 1
                        and _should_retry_with_fallback_model(status, snippet)
                    )
                    if can_fallback:
                        print(
                            f"Gemini fallback retry: model={model_name} HTTP {status or 'unknown'} "
                            f"({snippet or 'no body'}); retrying with {models_to_try[1]}."
                        )
                        switch_to_fallback = True
                        break
                    if _is_transient_gemini_error(status, snippet) and transient_attempt < retries:
                        delay = _compute_backoff_seconds(transient_attempt, base_delay, cap_delay, resp=err_resp)
                        transient_attempt += 1
                        print(
                            f"Gemini transient HTTP {status} (model={model_name}); "
                            f"backing off {delay:.2f}s (retry {transient_attempt}/{retries})."
                        )
                        if delay > 0:
                            sleep_fn(delay)
                        continue
                    status_label = f"HTTP {status}" if status is not None else "HTTPError"
                    detail = f": {snippet}" if snippet else ""
                    print(f"Gemini {status_label} (model={model_name}){detail}")
                    reason_status = f"HTTPError {status}" if status is not None else "HTTPError"
                    return None, f"Gemini error ({reason_status}{detail})"
                msg = _sanitize_error_text(str(exc), api_key=api_key, max_len=200)
                print(f"Gemini request error (model={model_name}, {type(exc).__name__}): {msg}")
                return None, f"Gemini error ({type(exc).__name__})"
        if not switch_to_fallback:
            break

    candidates = (data or {}).get("candidates") or []
    parts = ((candidates[0].get("content") or {}).get("parts") or []) if candidates else []
    text = "".join(p.get("text", "") for p in parts if isinstance(p, dict))
    if not text.strip():
        return None, "Gemini: empty response"
    try:
        payload = _parse_gemini_json_text(text)
    except Exception as exc:
        return None, f"Gemini error ({type(exc).__name__})"
    return payload, ""


def extract_call_with_gemini(
    title: str,
    tier: str,
    by_name: dict,
    by_sym: dict,
    api_key: str = None,
    model: str = None,
    timeout: int = 20,
    max_retries: int = None,
    backoff_base: float = None,
    max_backoff: float = None,
    sleep_fn=time.sleep,
):
    """
    Optional single-headline Gemini REST API fallback for headlines that fail primary
    regex parsing. Silently skipped (no network call, no crash) when GEMINI_API_KEY is unset.
    """
    key = (os.environ.get("GEMINI_API_KEY") if api_key is None else api_key) or ""
    key = key.strip()
    if not key:
        return None, "gemini_skipped_no_key"

    prompt = (
        "Extract a single Indian equity brokerage research call from this headline as strict JSON. "
        "If the headline is not a single brokerage rating call, or any required fact is unclear/missing, "
        "set confidence to 'low'. Never invent target prices or symbols. "
        "target_price_inr must be a number in INR or null.\n\n"
        f"Headline: {title}"
    )
    payload, err = _call_gemini_json(
        prompt,
        GEMINI_RESPONSE_SCHEMA,
        api_key=key,
        model=model,
        timeout=timeout,
        max_retries=max_retries,
        backoff_base=backoff_base,
        max_backoff=max_backoff,
        sleep_fn=sleep_fn,
    )
    if err:
        return None, err
    return validate_gemini_extraction(payload, title, tier, by_name, by_sym)


def _normalize_batch_items(items: list) -> list:
    normalized = []
    seen_ids = set()
    for idx, item in enumerate(items or []):
        if not isinstance(item, dict):
            continue
        raw_id = item.get("id", idx)
        if isinstance(raw_id, bool):
            item_id = idx
        elif isinstance(raw_id, int):
            item_id = raw_id
        elif isinstance(raw_id, str) and raw_id.strip().isdigit():
            item_id = int(raw_id.strip())
        else:
            item_id = idx
        while item_id in seen_ids:
            item_id += 1
        seen_ids.add(item_id)
        normalized.append((item_id, str(item.get("title") or ""), str(item.get("tier") or "T2")))
    return normalized


def _parse_gemini_batch_response(payload, normalized_items: list, by_name: dict, by_sym: dict):
    """
    Match a Gemini JSON array response back to input items by integer `id`.
    Returns (results_by_id, batch_error). Unknown extra IDs are ignored; duplicate or
    missing IDs fail individually without discarding valid items in the same batch.
    """
    if not isinstance(payload, list):
        err = "Gemini: non-array batch JSON response"
        return {item_id: (None, err) for item_id, _, _ in normalized_items}, err

    valid_ids = {item_id for item_id, _, _ in normalized_items}
    entries_by_id = {}
    duplicate_ids = set()

    for entry in payload:
        if not isinstance(entry, dict):
            continue
        raw_id = entry.get("id")
        if isinstance(raw_id, bool):
            continue
        if isinstance(raw_id, int):
            entry_id = raw_id
        elif isinstance(raw_id, str) and raw_id.strip().isdigit():
            entry_id = int(raw_id.strip())
        else:
            continue
        if entry_id not in valid_ids:
            continue
        if entry_id in entries_by_id or entry_id in duplicate_ids:
            entries_by_id.pop(entry_id, None)
            duplicate_ids.add(entry_id)
            continue
        entries_by_id[entry_id] = entry

    results = {}
    for item_id, title, tier in normalized_items:
        if item_id in duplicate_ids:
            results[item_id] = (None, "Gemini: duplicate item id in batch response")
        elif item_id not in entries_by_id:
            results[item_id] = (None, "Gemini: missing item id in batch response")
        else:
            results[item_id] = validate_gemini_extraction(
                entries_by_id[item_id], title, tier, by_name, by_sym
            )
    return results, ""


def extract_calls_batch_with_gemini(
    items: list,
    by_name: dict,
    by_sym: dict,
    api_key: str = None,
    model: str = None,
    timeout: int = 30,
    max_retries: int = None,
    backoff_base: float = None,
    max_backoff: float = None,
    sleep_fn=time.sleep,
):
    """
    Batched Gemini REST API fallback for multiple un-regexed headlines in a single call.
    Each entry in `items` is a dict with keys: `id` (int), `title` (str), optional `tier` (str).
    Returns (results_by_id, batch_error) where results_by_id maps `id` -> (parsed_or_None, reason).
    Silently skipped (no network call, no crash) when GEMINI_API_KEY is unset.
    """
    normalized_items = _normalize_batch_items(items)
    if not normalized_items:
        return {}, ""

    key = (os.environ.get("GEMINI_API_KEY") if api_key is None else api_key) or ""
    key = key.strip()
    if not key:
        return {item_id: (None, "gemini_skipped_no_key") for item_id, _, _ in normalized_items}, "gemini_skipped_no_key"

    payload_items = [
        {"id": item_id, "headline": title}
        for item_id, title, _ in normalized_items
    ]
    prompt = (
        "Extract Indian equity brokerage research calls from the JSON list of headlines below. "
        "Return a JSON array with one object per input headline, keeping the exact matching integer `id`. "
        "For each item: if it is not a single brokerage rating call, or any required fact is unclear/missing, "
        "set confidence to 'low'. Never invent target prices or symbols. "
        "target_price_inr must be a number in INR or null.\n\n"
        f"Headlines:\n{json.dumps(payload_items, ensure_ascii=False)}"
    )
    payload, err = _call_gemini_json(
        prompt,
        GEMINI_BATCH_RESPONSE_SCHEMA,
        api_key=key,
        model=model,
        timeout=timeout,
        max_retries=max_retries,
        backoff_base=backoff_base,
        max_backoff=max_backoff,
        sleep_fn=sleep_fn,
    )
    if err:
        return {item_id: (None, err) for item_id, _, _ in normalized_items}, err
    return _parse_gemini_batch_response(payload, normalized_items, by_name, by_sym)


def parse_clause(clause: str, full_title: str, tier: str, by_name: dict, by_sym: dict):
    brokerage = detect_brokerage(clause) or detect_brokerage(full_title)
    if not brokerage:
        return None
    brokerage = canonical_brokerage(brokerage)

    raw_rating = extract_rating(clause)
    if not raw_rating:
        return None
    bucket = rating_to_bucket(raw_rating)
    if not bucket:
        return None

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

    target = parse_target(clause)

    stock = ""
    sm = re.search(r"\b(?:on|for)\s+([A-Za-z0-9 &'’‘.()-]+?)(?:,|;|\s+target|\s+with|\s+post|\s+after|\s+at|\s+tp\b|$)", clause, re.I)
    if sm:
        stock = clean_stock(sm.group(1), by_name, by_sym)

    if not stock:
        sm2 = re.search(
            r"\b(?:upgrades?|downgrades?|initiates?(?:\s+coverage)?(?:\s+on)?|backs?)\s+"
            r"([A-Za-z0-9 &'’‘.()-]+?)\s+(?:from\s+.+?\s+)?to\s+",
            clause,
            re.I,
        )
        if sm2:
            stock = clean_stock(sm2.group(1), by_name, by_sym)

    if not stock:
        sm3 = re.search(rf"{re.escape(raw_rating)}\s+([A-Za-z0-9 &'’‘.()-]+?)(?:,|;|\s+target|\s+with|:|$)", clause, re.I)
        if sm3:
            stock = clean_stock(sm3.group(1), by_name, by_sym)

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
        "extraction_source": "regex",
    }


def diagnose_unmatched_headline(title: str, by_name: dict, by_sym: dict) -> str:
    clean = PUBLISHER_SUFFIX_RE.sub("", html.unescape(title)).strip()
    if not detect_brokerage(clean):
        return "Missing brokerage"
    if not extract_rating(clean):
        return "Missing rating"
    sm = re.search(r"\b(?:on|for|upgrades?|downgrades?)\s+([A-Za-z0-9 &'’‘.()-]+?)(?:,|;|\s+to\b|\s+target|\s+with|:|$)", clean, re.I)
    if sm:
        candidate = clean_stock(sm.group(1), by_name, by_sym)
        if candidate and is_ambiguous_symbol(candidate, by_name):
            return f"Ambiguous symbol match ({candidate})"
    return "Unmatched symbol (possible name variation or outside Nifty 500)"


def parse_headline(title: str, tier: str, by_name: dict, by_sym: dict):
    clean = PUBLISHER_SUFFIX_RE.sub("", html.unescape(title)).strip()
    clean = re.sub(r"^buy,\s*sell\s*(?:or|/)\s*hold\s*:\s*", "", clean, flags=re.I)

    raw_clauses = [c.strip() for c in clean.split(";") if c.strip()]
    clauses = merge_continuation_clauses(raw_clauses)
    results = []
    for clause in clauses:
        parsed = parse_clause(clause, clean, tier, by_name, by_sym)
        if parsed:
            results.append(parsed)
    return results


def canonical_entity_key(sym: str, stock: str, by_name: dict, by_sym: dict) -> str:
    for candidate in (sym, stock):
        c = (candidate or "").strip()
        if not c:
            continue
        resolved = resolve_symbol(c, by_name, by_sym)
        if resolved:
            return resolved.lower()
    return (sym or stock or "").strip().lower()


def canonical_brokerage_key(brokerage: str) -> str:
    return canonical_brokerage(brokerage).lower()


def build_calls_log_row(
    date_str: str,
    parsed: dict,
    link: str,
    call_date_close="",
    previous_target="",
    target_delta_pct="",
    revision_type="New",
) -> list:
    """
    Build a 20-column Calls_Log row preserving existing A:O (0..14) identically and
    appending institutional metadata in P:T (15..19).
    """
    return [
        # Existing A:O (0..14) — exact column order preserved
        date_str,
        parsed["stock"],
        parsed["symbol"],
        canonical_brokerage(parsed["brokerage"]),
        parsed["bucket"],
        parsed["raw_rating"],
        parsed["call_type"],
        parsed["target"],
        "",  # I: CMP_At_Call (GOOGLEFINANCE formula added after sort)
        "",  # J: Implied_Upside_% (formula added after sort)
        parsed["tier"],
        parsed["horizon"],
        parsed["catalyst"],
        parsed["note"],
        link,
        # Append-only P:T (15..19)
        call_date_close,
        previous_target,
        target_delta_pct,
        revision_type,
        parsed.get("extraction_source", "regex"),
    ]


def build_target_history(existing_calls: list, by_name: dict, by_sym: dict) -> dict:
    """
    Build {(canonical_entity_key, canonical_brokerage_key): [(date_str, target_float), ...]}
    sorted chronologically ascending from existing Calls_Log rows.
    """
    history = {}
    for r in existing_calls:
        d_norm = normalize_sheet_date(r[0]) if len(r) >= 1 else ""
        stock_raw = str(r[1]).strip() if len(r) >= 2 else ""
        sym_raw = str(r[2]).strip() if len(r) >= 3 else ""
        brok_raw = str(r[3]).strip() if len(r) >= 4 else ""
        target_num = normalize_target_number(r[7]) if len(r) >= 8 else None
        if not d_norm or not (stock_raw or sym_raw) or not brok_raw or target_num is None:
            continue
        ek = canonical_entity_key(sym_raw, stock_raw, by_name, by_sym)
        bk = canonical_brokerage_key(brok_raw)
        history.setdefault((ek, bk), []).append((d_norm, target_num))
    for pair in history:
        history[pair].sort(key=lambda item: item[0])
    return history


def apply_revision_tracking(new_calls: list, target_history: dict, by_name: dict, by_sym: dict):
    """
    Populate Q:S (Previous_Target_INR, Target_Delta_Pct, Revision_Type) in chronological
    order across new_calls against historical (entity, brokerage) targets.
    Also mutates a local copy of history so multiple new calls on sequential dates chain cleanly.
    """
    local_history = {k: list(v) for k, v in target_history.items()}
    ordered = sorted(enumerate(new_calls), key=lambda pair: (pair[1][0] if pair[1] else "", pair[0]))
    for _, row in ordered:
        while len(row) < CALLS_LOG_COLS:
            row.append("")
        d_norm = normalize_sheet_date(row[0])
        ek = canonical_entity_key(str(row[2]), str(row[1]), by_name, by_sym)
        bk = canonical_brokerage_key(str(row[3]))
        pair_hist = local_history.get((ek, bk), [])
        prior_candidates = [item for item in pair_hist if not d_norm or item[0] <= d_norm]
        prior_target = prior_candidates[-1][1] if prior_candidates else None
        prev_t, delta_pct, rev_type = compute_target_revision(row[7], prior_target)
        row[16] = prev_t
        row[17] = delta_pct
        row[18] = rev_type
        new_num = normalize_target_number(row[7])
        if new_num is not None and d_norm:
            local_history.setdefault((ek, bk), []).append((d_norm, new_num))
            local_history[(ek, bk)].sort(key=lambda item: item[0])


def ensure_calls_log_extra_headers(ws_calls, existing_header: list):
    """
    Safely write P1:T1 headers only if those cells are blank (or already match).
    Never modifies A1:O1 or overwrites custom user headers in P1:T1.
    """
    if not existing_header or not any(str(c).strip() for c in existing_header):
        return
    padded = list(existing_header) + [""] * max(0, CALLS_LOG_COLS - len(existing_header))
    current_extra = [str(c).strip() for c in padded[CALLS_LOG_BASE_COLS:CALLS_LOG_COLS]]
    if current_extra == CALLS_LOG_EXTRA_HEADERS:
        return
    conflicts = [
        (col_idx_to_letter(CALLS_LOG_BASE_COLS + i + 1), cur, exp)
        for i, (cur, exp) in enumerate(zip(current_extra, CALLS_LOG_EXTRA_HEADERS))
        if cur and cur != exp
    ]
    if conflicts:
        print(f"Calls_Log header note: leaving existing P1:T1 headers untouched (found custom values: {conflicts}).")
        return
    start_col = col_idx_to_letter(CALLS_LOG_BASE_COLS + 1)
    end_col = col_idx_to_letter(CALLS_LOG_COLS)
    ws_calls.update(
        range_name=f"{start_col}1:{end_col}1",
        values=[CALLS_LOG_EXTRA_HEADERS],
        value_input_option="USER_ENTERED",
    )
    print(f"Initialized append-only Calls_Log headers in {start_col}1:{end_col}1.")


def _is_richer_call(new_row: list, existing_row: list) -> bool:
    """Return True if a same-day call row contains more detail than an existing buffered row."""
    new_has_target = normalize_target_number(new_row[7]) is not None
    old_has_target = normalize_target_number(existing_row[7]) is not None
    if new_has_target and not old_has_target:
        return True
    if old_has_target and not new_has_target:
        return False
    return CALL_TYPE_RANK.get(new_row[6], 0) > CALL_TYPE_RANK.get(existing_row[6], 0)


def safe_merge_sort_write(
    sh,
    ws,
    expected_existing_count: int,
    new_rows: list,
    min_cols: int,
    label: str,
    value_render_option: str = "FORMATTED_VALUE",
    post_process=None,
    formula_cols: set = None,
    format_cols: int = None,
):
    """
    Re-reads the worksheet, verifies row count did not shrink unexpectedly, merges
    new_rows, sorts descending by normalized date, and writes once. Falls back to
    append_rows (never overwriting existing data) if the re-read looks truncated/empty.
    """
    sanitized_new = [sanitize_row(r, formula_cols=formula_cols) for r in new_rows]
    fresh_all = ws.get_all_values(value_render_option=value_render_option)
    if not fresh_all or not any(str(c).strip() for c in fresh_all[0]):
        print(f"{label} safety warning: header row missing/empty on re-read; appending without overwrite.")
        ws.append_rows(sanitized_new, value_input_option="USER_ENTERED")
        return

    fresh_body = fresh_all[1:]
    if len(fresh_body) < expected_existing_count:
        print(
            f"{label} safety warning: re-read returned {len(fresh_body)} rows "
            f"(expected >= {expected_existing_count}); appending without overwrite."
        )
        ws.append_rows(sanitized_new, value_input_option="USER_ENTERED")
        return

    merged = list(fresh_body) + sanitized_new
    if len(merged) < len(fresh_body):
        print(f"{label} safety warning: merged row count shrank; aborting write.")
        return

    for r in merged:
        if r:
            norm_d = normalize_sheet_date(r[0])
            if norm_d:
                r[0] = norm_d

    body = sorted(merged, key=lambda x: (x[0] if x else ""), reverse=True)
    max_width = max([min_cols] + [len(r) for r in body])
    for r in body:
        while len(r) < max_width:
            r.append("")

    if post_process is not None:
        post_process(body)

    last_row = len(body) + 1
    end_col = col_idx_to_letter(max_width)
    ws.update(
        range_name=f"A2:{end_col}{last_row}",
        values=body,
        value_input_option="USER_ENTERED",
    )
    inherit_row_formatting(sh, ws, last_row, format_cols if format_cols is not None else min_cols)
    print(f"Synced {len(new_rows)} new rows to {label} ({len(body)} total), sorted, and preserved formatting.")


def _apply_calls_formulas(body: list):
    """Refresh live GOOGLEFINANCE formulas in I:J while preserving static CMP_At_Call and Call_Date_Close."""
    for idx, r in enumerate(body, start=2):
        cmp_val = r[8]
        if cmp_val == "" or (isinstance(cmp_val, str) and cmp_val.startswith("=")):
            r[8] = f'=IF(C{idx}="", "", IFERROR(GOOGLEFINANCE("NSE:"&C{idx}, "price"), ""))'
        upside_val = r[9]
        if upside_val == "" or (isinstance(upside_val, str) and upside_val.startswith("=")):
            r[9] = f'=IF(AND(ISNUMBER(H{idx}), ISNUMBER(I{idx}), I{idx}>0), (H{idx}-I{idx})/I{idx}, "")'


def _build_dedup_state(existing_calls: list, by_name: dict, by_sym: dict):
    date_keys = set()
    call_keys = set()
    blank_target_dates = {}
    existing_links = set()
    audit_missing_sym = 0
    audit_bad_target = 0

    for r in existing_calls:
        d_norm = normalize_sheet_date(r[0]) if len(r) >= 1 else ""
        stock_raw = str(r[1]).strip() if len(r) >= 2 else ""
        sym_raw = str(r[2]).strip() if len(r) >= 3 else ""
        brok_raw = str(r[3]).strip() if len(r) >= 4 else ""
        rating_raw = str(r[5]).strip() if len(r) >= 6 else ""
        target_raw = r[7] if len(r) >= 8 else ""
        link_raw = str(r[14]).strip().lower() if len(r) >= 15 else ""

        if stock_raw and not sym_raw:
            audit_missing_sym += 1
        if str(target_raw).strip() and normalize_target_number(target_raw) is None:
            audit_bad_target += 1

        if link_raw:
            existing_links.add(normalize_url(link_raw))
        if not (stock_raw or sym_raw) or not brok_raw:
            continue

        ek = canonical_entity_key(sym_raw, stock_raw, by_name, by_sym)
        bk = canonical_brokerage_key(brok_raw)
        if d_norm:
            date_keys.add(f"{d_norm}|{ek}|{bk}")
        if rating_raw:
            rk = normalize_rating_key(rating_raw)
            tk = normalize_target_key(target_raw)
            if tk:
                call_keys.add(f"{ek}|{bk}|{rk}|{tk}")
            elif d_norm:
                blank_target_dates.setdefault((ek, bk, rk), []).append(d_norm)

    return date_keys, call_keys, blank_target_dates, existing_links, audit_missing_sym, audit_bad_target


def reprocess_review_rows(
    review_rows: list,
    by_name: dict,
    by_sym: dict,
    existing_calls: list = None,
    api_key: str = None,
    tier: str = "T2",
    max_gemini_calls: int = MAX_GEMINI_FALLBACK_PER_RUN,
    batch_size: int = None,
    price_fetcher=None,
    pacing_seconds: float = None,
    sleep_fn=time.sleep,
) -> dict:
    """
    Pure helper to test/reprocess existing Pending Review_Queue rows with regex first,
    then optional batched Gemini fallback (skipped silently if api_key/GEMINI_API_KEY is unset).
    Returns {"promoted": [...], "resolved_indices": [...], "remaining": [...], "gemini_used": int, ...}.
    Never mutates Google Sheets.
    """
    existing_calls = existing_calls or []
    target_history = build_target_history(existing_calls, by_name, by_sym)
    date_keys, call_keys, blank_target_dates, existing_links, _, _ = _build_dedup_state(
        existing_calls, by_name, by_sym
    )
    gemini_used = 0
    skipped_stale = 0
    skipped_non_nse = 0
    skipped_circuit_open = 0
    circuit_open = False
    pace = _env_nonneg_float("GEMINI_MIN_CALL_INTERVAL_SECONDS", GEMINI_MIN_CALL_INTERVAL_SECONDS) if pacing_seconds is None else max(0.0, float(pacing_seconds))
    eff_batch_size = _env_pos_int("GEMINI_BATCH_SIZE", DEFAULT_GEMINI_BATCH_SIZE) if batch_size is None else max(1, int(batch_size))
    now_ist = datetime.now(IST)
    promoted = []
    resolved_indices = []
    remaining = []
    pending_gemini_items = []
    buffered_by_date_key = {}

    effective_key = (os.environ.get("GEMINI_API_KEY") if api_key is None else api_key) or ""
    effective_key = effective_key.strip()

    def _promote_parsed_list(idx: int, date_str: str, link: str, parsed_list: list):
        link_key = normalize_url(link)
        row_promoted = False
        for parsed in parsed_list:
            id_key = canonical_entity_key(parsed["symbol"], parsed["stock"], by_name, by_sym)
            bk = canonical_brokerage_key(parsed["brokerage"])
            rk = normalize_rating_key(parsed["raw_rating"])
            tk = normalize_target_key(parsed["target"])
            dk = f"{date_str}|{id_key}|{bk}"
            ck = f"{id_key}|{bk}|{rk}|{tk}"

            close_px = ""
            if price_fetcher is not None:
                close_px = price_fetcher(parsed["symbol"], date_str)
            row = build_calls_log_row(date_str, parsed, link, call_date_close=close_px)

            if dk in buffered_by_date_key:
                buf_idx = buffered_by_date_key[dk]
                if _is_richer_call(row, promoted[buf_idx]):
                    promoted[buf_idx] = row
                    if tk:
                        call_keys.add(ck)
                row_promoted = True
                continue
            if dk in date_keys or (link_key and link_key in existing_links):
                row_promoted = True
                continue
            if tk and ck in call_keys:
                row_promoted = True
                continue
            if not tk:
                prior_dates = blank_target_dates.get((id_key, bk, rk), [])
                try:
                    cur_dt = datetime.strptime(date_str, "%Y-%m-%d").date()
                    if any(
                        abs((cur_dt - datetime.strptime(pd, "%Y-%m-%d").date()).days) <= BLANK_TARGET_DEDUP_DAYS
                        for pd in prior_dates
                    ):
                        row_promoted = True
                        continue
                except ValueError:
                    pass

            date_keys.add(dk)
            if link_key:
                existing_links.add(link_key)
            if tk:
                call_keys.add(ck)
            else:
                blank_target_dates.setdefault((id_key, bk, rk), []).append(date_str)
            buffered_by_date_key[dk] = len(promoted)
            promoted.append(row)
            row_promoted = True

        if row_promoted:
            resolved_indices.append(idx)

    for idx, r in enumerate(review_rows):
        if len(r) < 2:
            continue
        date_str = normalize_sheet_date(r[0]) or now_ist.strftime("%Y-%m-%d")
        title = html.unescape(str(r[1]).strip())
        link = str(r[2]).strip() if len(r) >= 3 else ""
        reason = str(r[3]).strip() if len(r) >= 4 else ""
        status = str(r[4]).strip() if len(r) >= 5 else "Pending"
        if not title or status.lower() != "pending":
            continue
        if reason.lower().startswith("index rebalance"):
            remaining.append({"index": idx, "title": title, "reason": reason})
            continue

        parsed_list = parse_headline(title, tier, by_name, by_sym)
        if parsed_list:
            _promote_parsed_list(idx, date_str, link, parsed_list)
            continue

        if effective_key:
            prefilter = gemini_prefilter_reason(
                title, date_str=date_str, date_ok=True, raw_pub="", now_ist=now_ist
            )
            if prefilter:
                if prefilter == "stale_or_bad_pubdate":
                    skipped_stale += 1
                else:
                    skipped_non_nse += 1
                combined_reason = reason or diagnose_unmatched_headline(title, by_name, by_sym)
                remaining.append({"index": idx, "title": title, "reason": f"{combined_reason} | Gemini skipped ({prefilter})"})
            else:
                pending_gemini_items.append({
                    "id": idx,
                    "index": idx,
                    "date_str": date_str,
                    "title": title,
                    "link": link,
                    "tier": tier,
                    "reason": reason or diagnose_unmatched_headline(title, by_name, by_sym),
                })
        else:
            combined_reason = reason or diagnose_unmatched_headline(title, by_name, by_sym)
            remaining.append({"index": idx, "title": title, "reason": combined_reason})

    for start in range(0, len(pending_gemini_items), eff_batch_size):
        batch = pending_gemini_items[start : start + eff_batch_size]
        if circuit_open:
            skipped_circuit_open += len(batch)
            for item in batch:
                remaining.append({
                    "index": item["index"],
                    "title": item["title"],
                    "reason": f"{item['reason']} | Gemini skipped (circuit_breaker_open)",
                })
            continue
        if gemini_used >= max_gemini_calls:
            for item in batch:
                remaining.append({
                    "index": item["index"],
                    "title": item["title"],
                    "reason": f"{item['reason']} | gemini_budget_reached",
                })
            continue
        if gemini_used > 0 and pace > 0:
            sleep_fn(pace)
        gemini_used += 1
        batch_results, batch_error = extract_calls_batch_with_gemini(
            batch,
            by_name,
            by_sym,
            api_key=effective_key,
            sleep_fn=sleep_fn,
        )
        if _is_circuit_breaker_error(batch_error):
            circuit_open = True
            print("Gemini circuit-breaker OPEN (HTTP 429): skipping remaining Gemini fallback calls for this run.")
        for item in batch:
            gem_parsed, gem_reason = batch_results.get(
                item["id"], (None, batch_error or "Gemini: missing item id in batch response")
            )
            if gem_parsed:
                _promote_parsed_list(item["index"], item["date_str"], item["link"], [gem_parsed])
            else:
                combined_reason = item["reason"]
                if gem_reason and gem_reason != "gemini_skipped_no_key":
                    combined_reason = f"{combined_reason} | {gem_reason}"
                remaining.append({"index": item["index"], "title": item["title"], "reason": combined_reason})

    resolved_indices.sort()
    remaining.sort(key=lambda item: item["index"])

    if promoted:
        apply_revision_tracking(promoted, target_history, by_name, by_sym)

    return {
        "promoted": promoted,
        "resolved_indices": resolved_indices,
        "remaining": remaining,
        "gemini_used": gemini_used,
        "skipped_stale": skipped_stale,
        "skipped_non_nse": skipped_non_nse,
        "skipped_circuit_open": skipped_circuit_open,
        "circuit_open": circuit_open,
    }


def _open_sheets():
    creds_info = json.loads(os.environ["GCP_SERVICE_ACCOUNT_JSON"])
    scopes = ["https://www.googleapis.com/auth/spreadsheets"]
    creds = Credentials.from_service_account_info(creds_info, scopes=scopes)
    gc = gspread.authorize(creds)
    sh = gc.open_by_key(os.environ["GSHEET_ID"])
    return (
        sh,
        sh.worksheet("Calls_Log"),
        sh.worksheet("Review_Queue"),
        sh.worksheet("Noise_Meter"),
        sh.worksheet("Universe_Map"),
    )


def run_reprocess_review(apply_changes: bool = False):
    sh, ws_calls, ws_review, _, ws_universe = _open_sheets()
    by_name, by_sym = load_universe(ws_universe)
    if not by_sym:
        raise RuntimeError("Universe_Map is empty; aborting --reprocess-review.")
    existing_calls_all = ws_calls.get_all_values(value_render_option="FORMULA")
    existing_calls = existing_calls_all[1:] if existing_calls_all else []
    existing_review_all = ws_review.get_all_values()
    existing_review = existing_review_all[1:] if existing_review_all else []

    price_cache = {}
    fetcher = (lambda sym, d: fetch_nse_close_price(sym, d, cache=price_cache)) if apply_changes else None
    result = reprocess_review_rows(
        existing_review,
        by_name,
        by_sym,
        existing_calls=existing_calls,
        price_fetcher=fetcher,
    )
    print(
        f"Review_Queue reprocess ({'APPLY' if apply_changes else 'DRY-RUN'}): "
        f"{len(result['promoted'])} call(s) matched, "
        f"{len(result['resolved_indices'])} review row(s) resolvable, "
        f"{len(result['remaining'])} remaining, "
        f"{result['gemini_used']} Gemini call(s)."
    )
    if not apply_changes:
        print(json.dumps({
            "dry_run": True,
            "promoted_preview": [
                {
                    "date": r[0],
                    "stock": r[1],
                    "symbol": r[2],
                    "brokerage": r[3],
                    "rating": r[5],
                    "target": r[7],
                    "revision_type": r[18],
                    "source": r[19],
                }
                for r in result["promoted"]
            ],
            "remaining_count": len(result["remaining"]),
            "remaining_preview": result["remaining"][:20],
        }, indent=2))
        return

    if result["promoted"]:
        ensure_calls_log_extra_headers(ws_calls, existing_calls_all[0] if existing_calls_all else [])
        safe_merge_sort_write(
            sh,
            ws_calls,
            expected_existing_count=len(existing_calls),
            new_rows=result["promoted"],
            min_cols=CALLS_LOG_COLS,
            label="Calls_Log",
            value_render_option="FORMULA",
            post_process=_apply_calls_formulas,
            format_cols=CALLS_LOG_BASE_COLS,
        )
    if result["resolved_indices"] and existing_review_all:
        updated_review = [list(r) for r in existing_review]
        for idx in result["resolved_indices"]:
            while len(updated_review[idx]) < 5:
                updated_review[idx].append("")
            updated_review[idx][4] = "Resolved"
        last_row = len(updated_review) + 1
        ws_review.update(
            range_name=f"A2:E{last_row}",
            values=[r[:5] for r in updated_review],
            value_input_option="USER_ENTERED",
        )
        print(f"Marked {len(result['resolved_indices'])} Review_Queue row(s) as Resolved.")


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description="Fetch, parse, and sync NSE brokerage calls.")
    parser.add_argument(
        "--reprocess-review",
        action="store_true",
        help="Reprocess Pending Review_Queue rows (dry-run by default unless --apply is passed).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Run --reprocess-review without modifying live Google Sheets.",
    )
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Explicitly apply --reprocess-review promotions to live Google Sheets.",
    )
    return parser.parse_args(argv)


def main(argv=None):
    args = parse_args(argv)
    if args.reprocess_review:
        apply_changes = bool(args.apply and not args.dry_run)
        run_reprocess_review(apply_changes=apply_changes)
        return

    sh, ws_calls, ws_review, ws_noise, ws_universe = _open_sheets()

    existing_review_all = ws_review.get_all_values()
    existing_review = existing_review_all[1:] if existing_review_all else []
    review_headlines = {r[1].lower().strip() for r in existing_review if len(r) >= 2 and r[1].strip()}

    new_calls, new_reviews, new_noise, snapshot = [], [], [], []

    # 1. Auto-sync Nifty 500 Universe_Map & log any rebalance diff (Added/Removed/Renamed)
    sync_nifty500_universe(sh, ws_universe, review_headlines, new_reviews)

    by_name, by_sym = load_universe(ws_universe)
    if not by_sym:
        raise RuntimeError("Universe_Map is empty; aborting to avoid misclassifying calls and flooding Review_Queue.")

    existing_calls_all = ws_calls.get_all_values(value_render_option="FORMULA")
    existing_calls = existing_calls_all[1:] if existing_calls_all else []

    (
        date_keys,
        call_keys,
        blank_target_dates,
        existing_links,
        audit_missing_sym,
        audit_bad_target,
    ) = _build_dedup_state(existing_calls, by_name, by_sym)
    target_history = build_target_history(existing_calls, by_name, by_sym)

    if audit_missing_sym or audit_bad_target:
        print(f"Calls_Log audit note: {audit_missing_sym} rows missing NSE_Symbol, {audit_bad_target} rows with malformed Target.")

    existing_noise_all = ws_noise.get_all_values()
    existing_noise = existing_noise_all[1:] if existing_noise_all else []
    noise_keys = {
        f"{normalize_sheet_date(r[0])}|{r[4].lower().strip()}"
        for r in existing_noise
        if len(r) >= 5 and r[4].strip()
    }

    now_ist = datetime.now(IST)
    headers = RSS_REQUEST_HEADERS
    rss_max_age_days = _env_nonneg_int("RSS_MAX_ITEM_AGE_DAYS", RSS_MAX_ITEM_AGE_DAYS)
    feeds_succeeded = 0
    feeds_failed = 0
    feed_errors = []
    items_seen = 0
    date_parse_failures = 0
    rss_skipped_stale = 0
    rss_skipped_dup_url = 0
    seen_rss_urls = set()
    gemini_api_key = (os.environ.get("GEMINI_API_KEY") or "").strip()
    raw_gemini_max = (os.environ.get("GEMINI_MAX_CALLS_PER_RUN") or "").strip()
    gemini_max_calls = int(raw_gemini_max) if raw_gemini_max.isdigit() else MAX_GEMINI_FALLBACK_PER_RUN
    gemini_batch_size = _env_pos_int("GEMINI_BATCH_SIZE", DEFAULT_GEMINI_BATCH_SIZE)
    gemini_calls_used = 0
    gemini_promoted = 0
    gemini_skipped_stale = 0
    gemini_skipped_non_nse = 0
    gemini_skipped_circuit_open = 0
    gemini_circuit_open = False
    gemini_pace_seconds = _env_nonneg_float("GEMINI_MIN_CALL_INTERVAL_SECONDS", GEMINI_MIN_CALL_INTERVAL_SECONDS)
    close_price_cache = {}
    buffered_by_date_key = {}  # dk -> index in new_calls
    pending_gemini_items = []
    queued_gemini_headlines = set()

    def _append_review_row(date_str: str, title: str, link: str, gemini_reason: str = "", base_reason: str = ""):
        hk = title.lower().strip()
        if hk in review_headlines:
            return
        review_headlines.add(hk)
        reason = base_reason or diagnose_unmatched_headline(title, by_name, by_sym)
        if gemini_reason and gemini_reason != "gemini_skipped_no_key":
            reason = f"{reason} | {gemini_reason}"
        new_reviews.append([date_str, title, link, reason, "Pending"])

    def _buffer_parsed_calls(parsed_list: list, date_str: str, link: str) -> bool:
        link_key = normalize_url(link)
        added_or_updated = False
        for parsed in parsed_list:
            id_key = canonical_entity_key(parsed["symbol"], parsed["stock"], by_name, by_sym)
            bk = canonical_brokerage_key(parsed["brokerage"])
            rk = normalize_rating_key(parsed["raw_rating"])
            tk = normalize_target_key(parsed["target"])
            dk = f"{date_str}|{id_key}|{bk}"
            ck = f"{id_key}|{bk}|{rk}|{tk}"

            row = build_calls_log_row(date_str, parsed, link)

            if dk in buffered_by_date_key:
                buf_idx = buffered_by_date_key[dk]
                if _is_richer_call(row, new_calls[buf_idx]):
                    new_calls[buf_idx] = row
                    snapshot[buf_idx] = row
                    if tk:
                        call_keys.add(ck)
                    added_or_updated = True
                continue

            if dk in date_keys:
                continue
            if link_key and link_key in existing_links:
                continue
            if tk:
                if ck in call_keys:
                    continue
            else:
                prior_dates = blank_target_dates.get((id_key, bk, rk), [])
                is_recent_dup = False
                try:
                    cur_dt = datetime.strptime(date_str, "%Y-%m-%d").date()
                    for pd in prior_dates:
                        try:
                            if abs((cur_dt - datetime.strptime(pd, "%Y-%m-%d").date()).days) <= BLANK_TARGET_DEDUP_DAYS:
                                is_recent_dup = True
                                break
                        except ValueError:
                            continue
                except ValueError:
                    pass
                if is_recent_dup:
                    continue

            date_keys.add(dk)
            if link_key:
                existing_links.add(link_key)
            if tk:
                call_keys.add(ck)
            else:
                blank_target_dates.setdefault((id_key, bk, rk), []).append(date_str)

            buffered_by_date_key[dk] = len(new_calls)
            new_calls.append(row)
            snapshot.append(row)
            added_or_updated = True
        return added_or_updated

    for source_name, tier, url in FEEDS:
        try:
            resp = requests.get(url, headers=headers, timeout=20)
            resp.raise_for_status()
            root = ET.fromstring(resp.content)
            channel = root.find("./channel")
            if channel is None:
                raise ValueError("RSS XML missing <channel> element")
            feeds_succeeded += 1

            for item in channel.findall("item"):
                items_seen += 1
                title = html.unescape((item.findtext("title") or "").strip())
                link = (item.findtext("link") or "").strip()
                pub = (item.findtext("pubDate") or "").strip()
                if not title or EXCLUDE_RE.search(title):
                    continue
                date_str, date_ok = parse_pub_date(pub, now_ist)
                if not date_ok:
                    date_parse_failures += 1
                if not is_rss_item_fresh(date_str, date_ok=date_ok, now_ist=now_ist, max_age_days=rss_max_age_days):
                    rss_skipped_stale += 1
                    continue
                norm_url = normalize_url(link)
                if norm_url:
                    if norm_url in seen_rss_urls:
                        rss_skipped_dup_url += 1
                        continue
                    seen_rss_urls.add(norm_url)

                parsed_list = parse_headline(title, tier, by_name, by_sym)
                if not parsed_list:
                    channel_name = detect_noise_channel(title)
                    if channel_name:
                        nk = f"{date_str}|{title.lower().strip()}"
                        if nk not in noise_keys:
                            noise_keys.add(nk)
                            stock_guess = extract_stock_from_headline(title, by_name, by_sym)
                            sentiment = infer_sentiment(title)
                            new_noise.append([date_str, stock_guess, channel_name, sentiment, title, link])
                        continue

                    if gemini_api_key:
                        prefilter = gemini_prefilter_reason(
                            title,
                            date_str=date_str,
                            date_ok=date_ok,
                            raw_pub=pub,
                            now_ist=now_ist,
                        )
                        if prefilter:
                            if prefilter == "stale_or_bad_pubdate":
                                gemini_skipped_stale += 1
                            else:
                                gemini_skipped_non_nse += 1
                            _append_review_row(date_str, title, link, f"Gemini skipped ({prefilter})")
                            continue

                        hk = title.lower().strip()
                        if hk not in queued_gemini_headlines:
                            queued_gemini_headlines.add(hk)
                            pending_gemini_items.append({
                                "id": len(pending_gemini_items),
                                "date_str": date_str,
                                "title": title,
                                "link": link,
                                "tier": tier,
                                "reason": diagnose_unmatched_headline(title, by_name, by_sym),
                            })
                        continue

                    _append_review_row(date_str, title, link)
                    continue

                _buffer_parsed_calls(parsed_list, date_str, link)
        except Exception as exc:
            feeds_failed += 1
            msg = f"{source_name}: {exc}"
            feed_errors.append(msg)
            print(f"Feed warning ({msg})")

    if feeds_succeeded > 0 and gemini_api_key and pending_gemini_items:
        for start in range(0, len(pending_gemini_items), gemini_batch_size):
            batch = pending_gemini_items[start : start + gemini_batch_size]
            if gemini_circuit_open:
                gemini_skipped_circuit_open += len(batch)
                for item in batch:
                    _append_review_row(
                        item["date_str"],
                        item["title"],
                        item["link"],
                        "Gemini skipped (circuit_breaker_open)",
                        base_reason=item["reason"],
                    )
                continue
            if gemini_calls_used >= gemini_max_calls:
                for item in batch:
                    _append_review_row(
                        item["date_str"],
                        item["title"],
                        item["link"],
                        "gemini_budget_reached",
                        base_reason=item["reason"],
                    )
                continue
            if gemini_calls_used > 0 and gemini_pace_seconds > 0:
                time.sleep(gemini_pace_seconds)
            gemini_calls_used += 1
            batch_results, batch_error = extract_calls_batch_with_gemini(
                batch,
                by_name,
                by_sym,
                api_key=gemini_api_key,
            )
            if _is_circuit_breaker_error(batch_error):
                gemini_circuit_open = True
                print("Gemini circuit-breaker OPEN (HTTP 429): skipping remaining Gemini fallback calls for this run.")
            for item in batch:
                gem_parsed, gem_reason = batch_results.get(
                    item["id"], (None, batch_error or "Gemini: missing item id in batch response")
                )
                if gem_parsed:
                    if _buffer_parsed_calls([gem_parsed], item["date_str"], item["link"]):
                        gemini_promoted += 1
                else:
                    _append_review_row(
                        item["date_str"],
                        item["title"],
                        item["link"],
                        gem_reason,
                        base_reason=item["reason"],
                    )

    print(
        f"Feed summary: {feeds_succeeded}/{len(FEEDS)} succeeded, {feeds_failed} failed, "
        f"{items_seen} items seen, {date_parse_failures} date fallbacks, "
        f"{gemini_calls_used} Gemini calls ({gemini_promoted} promoted, "
        f"{gemini_skipped_stale} skipped stale, {gemini_skipped_non_nse} skipped non-NSE/non-call, "
        f"{gemini_skipped_circuit_open} skipped circuit-open), "
        f"{rss_skipped_stale} RSS stale skipped, {rss_skipped_dup_url} RSS dup URLs skipped."
    )

    if feeds_succeeded == 0:
        print("All feeds failed; skipping snapshot overwrite and exiting non-zero.")
        sys.exit(1)

    ensure_calls_log_extra_headers(ws_calls, existing_calls_all[0] if existing_calls_all else [])

    if new_calls:
        for row in new_calls:
            if row[15] == "":
                row[15] = fetch_nse_close_price(str(row[2]), str(row[0]), cache=close_price_cache)
        apply_revision_tracking(new_calls, target_history, by_name, by_sym)
        safe_merge_sort_write(
            sh,
            ws_calls,
            expected_existing_count=len(existing_calls),
            new_rows=new_calls,
            min_cols=CALLS_LOG_COLS,
            label="Calls_Log",
            value_render_option="FORMULA",
            post_process=_apply_calls_formulas,
            format_cols=CALLS_LOG_BASE_COLS,
        )

    if new_noise:
        safe_merge_sort_write(
            sh,
            ws_noise,
            expected_existing_count=len(existing_noise),
            new_rows=new_noise,
            min_cols=6,
            label="Noise_Meter",
        )

    if new_reviews:
        safe_merge_sort_write(
            sh,
            ws_review,
            expected_existing_count=len(existing_review),
            new_rows=new_reviews,
            min_cols=5,
            label="Review_Queue",
        )

    os.makedirs("data", exist_ok=True)
    with open("data/latest_calls_snapshot.json", "w", encoding="utf-8") as f:
        json.dump(
            {
                "synced_at": datetime.now(IST).isoformat(),
                "feeds_succeeded": feeds_succeeded,
                "feeds_failed": feeds_failed,
                "feed_errors": feed_errors,
                "items_seen": items_seen,
                "date_parse_failures": date_parse_failures,
                "rss_skipped_stale": rss_skipped_stale,
                "rss_skipped_dup_url": rss_skipped_dup_url,
                "gemini_calls_used": gemini_calls_used,
                "gemini_promoted": gemini_promoted,
                "gemini_skipped_stale": gemini_skipped_stale,
                "gemini_skipped_non_nse": gemini_skipped_non_nse,
                "gemini_skipped_circuit_open": gemini_skipped_circuit_open,
                "gemini_circuit_open": gemini_circuit_open,
                "new_calls": snapshot,
            },
            f,
            indent=2,
        )


if __name__ == "__main__":
    main()
