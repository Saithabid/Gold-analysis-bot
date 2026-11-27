"""Free data collectors: Yahoo Finance (yfinance), FRED CSV, Google News RSS, Binance/OKX public APIs.
No API keys needed anywhere."""
import csv
import io
import xml.etree.ElementTree as ET
from email.utils import parsedate_to_datetime
from urllib.parse import urlencode

import pandas as pd
import requests
import yfinance as yf

UA = {"User-Agent": "Mozilla/5.0 (GoldDash/1.0)"}

TICKERS = {
    "gold": "GC=F",        # Gold futures
    "dxy": "DX-Y.NYB",     # US Dollar Index
    "us10y": "^TNX",       # 10Y yield (%)
    "us5y": "^FVX",        # 5Y yield (%)
    "us30y": "^TYX",       # 30Y yield (%)
    "us3m": "^IRX",        # 13-week T-bill (%)
    "wti": "CL=F",         # WTI crude
    "brent": "BZ=F",       # Brent crude
}

NEWS_QUERIES = {
    "Gold": "gold price OR XAUUSD OR bullion",
    "Fed/Macro": "Federal Reserve OR inflation OR US jobs report OR Treasury yields",
    "Iran/Gulf": "Iran OR Israel OR Gaza OR Hormuz OR Saudi OR Houthi",
    "Russia/Ukraine": "Russia Ukraine war OR Kremlin OR Kyiv",
    "USA Politics": "US sanctions OR tariffs OR White House economy",
}


def fetch_market():
    """Returns dict ticker_key -> {last, pct_1h, pct_1d, chg_1d, series} or None."""
    out = {}
    for key, tkr in TICKERS.items():
        try:
            s = yf.Ticker(tkr).history(period="5d", interval="15m")["Close"].dropna()
            if len(s) < 6:
                raise ValueError("not enough data")
            last = float(s.iloc[-1])
            h1 = float(s.iloc[-5])  # ~1 hour ago (4 x 15m bars)
            day = s[s.index >= s.index[-1] - pd.Timedelta(hours=24)]
            d1 = float(day.iloc[0])
            out[key] = {
                "last": last,
                "pct_1h": (last / h1 - 1) * 100,
                "pct_1d": (last / d1 - 1) * 100,
                "chg_1d": last - d1,
                "series": s,
            }
        except Exception:
            out[key] = None
    return out


def _fred(series_id):
    r = requests.get(
        f"https://fred.stlouisfed.org/graph/fredgraph.csv?id={series_id}",
        headers=UA, timeout=20,
    )
    r.raise_for_status()
    rows = list(csv.reader(io.StringIO(r.text)))[1:]
    return [float(v) for _, v in rows if v not in (".", "")]


def fetch_fred():
    """Fed funds rate (DFF) and 10Y real yield (DFII10) - free CSV, no key."""
    out = {}
    try:
        v = _fred("DFF")
        out["fedfunds"] = {"last": v[-1]}
    except Exception:
        out["fedfunds"] = None
    try:
        v = _fred("DFII10")
        out["real10"] = {"last": v[-1], "chg5": v[-1] - v[-6] if len(v) > 6 else 0.0}
    except Exception:
        out["real10"] = None
    return out


def fetch_news(per_query=12):
    items, seen = [], set()
    for cat, q in NEWS_QUERIES.items():
        try:
            url = "https://news.google.com/rss/search?" + urlencode(
                {"q": q + " when:1d", "hl": "en-US", "gl": "US", "ceid": "US:en"}
            )
            r = requests.get(url, headers=UA, timeout=20)
            r.raise_for_status()
            root = ET.fromstring(r.content)
            n = 0
            for it in root.iter("item"):
                title = (it.findtext("title") or "").strip()
                if not title or title in seen:
                    continue
                seen.add(title)
                try:
                    ts = parsedate_to_datetime(it.findtext("pubDate")).timestamp()
                except Exception:
                    ts = None
                items.append({
                    "cat": cat,
                    "title": title,
                    "link": it.findtext("link") or "#",
                    "ts": ts,
                })
                n += 1
                if n >= per_query:
                    break
        except Exception:
            continue
    return items


def fetch_orderflow():
    """Real-time buy/sell pressure using gold-backed tokens (PAXG / XAUT) as a free proxy.
    Taker buy vs taker sell volume over the latest trades + order-book imbalance.
    Note: this is a PROXY for gold flow, not the XAUUSD OTC market itself."""
    # 1) Binance PAXG/USDT
    try:
        t = requests.get("https://api.binance.com/api/v3/aggTrades",
                         params={"symbol": "PAXGUSDT", "limit": 1000}, headers=UA, timeout=10).json()
        buy = sum(float(x["q"]) for x in t if not x["m"])   # m=True -> buyer is maker -> taker SELL
        sell = sum(float(x["q"]) for x in t if x["m"])
        d = requests.get("https://api.binance.com/api/v3/depth",
                         params={"symbol": "PAXGUSDT", "limit": 100}, headers=UA, timeout=10).json()
        bids = sum(float(p) * float(q) for p, q in d["bids"])
        asks = sum(float(p) * float(q) for p, q in d["asks"])
        tot = buy + sell
        if tot > 0:
            return {"source": "Binance PAXG/USDT", "buy_ratio": buy / tot,
                    "book_imbalance": bids / (bids + asks) if (bids + asks) else 0.5}
    except Exception:
        pass
    # 2) OKX XAUT/USDT fallback
    try:
        t = requests.get("https://www.okx.com/api/v5/market/trades",
                         params={"instId": "XAUT-USDT", "limit": 500}, headers=UA, timeout=10).json()["data"]
        buy = sum(float(x["sz"]) for x in t if x["side"] == "buy")
        sell = sum(float(x["sz"]) for x in t if x["side"] == "sell")
        tot = buy + sell
        if tot > 0:
            return {"source": "OKX XAUT/USDT", "buy_ratio": buy / tot, "book_imbalance": None}
    except Exception:
        pass
    return None
