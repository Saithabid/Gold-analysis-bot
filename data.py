"""Free data collectors. No API keys needed.
Prices: Yahoo Finance chart API (direct, fast) with yfinance as backup.
Rates: FRED CSV.  News: Google News RSS.  Order flow: Kraken / Binance / OKX public APIs.
Every fetcher writes its status into HEALTH so the dashboard can show what works."""
import csv
import io
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor
from email.utils import parsedate_to_datetime
from urllib.parse import quote, urlencode

import pandas as pd
import requests

UA = {
    "User-Agent": ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                   "(KHTML, like Gecko) Chrome/124.0 Safari/537.36"),
    "Accept": "application/json,text/plain,*/*",
}

# key -> candidate Yahoo symbols (first one that works is used)
SYMBOLS = {
    "gold": ["GC=F", "XAUUSD=X"],
    "dxy": ["DX-Y.NYB", "DX=F"],
    "us10y": ["^TNX"],
    "us5y": ["^FVX"],
    "us30y": ["^TYX"],
    "us3m": ["^IRX"],
    "wti": ["CL=F"],
    "brent": ["BZ=F"],
}

NEWS_QUERIES = {
    "Gold": "gold price OR XAUUSD OR bullion",
    "Fed/Macro": "Federal Reserve OR inflation OR US jobs report OR Treasury yields",
    "Iran/Gulf": "Iran OR Israel OR Gaza OR Hormuz OR Saudi OR Houthi",
    "Russia/Ukraine": "Russia Ukraine war OR Kremlin OR Kyiv",
    "USA Politics": "US sanctions OR tariffs OR White House economy",
}

HEALTH = {k: {"ok": None, "detail": "waiting"} for k in ("market", "fred", "news", "flow")}


def _health(name, ok, detail):
    HEALTH[name] = {"ok": ok, "detail": detail}


# ----------------------------------------------------------------- prices
def _yahoo_chart(sym, interval, rng):
    for host in ("query1", "query2"):
        try:
            r = requests.get(
                f"https://{host}.finance.yahoo.com/v8/finance/chart/{quote(sym)}",
                params={"interval": interval, "range": rng},
                headers=UA, timeout=10,
            )
            r.raise_for_status()
            res = r.json()["chart"]["result"][0]
            closes = res["indicators"]["quote"][0]["close"]
            s = pd.Series(closes, index=pd.to_datetime(res["timestamp"], unit="s", utc=True),
                          dtype="float64").dropna()
            if len(s) >= 3:
                return s
        except Exception:
            continue
    return None


def _yf_series(sym, interval, rng):
    try:
        import yfinance as yf
        s = yf.Ticker(sym).history(period=rng, interval=interval)["Close"].dropna()
        return s if len(s) >= 3 else None
    except Exception:
        return None


PLANS = [("15m", "5d", 6), ("1h", "1mo", 6), ("1d", "3mo", 3)]


def _series(sym):
    for interval, rng, need in PLANS:
        s = _yahoo_chart(sym, interval, rng)
        if s is not None and len(s) >= need:
            return s
    for interval, rng, need in (PLANS[0], PLANS[2]):  # backup: yfinance library
        s = _yf_series(sym, interval, rng)
        if s is not None and len(s) >= need:
            return s
    return None


def _stats(s):
    last_ts = s.index[-1]
    last = float(s.iloc[-1])

    def at(hours):
        prev = s[s.index <= last_ts - pd.Timedelta(hours=hours)]
        return float(prev.iloc[-1]) if len(prev) else float(s.iloc[0])

    h1, d1 = at(1), at(24)
    return {
        "last": last,
        "pct_1h": (last / h1 - 1) * 100 if h1 else 0.0,
        "pct_1d": (last / d1 - 1) * 100 if d1 else 0.0,
        "chg_1d": last - d1,
        "series": s,
    }


def _one(key):
    try:
        for sym in SYMBOLS[key]:
            s = _series(sym)
            if s is not None:
                return key, _stats(s)
    except Exception:
        pass
    return key, None


def fetch_market():
    """Returns {key: {last, pct_1h, pct_1d, chg_1d, series} or None}."""
    out = {}
    with ThreadPoolExecutor(max_workers=8) as ex:
        for key, st in ex.map(_one, list(SYMBOLS)):
            out[key] = st
    ok = sum(1 for v in out.values() if v)
    _health("market", ok > 0, f"{ok}/{len(out)} symbols")
    return out


# ------------------------------------------------------------------- FRED
def _fred(series_id):
    r = requests.get(f"https://fred.stlouisfed.org/graph/fredgraph.csv?id={series_id}",
                     headers=UA, timeout=20)
    r.raise_for_status()
    rows = list(csv.reader(io.StringIO(r.text)))[1:]
    return [float(v) for _, v in rows if v not in (".", "")]


def fetch_fred():
    """Fed funds rate (DFF) and 10Y real yield (DFII10)."""
    out = {"fedfunds": None, "real10": None}
    try:
        v = _fred("DFF")
        out["fedfunds"] = {"last": v[-1]}
    except Exception:
        pass
    try:
        v = _fred("DFII10")
        out["real10"] = {"last": v[-1], "chg5": v[-1] - v[-6] if len(v) > 6 else 0.0}
    except Exception:
        pass
    ok = sum(1 for v in out.values() if v)
    _health("fred", ok > 0, f"{ok}/2 series")
    return out


# ------------------------------------------------------------------- news
def _news_one(item, per_query=12):
    cat, q = item
    try:
        url = "https://news.google.com/rss/search?" + urlencode(
            {"q": q + " when:1d", "hl": "en-US", "gl": "US", "ceid": "US:en"})
        r = requests.get(url, headers=UA, timeout=15)
        r.raise_for_status()
        root = ET.fromstring(r.content)
        rows = []
        for it in root.iter("item"):
            title = (it.findtext("title") or "").strip()
            if not title:
                continue
            try:
                ts = parsedate_to_datetime(it.findtext("pubDate")).timestamp()
            except Exception:
                ts = None
            rows.append({"cat": cat, "title": title, "link": it.findtext("link") or "#", "ts": ts})
            if len(rows) >= per_query:
                break
        return cat, rows
    except Exception:
        return cat, None


def fetch_news():
    items, seen, fails = [], set(), 0
    with ThreadPoolExecutor(max_workers=5) as ex:
        for cat, rows in ex.map(_news_one, list(NEWS_QUERIES.items())):
            if rows is None:
                fails += 1
                continue
            for r in rows:
                if r["title"] in seen:
                    continue
                seen.add(r["title"])
                items.append(r)
    detail = f"{len(items)} headlines" + (f", {fails} feed fail" if fails else "")
    _health("news", len(items) > 0, detail)
    return items


# --------------------------------------------------------------- order flow
def _flow_kraken():
    r = requests.get("https://api.kraken.com/0/public/Trades",
                     params={"pair": "PAXGUSD", "count": 1000}, headers=UA, timeout=10).json()
    res = r["result"]
    tr = res[next(k for k in res if k != "last")]
    buy = sum(float(x[1]) for x in tr if x[3] == "b")
    sell = sum(float(x[1]) for x in tr if x[3] == "s")
    if buy + sell <= 0:
        raise ValueError("no trades")
    imb = None
    try:
        d = requests.get("https://api.kraken.com/0/public/Depth",
                         params={"pair": "PAXGUSD", "count": 50}, headers=UA, timeout=10).json()["result"]
        book = d[next(iter(d))]
        bids = sum(float(x[0]) * float(x[1]) for x in book["bids"])
        asks = sum(float(x[0]) * float(x[1]) for x in book["asks"])
        imb = bids / (bids + asks) if bids + asks else None
    except Exception:
        pass
    return {"source": "Kraken PAXG/USD", "buy_ratio": buy / (buy + sell), "book_imbalance": imb, "n": len(tr)}


def _flow_binance():
    t = requests.get("https://api.binance.com/api/v3/aggTrades",
                     params={"symbol": "PAXGUSDT", "limit": 1000}, headers=UA, timeout=10).json()
    buy = sum(float(x["q"]) for x in t if not x["m"])  # m=True -> taker SELL
    sell = sum(float(x["q"]) for x in t if x["m"])
    if buy + sell <= 0:
        raise ValueError("no trades")
    imb = None
    try:
        d = requests.get("https://api.binance.com/api/v3/depth",
                         params={"symbol": "PAXGUSDT", "limit": 100}, headers=UA, timeout=10).json()
        bids = sum(float(p) * float(q) for p, q in d["bids"])
        asks = sum(float(p) * float(q) for p, q in d["asks"])
        imb = bids / (bids + asks) if bids + asks else None
    except Exception:
        pass
    return {"source": "Binance PAXG/USDT", "buy_ratio": buy / (buy + sell), "book_imbalance": imb, "n": len(t)}


def _flow_okx():
    t = requests.get("https://www.okx.com/api/v5/market/trades",
                     params={"instId": "XAUT-USDT", "limit": 500}, headers=UA, timeout=10).json()["data"]
    buy = sum(float(x["sz"]) for x in t if x["side"] == "buy")
    sell = sum(float(x["sz"]) for x in t if x["side"] == "sell")
    if buy + sell <= 0:
        raise ValueError("no trades")
    return {"source": "OKX XAUT/USDT", "buy_ratio": buy / (buy + sell), "book_imbalance": None, "n": len(t)}


def fetch_orderflow():
    """Buy/sell pressure from gold-backed tokens (PAXG/XAUT) = free PROXY for gold flow."""
    for fn in (_flow_kraken, _flow_binance, _flow_okx):
        try:
            res = fn()
            if res:
                _health("flow", True, res["source"])
                return res
        except Exception:
            continue
    _health("flow", False, "all sources unreachable")
    return None
