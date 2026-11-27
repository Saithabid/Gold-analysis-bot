"""Free data collectors. No API keys needed.
Prices: Yahoo Finance chart API first; if Yahoo blocks the server, automatic BACKUPS:
  gold -> Kraken PAXG/USD (gold-backed token, tracks spot), others -> FRED daily series.
Rates: FRED CSV.  News: Google News RSS.  Order flow: Kraken / Binance / OKX public APIs.
Every fetcher writes its status into HEALTH (shown on dashboard) and errors into LAST_ERR (/status page)."""
import csv
import io
from collections import Counter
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

SYMBOLS = {  # key -> candidate Yahoo symbols
    "gold": ["GC=F", "XAUUSD=X"],
    "dxy": ["DX-Y.NYB", "DX=F"],
    "us10y": ["^TNX"],
    "us5y": ["^FVX"],
    "us30y": ["^TYX"],
    "us3m": ["^IRX"],
    "wti": ["CL=F"],
    "brent": ["BZ=F"],
}
FRED_BACKUP = {  # key -> FRED series (daily, 1 day delayed) used when Yahoo is blocked
    "dxy": "DTWEXBGS", "us10y": "DGS10", "us5y": "DGS5", "us30y": "DGS30",
    "us3m": "DGS3MO", "wti": "DCOILWTICO", "brent": "DCOILBRENTEU",
}

NEWS_QUERIES = {
    "Gold": "gold price OR XAUUSD OR bullion",
    "Fed/Macro": "Federal Reserve OR inflation OR US jobs report OR Treasury yields",
    "Iran/Gulf": "Iran OR Israel OR Gaza OR Hormuz OR Saudi OR Houthi",
    "Russia/Ukraine": "Russia Ukraine war OR Kremlin OR Kyiv",
    "USA Politics": "US sanctions OR tariffs OR White House economy",
}

HEALTH = {k: {"ok": None, "detail": "waiting"} for k in ("market", "fred", "news", "flow", "ai")}
HEALTH["ai"] = {"ok": None, "detail": "not connected"}
LAST_ERR = {}


def _health(name, ok, detail):
    HEALTH[name] = {"ok": ok, "detail": detail}


def _err(name, e):
    LAST_ERR[name] = repr(e)[:200]


# ----------------------------------------------------------------- prices
def _yahoo_chart(sym, interval, rng):
    for host in ("query1", "query2"):
        try:
            r = requests.get(
                f"https://{host}.finance.yahoo.com/v8/finance/chart/{quote(sym)}",
                params={"interval": interval, "range": rng}, headers=UA, timeout=10)
            r.raise_for_status()
            res = r.json()["chart"]["result"][0]
            closes = res["indicators"]["quote"][0]["close"]
            s = pd.Series(closes, index=pd.to_datetime(res["timestamp"], unit="s", utc=True),
                          dtype="float64").dropna()
            if len(s) >= 3:
                return s
        except Exception as e:
            _err("yahoo", f"{sym}: {e!r}")
            continue
    return None


def _yahoo_series(sym):
    for interval, rng, need in (("15m", "5d", 6), ("1d", "3mo", 3)):
        s = _yahoo_chart(sym, interval, rng)
        if s is not None and len(s) >= need:
            return s
    return None


def _kraken_gold():
    r = requests.get("https://api.kraken.com/0/public/OHLC",
                     params={"pair": "PAXGUSD", "interval": 15}, headers=UA, timeout=12).json()
    res = r["result"]
    rows = res[next(k for k in res if k != "last")]
    return pd.Series([float(x[4]) for x in rows],
                     index=pd.to_datetime([int(x[0]) for x in rows], unit="s", utc=True), dtype="float64")


def _fred_series(sid):
    r = requests.get(f"https://fred.stlouisfed.org/graph/fredgraph.csv?id={sid}", headers=UA, timeout=20)
    r.raise_for_status()
    rows = [(d, float(v)) for d, v in list(csv.reader(io.StringIO(r.text)))[1:] if v not in (".", "")][-80:]
    return pd.Series([v for _, v in rows], index=pd.to_datetime([d for d, _ in rows], utc=True), dtype="float64")


def _stats(s, src):
    last_ts = s.index[-1]
    last = float(s.iloc[-1])

    def at(hours):
        prev = s[s.index <= last_ts - pd.Timedelta(hours=hours)]
        return float(prev.iloc[-1]) if len(prev) else float(s.iloc[0])

    h1, d1 = at(1), at(24)
    return {"last": last, "pct_1h": (last / h1 - 1) * 100 if h1 else 0.0,
            "pct_1d": (last / d1 - 1) * 100 if d1 else 0.0, "chg_1d": last - d1,
            "series": s, "src": src}


def _one(key):
    for sym in SYMBOLS[key]:
        try:
            s = _yahoo_series(sym)
            if s is not None:
                return key, _stats(s, "Yahoo")
        except Exception as e:
            _err("yahoo", e)
    try:  # backups
        if key == "gold":
            return key, _stats(_kraken_gold(), "Kraken PAXG")
        if key in FRED_BACKUP:
            return key, _stats(_fred_series(FRED_BACKUP[key]), "FRED")
    except Exception as e:
        _err("backup_" + key, e)
    return key, None


def fetch_market():
    """Returns {key: {last, pct_1h, pct_1d, chg_1d, series, src} or None}."""
    out = {}
    with ThreadPoolExecutor(max_workers=8) as ex:
        for key, st in ex.map(_one, list(SYMBOLS)):
            out[key] = st
    c = Counter(v["src"] for v in out.values() if v)
    ok = sum(c.values())
    detail = f"{ok}/{len(out)} (" + ", ".join(f"{k} {n}" for k, n in c.items()) + ")" if ok else f"0/{len(out)} failed"
    _health("market", ok > 0, detail)
    return out


# ------------------------------------------------------------------- FRED
def _fred(series_id):
    r = requests.get(f"https://fred.stlouisfed.org/graph/fredgraph.csv?id={series_id}", headers=UA, timeout=20)
    r.raise_for_status()
    rows = list(csv.reader(io.StringIO(r.text)))[1:]
    return [float(v) for _, v in rows if v not in (".", "")]


def fetch_fred():
    """Fed funds rate (DFF) and 10Y real yield (DFII10)."""
    out = {"fedfunds": None, "real10": None}
    try:
        v = _fred("DFF")
        out["fedfunds"] = {"last": v[-1]}
    except Exception as e:
        _err("fred", e)
    try:
        v = _fred("DFII10")
        out["real10"] = {"last": v[-1], "chg5": v[-1] - v[-6] if len(v) > 6 else 0.0}
    except Exception as e:
        _err("fred", e)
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
    except Exception as e:
        _err("news", e)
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
    _health("news", len(items) > 0, f"{len(items)} headlines" + (f", {fails} feed fail" if fails else ""))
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
        except Exception as e:
            _err("flow", e)
    _health("flow", False, "all sources unreachable")
    return None
