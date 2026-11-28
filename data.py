"""Data collectors (v4). Sources: Yahoo Finance, Twelve Data, Finnhub, FRED, Google News RSS, Kraken/Binance/OKX.
Keys are read ONLY from environment variables (never stored in code):
    TWELVEDATA_API_KEY, FINNHUB_API_KEY, GEMINI_API_KEY
Every fetcher writes status to HEALTH (shown on dashboard) and errors to LAST_ERR (/status page)."""
import csv
import io
import os
import re
import time
import xml.etree.ElementTree as ET
from collections import Counter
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

SYMBOLS = {
    "gold": ["XAUUSD=X", "GC=F"],          # spot first (matches broker), futures as backup
    "dxy": ["DX-Y.NYB", "DX=F"],
    "us10y": ["^TNX"], "us5y": ["^FVX"], "us30y": ["^TYX"], "us3m": ["^IRX"],
    "wti": ["CL=F"], "brent": ["BZ=F"],
    "ndx": ["^NDX", "NQ=F"],               # US100 / Nasdaq-100
    "dji": ["^DJI", "YM=F"],               # US30 / Dow
    "vix": ["^VIX"],
    "nifty": ["^NSEI"],                    # India Nifty 50
}
FRED_BACKUP = {  # daily, ~1 day delayed - used only when Yahoo is blocked
    "dxy": "DTWEXBGS", "us10y": "DGS10", "us5y": "DGS5", "us30y": "DGS30", "us3m": "DGS3MO",
    "wti": "DCOILWTICO", "brent": "DCOILBRENTEU", "ndx": "NASDAQ100", "dji": "DJIA", "vix": "VIXCLS",
}
PLANS_FAST = [("1m", "1d", 30), ("5m", "1d", 12), ("15m", "5d", 6), ("1d", "3mo", 3)]
PLANS_STD = [("5m", "2d", 12), ("15m", "5d", 6), ("1d", "3mo", 3)]

NEWS_QUERIES = {
    "Gold": "gold price OR XAUUSD OR bullion",
    "Fed/Macro": "Federal Reserve OR FOMC OR CPI OR PPI OR inflation OR nonfarm payrolls OR jobs report OR interest rate OR Treasury yields",
    "Iran/Gulf": "Iran OR Israel OR Gaza OR Hormuz OR Saudi OR Houthi",
    "Russia/Ukraine": "Russia Ukraine war OR Kremlin OR Kyiv",
    "USA Politics": "US sanctions OR tariffs OR White House economy",
    "India/Nifty": "Nifty OR Sensex OR RBI repo rate",
}
CATS = [  # used to sort Finnhub headlines into our categories (and drop irrelevant ones)
    ("Gold", r"\bgold\b|bullion|xau"),
    ("Iran/Gulf", r"iran|israel|gaza|hormuz|saudi|houthi|gulf|tehran|hezbollah|yemen|red sea"),
    ("Russia/Ukraine", r"russia|ukrain|kremlin|kyiv|putin|zelensk"),
    ("Fed/Macro", r"\bfed\b|federal reserve|powell|inflation|\bcpi\b|\bppi\b|jobs report|payroll|nonfarm|unemployment|retail sales|treasur|yield|interest rate|rate cut|rate hike|fomc|recession|\bgdp\b|\bpce\b|dollar"),
    ("India/Nifty", r"nifty|sensex|\brbi\b"),
    ("USA Politics", r"tariff|sanction|white house|trump|congress|shutdown|debt ceiling"),
]
NEWS_MAX_AGE = 48 * 3600

HEALTH = {k: {"ok": None, "detail": "waiting"} for k in
          ("gold", "market", "td", "fh", "fred", "news", "flow", "ai", "cal")}
HEALTH["ai"] = {"ok": None, "detail": "not connected"}
LAST_ERR = {}
_YB = {"until": 0.0, "bad": {}}   # circuit breaker: Yahoo blocked (429/403/timeout) or symbol missing (404)


def key(name):
    return os.environ.get(name, "").strip()


def _health(name, ok, detail):
    HEALTH[name] = {"ok": ok, "detail": detail}


def _err(name, e):
    LAST_ERR[name] = repr(e)[:200]


# ------------------------------------------------------------ Yahoo prices
def _yahoo_chart(sym, interval, rng):
    now = time.time()
    bad = f"{sym}|{interval}"
    if now < _YB["until"] or now < _YB["bad"].get(bad, 0):
        return None
    for host in ("query1", "query2"):
        try:
            r = requests.get(f"https://{host}.finance.yahoo.com/v8/finance/chart/{quote(sym)}",
                             params={"interval": interval, "range": rng}, headers=UA, timeout=6)
            if r.status_code in (429, 403):
                _YB["until"] = time.time() + 90
                _err("yahoo", f"{sym}: HTTP {r.status_code} (blocked, backup sources in use)")
                return None
            if r.status_code == 404:
                _YB["bad"][bad] = time.time() + 600
                _err("yahoo", f"{sym} {interval}: HTTP 404 (skipping 10 min)")
                return None
            r.raise_for_status()
            res = r.json()["chart"]["result"][0]
            closes = res["indicators"]["quote"][0]["close"]
            s = pd.Series(closes, index=pd.to_datetime(res["timestamp"], unit="s", utc=True),
                          dtype="float64").dropna()
            if len(s) >= 3:
                return s
        except (requests.Timeout, requests.ConnectionError) as e:
            _YB["until"] = time.time() + 30
            _err("yahoo", f"{sym}: {e!r}")
            return None
        except Exception as e:
            _err("yahoo", f"{sym}: {e!r}")
    return None


def _yahoo_series(sym, plans):
    for interval, rng, need in plans:
        s = _yahoo_chart(sym, interval, rng)
        if s is not None and len(s) >= need:
            return s
    return None


def _kraken_gold():
    r = requests.get("https://api.kraken.com/0/public/OHLC",
                     params={"pair": "PAXGUSD", "interval": 1}, headers=UA, timeout=10).json()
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

    def at(minutes):
        prev = s[s.index <= last_ts - pd.Timedelta(minutes=minutes)]
        return float(prev.iloc[-1]) if len(prev) else float(s.iloc[0])

    def pct(ref):
        return (last / ref - 1) * 100 if ref else 0.0

    diffs = s.index.to_series().diff().dropna()
    bar_min = float(diffs.median().total_seconds() / 60) if len(diffs) else 1440.0
    pct5 = chg5 = z5 = 0.0
    if bar_min <= 5:  # intraday bars only
        ref5 = at(5)
        pct5, chg5 = pct(ref5), last - ref5
        n5 = max(1, round(5 / bar_min))
        rets = (s.pct_change(n5).dropna() * 100).iloc[-300:-1]
        sd = float(rets.std()) if len(rets) > 20 else 0.0
        z5 = pct5 / sd if sd > 0 else 0.0
    d1 = at(1440)
    return {"last": last, "pct_5m": pct5, "chg_5m": chg5, "z5": z5, "pct_15m": pct(at(15)),
            "pct_1h": pct(at(60)), "pct_4h": pct(at(240)), "pct_1d": pct(d1), "chg_1d": last - d1,
            "series": s, "src": src, "ts": last_ts.timestamp(), "age_s": time.time() - last_ts.timestamp()}


def fetch_gold():
    """Fast gold feed (1-minute bars). Returns stats dict or None."""
    st = None
    for sym in SYMBOLS["gold"]:
        s = _yahoo_series(sym, PLANS_FAST)
        if s is not None:
            st = _stats(s, "Yahoo")
            st["sym"] = sym
            break
    if st is None and _TD["s"] is not None and time.time() - _TD["t"] < 900:
        st = _stats(_TD["s"], "TwelveData")
    if st is None:
        try:
            st = _stats(_kraken_gold(), "Kraken PAXG")
        except Exception as e:
            _err("backup_gold", e)
    _health("gold", st is not None, f"{st['src']} {st['sym'] if st.get('sym') else ''}".strip() if st else "all sources failed")
    return st


def _one(key_):
    for sym in SYMBOLS[key_]:
        s = _yahoo_series(sym, PLANS_STD)
        if s is not None:
            st = _stats(s, "Yahoo")
            st["sym"] = sym
            return key_, st
    try:
        if key_ in FRED_BACKUP:
            return key_, _stats(_fred_series(FRED_BACKUP[key_]), "FRED")
    except Exception as e:
        _err("backup_" + key_, e)
    return key_, None


def fetch_others():
    """All non-gold market data (dollar, yields, oil, US100, US30, VIX)."""
    out = {}
    with ThreadPoolExecutor(max_workers=8) as ex:
        for k, st in ex.map(_one, [k for k in SYMBOLS if k != "gold"]):
            out[k] = st
    c = Counter(v["src"] for v in out.values() if v)
    ok = sum(c.values())
    _health("market", ok > 0, (f"{ok}/{len(out)} (" + ", ".join(f"{k} {n}" for k, n in c.items()) + ")") if ok else "failed")
    return out


# ------------------------------------------------- gold quotes + verification
_TD = {"s": None, "t": 0.0}


def fetch_twelvedata():
    """Twelve Data XAU/USD 1-minute series (1 credit per call; called every 3 min = 480/day of 800 free)."""
    k = key("TWELVEDATA_API_KEY")
    if not k:
        _health("td", None, "no key")
        return None
    try:
        r = requests.get("https://api.twelvedata.com/time_series",
                         params={"symbol": "XAU/USD", "interval": "1min", "outputsize": 300,
                                 "timezone": "UTC", "apikey": k}, timeout=12).json()
        vals = r.get("values")
        if not vals:
            raise RuntimeError(str(r.get("message") or r)[:140])
        vals = list(reversed(vals))  # API gives newest first
        s = pd.Series([float(v["close"]) for v in vals],
                      index=pd.to_datetime([v["datetime"] for v in vals], utc=True), dtype="float64")
        _TD["s"], _TD["t"] = s, time.time()
        _health("td", True, f"XAU/USD {s.iloc[-1]:,.2f}")
        return {"p": float(s.iloc[-1]), "ts": s.index[-1].timestamp()}
    except Exception as e:
        _err("twelvedata", e)
        _health("td", False, "error (/status dekhein)")
        return None


quote_twelvedata = fetch_twelvedata


def quote_finnhub():
    k = key("FINNHUB_API_KEY")
    if not k:
        _health("fh", None, "no key")
        return None
    try:
        r = requests.get("https://finnhub.io/api/v1/quote",
                         params={"symbol": "OANDA:XAU_USD", "token": k}, timeout=8).json()
        if not r.get("c"):
            raise RuntimeError(str(r)[:140])
        _health("fh", True, f"XAU_USD {float(r['c']):,.2f}")
        return {"p": float(r["c"]), "ts": float(r.get("t") or time.time())}
    except Exception as e:
        _err("finnhub", e)
        _health("fh", False, "error (/status dekhein)")
        return None


def verify_gold(quotes):
    """Cross-check gold spot from independent sources. status: verified / single / conflict / none."""
    now = time.time()
    items = [(n, q) for n, q in quotes.items() if q and n in ("Yahoo", "TwelveData", "Finnhub")]
    if not items:
        return {"status": "none", "price": None, "sources": [], "spread": 0.0}
    fresh = [(n, q) for n, q in items if now - q["ts"] <= 1200]
    use = fresh or items  # all stale = market closed, compare anyway
    prices = sorted(q["p"] for _, q in use)
    med = prices[len(prices) // 2] if len(prices) % 2 else (prices[len(prices) // 2 - 1] + prices[len(prices) // 2]) / 2
    spread = prices[-1] - prices[0]
    tol = max(2.0, med * 0.0008)
    srcs = [{"name": n, "p": q["p"], "ok": abs(q["p"] - med) <= tol} for n, q in use]
    status = "single" if len(use) == 1 else "verified" if spread <= tol else "conflict"
    return {"status": status, "price": med, "sources": srcs, "spread": spread, "tol": tol}


# ------------------------------------------------------------ economic calendar
CAL_URLS = ["https://nfs.faireconomy.media/ff_calendar_thisweek.json",
            "https://nfs.faireconomy.media/ff_calendar_nextweek.json"]
CAL_KEY_RE = re.compile(r"cpi|ppi|fomc|fed|powell|payroll|nonfarm|employment|unemployment|jobless|claims|gdp|pce|"
                        r"retail sales|ism|interest rate|inflation|jolts|adp", re.I)
_CAL = {"events": [], "t": 0.0}


def fetch_calendar():
    """US high-impact releases (CPI, PPI, FOMC, jobs, ...) with exact time. Free public feed, no key.
    The feed rate-limits hard, so call it at most every ~30 min."""
    events, ok_any = [], False
    for url in CAL_URLS:
        try:
            r = requests.get(url, headers=UA, timeout=12)
            if r.status_code == 404:      # next week's file is published later
                continue
            r.raise_for_status()
            ok_any = True
            for x in r.json():
                title, country, impact = x.get("title", ""), x.get("country", ""), x.get("impact", "")
                if country != "USD":
                    continue
                if impact != "High" and not (impact == "Medium" and CAL_KEY_RE.search(title)):
                    continue
                ts = pd.Timestamp(x["date"]).timestamp()
                events.append({"title": title, "impact": impact, "ts": ts, "key": f"{title}|{int(ts)}",
                               "forecast": x.get("forecast") or "", "previous": x.get("previous") or ""})
        except Exception as e:
            _err("calendar", e)
    if ok_any:
        events.sort(key=lambda e: e["ts"])
        _CAL["events"], _CAL["t"] = events, time.time()
        _health("cal", True, f"{len(events)} US events (this+next week)")
    else:
        _health("cal", False, "calendar unreachable (news-based triggers still work)")
    return _CAL["events"] if ok_any else None


# ------------------------------------------------------------------- FRED
def _fred(series_id):
    r = requests.get(f"https://fred.stlouisfed.org/graph/fredgraph.csv?id={series_id}", headers=UA, timeout=20)
    r.raise_for_status()
    rows = list(csv.reader(io.StringIO(r.text)))[1:]
    return [float(v) for _, v in rows if v not in (".", "")]


def fetch_fred():
    out = {"fedfunds": None, "real10": None}
    try:
        out["fedfunds"] = {"last": _fred("DFF")[-1]}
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
def classify(title):
    for name, pat in CATS:
        if re.search(pat, title, re.I):
            return name
    return None


def _news_google(item, per_query=15):
    cat, q = item
    try:
        url = "https://news.google.com/rss/search?" + urlencode(
            {"q": q + " when:2d", "hl": "en-US", "gl": "US", "ceid": "US:en"})
        r = requests.get(url, headers=UA, timeout=15)
        r.raise_for_status()
        rows = []
        for it in ET.fromstring(r.content).iter("item"):
            title = (it.findtext("title") or "").strip()
            if not title:
                continue
            pub = ""
            if " - " in title:
                title, pub = title.rsplit(" - ", 1)
            try:
                ts = parsedate_to_datetime(it.findtext("pubDate")).timestamp()
            except Exception:
                ts = None
            rows.append({"cat": cat, "title": title, "link": it.findtext("link") or "#", "ts": ts, "src": pub})
            if len(rows) >= per_query:
                break
        return rows
    except Exception as e:
        _err("news", e)
        return None


def _news_finnhub():
    k = key("FINNHUB_API_KEY")
    if not k:
        return []
    rows = []
    for cat in ("general", "forex"):
        try:
            r = requests.get("https://finnhub.io/api/v1/news", params={"category": cat, "token": k}, timeout=10).json()
            for x in r[:60]:
                c = classify(x.get("headline", ""))
                if c:
                    rows.append({"cat": c, "title": x["headline"].strip(), "link": x.get("url") or "#",
                                 "ts": float(x.get("datetime") or 0) or None, "src": x.get("source", "Finnhub")})
        except Exception as e:
            _err("finnhub_news", e)
    return rows


def fetch_news():
    """Google News + Finnhub, last 48 hours only, de-duplicated."""
    now, items, seen, fails = time.time(), [], set(), 0
    batches = []
    with ThreadPoolExecutor(max_workers=6) as ex:
        futs = [ex.submit(_news_google, it) for it in NEWS_QUERIES.items()] + [ex.submit(_news_finnhub)]
        for f in futs:
            r = f.result()
            if r is None:
                fails += 1
            else:
                batches.append(r)
    for rows in batches:
        for r in rows:
            sig = re.sub(r"\W+", "", r["title"].lower())[:70]
            if sig in seen or not r.get("ts") or now - r["ts"] > NEWS_MAX_AGE:
                continue
            seen.add(sig)
            items.append(r)
    items.sort(key=lambda x: x["ts"], reverse=True)
    items = items[:150]
    _health("news", len(items) > 0, f"{len(items)} headlines (48h)" + (f", {fails} feed fail" if fails else ""))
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
    buy = sum(float(x["q"]) for x in t if not x["m"])
    sell = sum(float(x["q"]) for x in t if x["m"])
    if buy + sell <= 0:
        raise ValueError("no trades")
    return {"source": "Binance PAXG/USDT", "buy_ratio": buy / (buy + sell), "book_imbalance": None, "n": len(t)}


def _flow_okx():
    t = requests.get("https://www.okx.com/api/v5/market/trades",
                     params={"instId": "XAUT-USDT", "limit": 500}, headers=UA, timeout=10).json()["data"]
    buy = sum(float(x["sz"]) for x in t if x["side"] == "buy")
    sell = sum(float(x["sz"]) for x in t if x["side"] == "sell")
    if buy + sell <= 0:
        raise ValueError("no trades")
    return {"source": "OKX XAUT/USDT", "buy_ratio": buy / (buy + sell), "book_imbalance": None, "n": len(t)}


def fetch_orderflow():
    """PROXY only: gold-backed token flow. Real XAUUSD OTC flow is not available for free."""
    for fn in (_flow_kraken, _flow_binance, _flow_okx):
        try:
            res = fn()
            if res:
                _health("flow", True, res["source"] + " (proxy)")
                return res
        except Exception as e:
            _err("flow", e)
    _health("flow", False, "all sources unreachable")
    return None
