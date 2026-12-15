"""Data collectors (v4). Sources: Yahoo Finance, Twelve Data, Finnhub, FRED, Google News RSS, Kraken/Binance/OKX.
Keys are read ONLY from environment variables (never stored in code):
    TWELVEDATA_API_KEY, FINNHUB_API_KEY, GEMINI_API_KEY
Every fetcher writes status to HEALTH (shown on dashboard) and errors to LAST_ERR (/status page)."""
import csv
import io
import os
import re
import threading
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
          ("gold", "market", "td", "sq", "fred", "news", "flow", "ai", "ds", "gq", "cal", "planet", "cot", "mfx")}
HEALTH["ai"] = {"ok": None, "detail": "key mil gayi, pehle jawab ka intezar"
                if (os.environ.get("GEMINI_API_KEY", "").strip() or os.environ.get("DEEPSEEK_API_KEY", "").strip()
                 or os.environ.get("GROQ_API_KEY", "").strip())
                else "not connected (GEMINI_API_KEY / DEEPSEEK_API_KEY nahi hai)"}
LAST_ERR = {}
_YB = {"until": 0.0, "bad": {}}   # circuit breaker: Yahoo blocked (429/403/timeout) or symbol missing (404)


def _get_inner(url, params, headers, total, read):
    deadline = time.time() + total
    r = requests.get(url, params=params, headers=headers or UA, timeout=(5, read), stream=True)
    chunks = []
    for ch in r.iter_content(4096):
        chunks.append(ch)
        if time.time() > deadline:
            r.close()
            raise TimeoutError(f"{url[:60]}... took longer than {total:.0f}s")
    r._content = b"".join(chunks)
    r._content_consumed = True
    return r


def bounded_get(url, params=None, total=15.0, headers=None, read=6):
    """requests.get with a HARD total deadline. Plain timeout= only limits each socket read, so a server that trickles
    one byte at a time can hang a thread for minutes (even a chunk loop only checks the clock when a chunk is full).
    The download therefore runs in a helper thread and the caller stops waiting after `total` seconds, whatever happens.
    Returns a Response-like object (status_code, text, json(), raise_for_status())."""
    box = {}

    def work():
        try:
            box["r"] = _get_inner(url, params, headers, total, read)
        except BaseException as e:       # noqa: BLE001 - re-raised in the caller below
            box["e"] = e

    t = threading.Thread(target=work, daemon=True, name="http-get")
    t.start()
    t.join(total + 1.0)
    if t.is_alive():
        raise TimeoutError(f"{url[:60]}... took longer than {total:.0f}s")
    if "e" in box:
        raise box["e"]
    return box["r"]


def key(name):
    return os.environ.get(name, "").strip()


def _health(name, ok, detail):
    HEALTH[name] = {"ok": ok, "detail": detail}


_SECRET_ENV = ("GEMINI_API_KEY", "TWELVEDATA_API_KEY", "FINNHUB_API_KEY", "TELEGRAM_BOT_TOKEN", "TELEGRAM_CHAT_ID",
               "MYFXBOOK_EMAIL", "MYFXBOOK_PASSWORD", "DEEPSEEK_API_KEY", "GROQ_API_KEY")


def redact(text):
    """Removes keys/tokens/passwords from any text before it is stored, shown on /status or sent anywhere."""
    t = str(text)
    t = re.sub(r"(?i)((?:api[_-]?)?key|token|apikey|password|session|email)=[^&\s'\")]+", r"\1=***", t)
    t = re.sub(r"bot\d{5,}:[A-Za-z0-9_-]{20,}", "bot***", t)
    for n in _SECRET_ENV:
        v = os.environ.get(n, "").strip()
        if len(v) >= 6:
            t = t.replace(v, "***")
    return t


def _err(name, e):
    LAST_ERR[name] = redact(repr(e))[:220]


_BRK = {}   # host group -> {"until": ts, "n": consecutive failures}   (circuit breaker for optional feeds)
_BRK_LOCK = threading.Lock()


def guarded_get(group, url, **kw):
    """bounded_get with a circuit breaker per feed group. A feed that times out / is blocked (FRED, Forex Factory, Finnhub ...)
    is skipped for 30s, 60s, 2min ... up to 15min instead of making every cycle wait for its timeout again."""
    now = time.time()
    with _BRK_LOCK:
        b = _BRK.setdefault(group, {"until": 0.0, "n": 0})
        if now < b["until"]:
            raise RuntimeError(f"{group} paused {int(b['until'] - now)}s (blocked / too many errors)")

    def bad():
        with _BRK_LOCK:
            b["n"] += 1
            b["until"] = time.time() + min(900, 30 * 2 ** (b["n"] - 1))

    try:
        r = bounded_get(url, **kw)
    except Exception:
        bad()
        raise
    if r.status_code in (403, 429) or r.status_code >= 500:
        bad()
    else:
        with _BRK_LOCK:
            b["n"], b["until"] = 0, 0.0
    return r


# ------------------------------------------------------------ Yahoo prices
def _yahoo_chart(sym, interval, rng):
    now = time.time()
    bad = f"{sym}|{interval}"
    if now < _YB["until"] or now < _YB["bad"].get(bad, 0):
        return None
    for host in ("query1", "query2"):
        try:
            r = bounded_get(f"https://{host}.finance.yahoo.com/v8/finance/chart/{quote(sym)}",
                            params={"interval": interval, "range": rng}, total=12)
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
        except (requests.Timeout, requests.ConnectionError, TimeoutError) as e:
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
    r = bounded_get("https://api.kraken.com/0/public/OHLC",
                    params={"pair": "PAXGUSD", "interval": 1}, total=12).json()
    res = r["result"]
    rows = res[next(k for k in res if k != "last")]
    return pd.Series([float(x[4]) for x in rows],
                     index=pd.to_datetime([int(x[0]) for x in rows], unit="s", utc=True), dtype="float64")


def _fred_series(sid):
    r = guarded_get("fred", f"https://fred.stlouisfed.org/graph/fredgraph.csv?id={sid}", total=20, read=12)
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
    """Fast gold feed (1-minute bars). Returns stats dict or None.
    Order: Twelve Data XAU/USD (real spot, same level as the verified price) -> Yahoo (spot, else GC=F futures) -> Kraken PAXG."""
    st = None
    td = _TD["s"]
    if td is not None:
        td_age = time.time() - td.index[-1].timestamp()
        # market open: the series must be recent (it is refreshed every 2 min); market closed: Friday's last bar is the truth
        if td_age < 420 or (not gold_market_open() and time.time() - _TD["t"] < 6 * 3600):
            st = _stats(td, "TwelveData")
            st["sym"] = "XAU/USD"
    if st is None:
        for sym in SYMBOLS["gold"]:
            s = _yahoo_series(sym, PLANS_FAST)
            if s is not None:
                st = _stats(s, "Yahoo")
                st["sym"] = sym
                break
    if st is None and _TD["s"] is not None and time.time() - _TD["t"] < 900:
        st = _stats(_TD["s"], "TwelveData")
        st["sym"] = "XAU/USD"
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
_TDH = {"df": None}          # 1-minute OHLC history (UTC index; columns open/high/low/close) for the planet indicator
_TDQ = {"day": "", "n": 0, "block": 0.0}   # credits used today (UTC day) + "do not call before" time
_TD_KEEP = 6000


def td_history():
    """Copy of the 1-minute OHLC history (or None)."""
    d = _TDH["df"]
    return d.copy() if d is not None else None


def _td_block_until_midnight():
    t = time.time()
    return (t // 86400 + 1) * 86400 + 30


def fetch_twelvedata():
    """Twelve Data XAU/USD 1-minute candles (1 credit per call whatever the size; every 2 min while the market is open = 720/day of 800 free).
    First call loads up to 5000 candles, later calls only fetch the gap and merge it into the history."""
    k = key("TWELVEDATA_API_KEY")
    if not k:
        _health("td", None, "no key")
        return None
    now = time.time()
    day = time.strftime("%Y-%m-%d", time.gmtime())
    if _TDQ["day"] != day:
        _TDQ["day"], _TDQ["n"] = day, 0
    have = _TD["s"] is not None
    if have and not gold_market_open() and now - _TD["t"] < 1800:
        return {"p": float(_TD["s"].iloc[-1]), "ts": _TD["s"].index[-1].timestamp()}   # weekend: no need to spend credits
    if now < _TDQ["block"]:
        _health("td", False, "credits finished / waiting, resumes automatically")
        return None
    if have and _TDQ["n"] >= 760:                                                         # free plan = 800 credits/day
        _health("td", False, f"daily credit cap reached ({_TDQ['n']}), resumes after 00:00 UTC")
        return None
    hist = _TDH["df"]
    if hist is None or len(hist) == 0:
        size = 5000
    else:
        gap = (now - hist.index[-1].timestamp()) / 60.0
        size = int(max(30, min(5000, gap + 6)))
    try:
        _TDQ["n"] += 1
        r = bounded_get("https://api.twelvedata.com/time_series",
                        params={"symbol": "XAU/USD", "interval": "1min", "outputsize": size,
                                "timezone": "UTC", "apikey": k}, total=20, read=15).json()
        vals = r.get("values")
        if not vals:
            msg = str(r.get("message") or r)[:200]
            low = msg.lower()
            if "run out of api credits" in low or "daily" in low and "credit" in low:
                _TDQ["block"] = _td_block_until_midnight()
            elif "current minute" in low or "per minute" in low:
                _TDQ["block"] = now + 65
            raise RuntimeError(msg[:140])
        vals = list(reversed(vals))  # API gives newest first
        idx = pd.to_datetime([v["datetime"] for v in vals], utc=True)
        df = pd.DataFrame({c: [float(v[c]) for v in vals] for c in ("open", "high", "low", "close")},
                          index=idx, dtype="float64")
        if hist is not None and len(hist):
            df = pd.concat([hist, df])
            df = df[~df.index.duplicated(keep="last")].sort_index()
        df = df.iloc[-_TD_KEEP:]
        _TDH["df"] = df
        s = df["close"].iloc[-1500:]      # ~25h of 1-minute closes: enough for a real 4h and 24h change
        _TD["s"], _TD["t"] = s, time.time()
        _health("td", True, f"XAU/USD {s.iloc[-1]:,.2f}")
        return {"p": float(s.iloc[-1]), "ts": s.index[-1].timestamp()}
    except Exception as e:
        _err("twelvedata", e)
        _health("td", False, "error (/status dekhein)")
        return None


def td_backfill(pages=12, pause=8.0):
    """Walks backwards through Twelve Data's 1-minute history (5000 candles = 1 credit per page, free plan allows 8 calls/min)
    and returns live history + older candles as one DataFrame (used only by the planet back-test, never mixed into live data)."""
    k = key("TWELVEDATA_API_KEY")
    hist = _TDH["df"]
    if not k or hist is None or len(hist) == 0:
        return None
    frames, cur = [hist], hist.index[0]
    for i in range(pages):
        if _TDQ["n"] >= 650 or time.time() < _TDQ["block"]:
            break
        end = (cur - pd.Timedelta(minutes=1)).strftime("%Y-%m-%d %H:%M:%S")
        _TDQ["n"] += 1
        r = bounded_get("https://api.twelvedata.com/time_series",
                        params={"symbol": "XAU/USD", "interval": "1min", "outputsize": 5000, "end_date": end,
                                "timezone": "UTC", "apikey": k}, total=30, read=20).json()
        vals = r.get("values")
        if not vals:
            low = str(r.get("message") or "").lower()
            if "run out of api credits" in low:
                _TDQ["block"] = _td_block_until_midnight()
            raise RuntimeError(str(r.get("message") or r)[:140])
        vals = list(reversed(vals))
        df = pd.DataFrame({c: [float(v[c]) for v in vals] for c in ("open", "high", "low", "close")},
                          index=pd.to_datetime([v["datetime"] for v in vals], utc=True), dtype="float64")
        if df.index[0] >= cur:
            break
        frames.append(df)
        cur = df.index[0]
        if len(vals) < 4000:        # reached the start of the available history
            break
        if i < pages - 1:
            time.sleep(pause)
    out = pd.concat(frames)
    return out[~out.index.duplicated(keep="last")].sort_index()


quote_twelvedata = fetch_twelvedata


def verify_gold(quotes, closed=False):
    """Cross-check gold SPOT from independent sources. status: verified / single / conflict / none.
    Futures (GC=F) are NEVER used here: futures trade ~$10-25 above spot and would always look like a 'conflict'.
    Majority rule: 2+ sources agreeing within tolerance = verified (a single outlier source is flagged, not fatal).
    closed=True (weekend): every quote is old by definition, so ages are ignored and all sources are compared."""
    now = time.time()
    items = [(n, q) for n, q in quotes.items() if q and n in SPOT_SOURCES]
    if not items:
        return {"status": "none", "price": None, "sources": [], "spread": 0.0, "tol": 0.0}
    if closed:
        use = items
    else:
        fresh = [(n, q) for n, q in items if now - q["ts"] <= 1200]
        use = fresh or items  # all stale = compare anyway
    prices = sorted(q["p"] for _, q in use)
    mid = len(prices) // 2
    med = prices[mid] if len(prices) % 2 else (prices[mid - 1] + prices[mid]) / 2
    tol = max(2.0, med * 0.0008)
    if closed:
        tol = max(tol, 8.0)       # no trading: each source froze at a slightly different last tick (seen: $5 apart)
    else:
        gap = max(q["ts"] for _, q in use) - min(q["ts"] for _, q in use)
        tol += min(6.0, 0.04 * max(0.0, gap))   # a quote that is 2 min older can legitimately differ by a few $ in a fast move
    best = []
    for _, q0 in use:                       # largest group of sources within tol of each other
        grp = [(n, q) for n, q in use if abs(q["p"] - q0["p"]) <= tol]
        if len(grp) > len(best):
            best = grp
    spread = max(q["p"] for _, q in use) - min(q["p"] for _, q in use)
    if len(use) == 1:
        status, price = "single", use[0][1]["p"]
    elif len(best) >= 2:
        gp = sorted(q["p"] for _, q in best)
        price = gp[len(gp) // 2] if len(gp) % 2 else (gp[len(gp) // 2 - 1] + gp[len(gp) // 2]) / 2
        status = "verified"
        spread = max(gp) - min(gp)
    else:
        status, price = "conflict", med
    srcs = [{"name": n, "p": q["p"], "ok": abs(q["p"] - price) <= tol} for n, q in use]
    return {"status": status, "price": price, "sources": srcs, "spread": spread, "tol": tol}


def gold_market_open(now=None):
    """Spot gold hours: Sunday 6pm ET -> Friday 5pm ET (weekend = closed). Independent of any data feed."""
    now = now or time.time()
    try:
        t = pd.Timestamp(now, unit="s", tz="UTC").tz_convert("America/New_York")
    except Exception:
        t = pd.Timestamp(now, unit="s", tz="UTC") - pd.Timedelta(hours=5)
    wd, h = t.weekday(), t.hour + t.minute / 60
    if wd == 5 or (wd == 4 and h >= 17) or (wd == 6 and h < 18):
        return False
    return True


# ------------------------------------------------------------ economic calendar
CAL_HOSTS = ["https://nfs.faireconomy.media", "https://cdn-nfs.faireconomy.media"]
CAL_FILES = ["ff_calendar_thisweek.json", "ff_calendar_nextweek.json"]
# Official schedules (checked 29 Nov 2026): BLS release calendar (bls.gov/schedule) and Fed FOMC calendar (federalreserve.gov).
# (date, time in New York, title, impact). Used when the free live feed is blocked. Extend this list every few months.
SCHEDULE = [
    ("2026-12-01", 10.0, "JOLTS Job Openings (BLS)", "Medium"),
    ("2026-12-04", 8.5, "Non-Farm Payrolls / Employment Situation (BLS)", "High"),
    ("2026-12-09", 14.0, "FOMC Rate Decision (Fed)", "High"),
    ("2026-12-10", 8.5, "CPI Inflation (BLS)", "High"),
    ("2026-12-15", 8.5, "PPI (BLS)", "High"),
    ("2027-01-05", 10.0, "JOLTS Job Openings (BLS)", "Medium"),
    ("2027-01-08", 8.5, "Non-Farm Payrolls / Employment Situation (BLS)", "High"),
    ("2027-01-13", 8.5, "CPI Inflation (BLS)", "High"),
    ("2027-01-14", 8.5, "PPI (BLS)", "High"),
    ("2027-01-27", 14.0, "FOMC Rate Decision (Fed)", "High"),
    ("2027-02-02", 10.0, "JOLTS Job Openings (BLS)", "Medium"),
    ("2027-02-05", 8.5, "Non-Farm Payrolls / Employment Situation (BLS)", "High"),
    ("2027-02-11", 8.5, "CPI Inflation (BLS)", "High"),
    ("2027-02-12", 8.5, "PPI (BLS)", "High"),
    ("2027-03-17", 14.0, "FOMC Rate Decision (Fed)", "High"),
]
CAL_KEY_RE = re.compile(r"cpi|ppi|fomc|fed|powell|payroll|nonfarm|employment|unemployment|jobless|claims|gdp|pce|"
                        r"retail sales|ism|interest rate|inflation|jolts|adp", re.I)
_CAL = {"events": [], "t": 0.0}


def _et_to_utc(date_str, hour_et):
    """Eastern time -> UTC unix seconds (handles daylight saving)."""
    h = int(hour_et)
    m = int(round((hour_et - h) * 60))
    try:
        return pd.Timestamp(f"{date_str} {h:02d}:{m:02d}", tz="America/New_York").tz_convert("UTC").timestamp()
    except Exception:  # no tz database: assume winter time (EST = UTC-5)
        return pd.Timestamp(f"{date_str} {h:02d}:{m:02d}").tz_localize("UTC").timestamp() + 5 * 3600


def static_events(now=None):
    """Fallback when the free calendar feed is blocked: the official BLS/Fed dates in SCHEDULE (exact days and times)."""
    now = now or time.time()
    out = []
    for ds, hr, title, impact in SCHEDULE:
        ts = _et_to_utc(ds, hr)
        out.append({"title": title, "impact": impact, "ts": ts, "key": f"{title}|{int(ts)}",
                    "forecast": "", "previous": ""})
    return [e for e in out if e["ts"] > now - 3600]


def fetch_calendar():
    """US high-impact releases (CPI, PPI, FOMC, jobs, ...) with exact time. Free public feed, no key.
    The feed rate-limits hard, so call it at most every ~30 min. If it is unreachable, static FOMC/NFP dates are used."""
    events, ok_any, live_titles = [], False, set()
    for fname in CAL_FILES:
        got = False
        for host in CAL_HOSTS:
            try:
                r = guarded_get("calendar", f"{host}/{fname}", total=12)
                if r.status_code == 404:      # next week's file is published later
                    got = True
                    break
                r.raise_for_status()
                ok_any = got = True
                for x in r.json():
                    title, country, impact = x.get("title", ""), x.get("country", ""), x.get("impact", "")
                    if country != "USD":
                        continue
                    if impact != "High" and not (impact == "Medium" and CAL_KEY_RE.search(title)):
                        continue
                    ts = pd.Timestamp(x["date"]).timestamp()
                    events.append({"title": title, "impact": impact, "ts": ts, "key": f"{title}|{int(ts)}",
                                   "forecast": x.get("forecast") or "", "previous": x.get("previous") or ""})
                    live_titles.add(title)
                break
            except Exception as e:
                _err("calendar", f"{host}: {e!r}")
        if not got:
            continue
    if ok_any:
        events.sort(key=lambda e: e["ts"])
        _CAL["events"], _CAL["t"] = events, time.time()
        _health("cal", True, f"{len(events)} US events (live feed)")
        return events
    fb = static_events()
    if fb:
        fb.sort(key=lambda e: e["ts"])
        _CAL["events"], _CAL["t"] = fb, time.time()
        _health("cal", True, f"live feed blocked - {len(fb)} official BLS/Fed dates in use")
        return fb
    _health("cal", False, "calendar unreachable (news-based triggers still work)")
    return None


def _walk_numbers(o, key_name, out):
    if isinstance(o, dict):
        for k, v in o.items():
            if k == key_name and isinstance(v, (int, float)):
                out.append(float(v))
            else:
                _walk_numbers(v, key_name, out)
    elif isinstance(o, list):
        for v in o:
            _walk_numbers(v, key_name, out)


def quote_swissquote():
    """Swissquote public bank feed: real XAU/USD spot bid/ask, no key. Median of all quoted mids."""
    try:
        r = bounded_get("https://forex-data-feed.swissquote.com/public-quotes/bboquotes/instrument/XAU/USD", total=10)
        r.raise_for_status()
        j = r.json()
        bids, asks = [], []
        _walk_numbers(j, "bid", bids)
        _walk_numbers(j, "ask", asks)
        n = min(len(bids), len(asks))
        if n == 0:
            raise ValueError("no bid/ask in response")
        mids = sorted((b + a) / 2 for b, a in zip(bids[:n], asks[:n]) if 500 < b < 20000)
        if not mids:
            raise ValueError("bid/ask out of range")
        p = mids[len(mids) // 2]
        ts = time.time()
        if isinstance(j, list) and j and isinstance(j[0], dict) and j[0].get("ts"):
            t = float(j[0]["ts"])
            ts = t / 1000 if t > 1e11 else t
        _health("sq", True, f"XAU/USD {p:,.2f}")
        return {"p": p, "ts": ts}
    except Exception as e:
        _err("swissquote", e)
        _health("sq", False, "error (/status dekhein)")
        return None


SPOT_SOURCES = ("TwelveData", "Swissquote", "Yahoo")   # Yahoo only when it is real spot (XAUUSD=X)


# ------------------------------------------------------------------- FRED
def _fred(series_id):
    r = guarded_get("fred", f"https://fred.stlouisfed.org/graph/fredgraph.csv?id={series_id}", total=20, read=12)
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
    _health("fred", ok > 0, f"{ok}/2 series" if ok else "FRED unreachable (Fed rate/real yield tile band)")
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
        r = guarded_get("gnews", url, total=15)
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
            r = guarded_get("finnhub", "https://finnhub.io/api/v1/news", params={"category": cat, "token": k}, total=12).json()
            if not isinstance(r, list):
                raise RuntimeError(str(r)[:80])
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


# ------------------------------------------------- positioning: CFTC COT + Myfxbook retail sentiment
_POS = {"cot": None, "cot_t": 0.0, "mfx": None, "mfx_t": 0.0, "mfx_block": 0.0, "sess": None}


def fetch_cot():
    """CFTC Commitments of Traders, gold (COMEX 088691), disaggregated futures-only, 'managed money' = speculators.
    Published weekly (Friday, data as of Tuesday), so it is cached for 6 hours. Public, no key."""
    now = time.time()
    if _POS["cot"] and now - _POS["cot_t"] < 6 * 3600:
        return _POS["cot"]
    try:
        r = guarded_get("cftc", "https://publicreporting.cftc.gov/resource/72hh-3qpy.json",
                        params={"cftc_contract_market_code": "088691", "$order": "report_date_as_yyyy_mm_dd DESC", "$limit": "14"},
                        total=20, read=15)
        r.raise_for_status()
        rows = r.json()
        if not rows:
            raise ValueError("empty answer")

        def net(x):
            return int(float(x["m_money_positions_long_all"])) - int(float(x["m_money_positions_short_all"]))
        a = rows[0]
        lo, sh = int(float(a["m_money_positions_long_all"])), int(float(a["m_money_positions_short_all"]))
        out = {"date": str(a["report_date_as_yyyy_mm_dd"])[:10], "long": lo, "short": sh, "net": lo - sh,
               "d_net": (net(a) - net(rows[1])) if len(rows) > 1 else None, "long_pct": lo / (lo + sh) * 100 if lo + sh else 50.0,
               "hist": [(str(x["report_date_as_yyyy_mm_dd"])[:10], net(x)) for x in reversed(rows)]}   # oldest -> newest
        _POS["cot"], _POS["cot_t"] = out, now
        _health("cot", True, f"COT {out['date']} net {out['net']:,}")
        return out
    except Exception as e:
        _err("cot", e)
        _health("cot", False, "COT nahi mila (CFTC site / network)")
        _POS["cot_t"] = now - 6 * 3600 + 600        # retry in 10 min
        return _POS["cot"]


def fetch_myfxbook():
    """Myfxbook community outlook (retail traders' long/short %). Needs YOUR free Myfxbook account: set MYFXBOOK_EMAIL and
    MYFXBOOK_PASSWORD on Render. Without them this feed stays off."""
    em, pw = key("MYFXBOOK_EMAIL"), key("MYFXBOOK_PASSWORD")
    if not em or not pw:
        _health("mfx", None, "off (MYFXBOOK_EMAIL / MYFXBOOK_PASSWORD Render mein daalein)")
        return None
    now = time.time()
    if now < _POS["mfx_block"]:                  # API limit hit: stay quiet, keep last value
        return _POS["mfx"]
    if _POS["mfx"] and now - _POS["mfx_t"] < 3600:   # Myfxbook API has a small daily quota: 1 call/hour
        return _POS["mfx"]
    try:
        for attempt in (0, 1):
            if not _POS["sess"]:
                r = guarded_get("myfxbook", "https://www.myfxbook.com/api/login.json", params={"email": em, "password": pw}, total=15)
                j = r.json()
                if j.get("error"):
                    raise RuntimeError("login: " + str(j.get("message"))[:60])
                _POS["sess"] = j["session"]
            r = guarded_get("myfxbook", "https://www.myfxbook.com/api/get-community-outlook.json",
                            params={"session": _POS["sess"]}, total=15)
            j = r.json()
            if j.get("error"):
                _POS["sess"] = None              # session expired: log in again once
                if attempt == 0:
                    continue
                raise RuntimeError(str(j.get("message"))[:60])
            for x in j.get("symbols", []):
                if str(x.get("name", "")).upper().replace("/", "") in ("XAUUSD", "GOLD"):
                    out = {"long_pct": float(x["longPercentage"]), "short_pct": float(x["shortPercentage"]),
                           "long_vol": float(x.get("longVolume") or 0), "short_vol": float(x.get("shortVolume") or 0)}
                    _POS["mfx"], _POS["mfx_t"] = out, now
                    _health("mfx", True, f"retail long {out['long_pct']:.0f}% / short {out['short_pct']:.0f}%")
                    return out
            raise RuntimeError("XAUUSD not in answer")
    except Exception as e:
        _err("myfxbook", e)
        if "limit" in str(e).lower():
            _POS["mfx_block"] = now + 3 * 3600
            _health("mfx", False, "Myfxbook daily limit - 3 ghante baad dobara (purani value dikh rahi hai)")
        else:
            _health("mfx", False, "Myfxbook error (/status dekhein)")
        return _POS["mfx"]


# --------------------------------------------------------------- order flow
def _flow_kraken():
    r = bounded_get("https://api.kraken.com/0/public/Trades",
                    params={"pair": "PAXGUSD", "count": 1000}, total=12).json()
    res = r["result"]
    tr = res[next(k for k in res if k != "last")]
    buy = sum(float(x[1]) for x in tr if x[3] == "b")
    sell = sum(float(x[1]) for x in tr if x[3] == "s")
    if buy + sell <= 0:
        raise ValueError("no trades")
    imb = None
    try:
        d = bounded_get("https://api.kraken.com/0/public/Depth",
                        params={"pair": "PAXGUSD", "count": 50}, total=12).json()["result"]
        book = d[next(iter(d))]
        bids = sum(float(x[0]) * float(x[1]) for x in book["bids"])
        asks = sum(float(x[0]) * float(x[1]) for x in book["asks"])
        imb = bids / (bids + asks) if bids + asks else None
    except Exception:
        pass
    return {"source": "Kraken PAXG/USD", "buy_ratio": buy / (buy + sell), "book_imbalance": imb, "n": len(tr)}


def _flow_binance():
    t = bounded_get("https://api.binance.com/api/v3/aggTrades",
                    params={"symbol": "PAXGUSDT", "limit": 1000}, total=12).json()
    if not isinstance(t, list):
        raise RuntimeError("Binance: " + str(t)[:80])          # e.g. blocked region answer (a dict, not trades)
    buy = sum(float(x["q"]) for x in t if not x["m"])
    sell = sum(float(x["q"]) for x in t if x["m"])
    if buy + sell <= 0:
        raise ValueError("no trades")
    return {"source": "Binance PAXG/USDT", "buy_ratio": buy / (buy + sell), "book_imbalance": None, "n": len(t)}


def _flow_okx():
    t = bounded_get("https://www.okx.com/api/v5/market/trades",
                    params={"instId": "XAUT-USDT", "limit": 500}, total=12).json()["data"]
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
            _err("flow_" + fn.__name__.replace("_flow_", ""), e)
    _health("flow", False, "all sources unreachable")
    return None
