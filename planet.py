"""Sun + All Planets Reversal Indicator: Python port of the user's TradingView Pine v5 script, plus TP/SL and a live track record.

PART 1 (ENTRY, class Engine) is a bar-by-bar transcription of the Pine script. Nothing in it may be "improved":
same inputs, same maths, same order of checks, so that the arrows match TradingView on the same candles.
The Pine line numbers are quoted in the comments.
PART 2 (TP/SL, make_trade) is our addition. It never changes WHEN a signal fires, only what the trader is told to do after it fired.
PART 3 (Manager) feeds the engines with closed candles built from the 1-minute XAU/USD history, tracks every signal
(TP1 / TP2 / SL / expired) and keeps the statistics.

This module needs no network and no Dash: it only receives a pandas DataFrame of 1-minute candles (UTC index, columns open/high/low/close).
"""
import json
import math
import os
import threading
import time
from collections import Counter, deque

import pandas as pd

# ====================================================================== PART 1: PINE INPUTS (do not change)
PINE = {
    "use_auto_anchor": True,      # useAutoAnchor
    "manual_anchor": 3950.0,      # manualAnchor
    "lookback": 120,              # lookbackBars
    "price_scale": 1.0,           # priceScale
    "show_arrows": True,          # showArrows
    "auto_tf_scale": True,        # autoTfScale
    "hit_tol": 1.0,               # hitTolPts   (only used when auto_tf_scale is False)
    "rev_move": 2.0,              # revMovePts  (only used when auto_tf_scale is False)
    "cooldown": int(os.environ.get("PLANET_COOLDOWN", "12") or 12),   # cooldownBars (Pine default 12 = 3 hours on M15; env PLANET_COOLDOWN overrides)
    "only_time_zone": False,      # onlyTimeZone
    "tz": "Asia/Dubai",           # tzName
    "hr1": 17, "hr2": 20,         # hr1 / hr2
    "mintick": 0.01,              # syminfo.mintick of the chart symbol (XAUUSD: 0.01 on most feeds, 0.001 on some)
}
# addPlanetSet(...) calls, in the same order as the Pine script (all planets switched on)
PLANETS = (("☉", "Sun", 1.00), ("☽", "Moon", 1.03), ("☿", "Mercury", 1.06), ("♀", "Venus", 1.09), ("♂", "Mars", 1.12),
           ("♃", "Jupiter", 1.18), ("♄", "Saturn", 1.22), ("♅", "Uranus", 1.25), ("♆", "Neptune", 1.28))
DEGREES = (0, 90, 180, 270)

# ====================================================================== PART 2: TP/SL SETTINGS (our addition)
TFS = (15,)              # candle sizes (minutes) shown on the dashboard; the indicator itself works on any timeframe
SL_BUF_ATR = 0.5          # SL is placed this many ATR BEYOND the planetary line / signal-candle extreme ("had se door")
MIN_RISK_ATR = 0.8        # SL is never closer to entry than this many ATR (keeps SL out of the normal noise)
TP1_R = 1.0               # TP1 = entry + 1.0 x risk  (near target: hit more often)
TP2_R = 2.0               # TP2 = entry + 2.0 x risk
LINE_GAP_ATR = 0.1        # "flexible" targets: if a planetary line sits before a target, the target moves to just before the line
MIN_TP1_R = 0.6           # ...but TP1 is never pulled closer than 0.6 x risk
HOLD_S = 24 * 3600        # the side list and statistics only show the last 24 hours
CFG_VER = "v8.3"          # rows saved with other settings are dropped on load
# TP/SL profiles (all run side by side on every signal; the dashboard shows one, the others are kept as a live "shadow test")
PROFILES = {
    "tight": {"buf": 0.5, "minr": 0.8, "tp1": 1.0, "tp2": 2.0},   # SL close to the line (v8.1 behaviour): hit most often
    "wide": {"buf": 1.0, "minr": 1.2, "tp1": 1.0, "tp2": 2.0},    # SL 1 ATR beyond the line: survives normal gold noise better
    "far": {"buf": 1.0, "minr": 1.2, "tp1": 1.5, "tp2": 3.0},     # same SL, bigger targets
}
DEFAULT_PROFILE = "wide"
PIP = 0.10                # 1 pip of gold = $0.10 (10 pips = $1, 100 pips = $10)
MIN_BT_TRADES = 30        # a profile is only chosen from the backtest when it has at least this many finished trades
EXPIRE_S = 24 * 3600      # a signal that touched neither TP1 nor SL within 24h is marked expired
KEEP_ROWS = 800
LOG_PATH = os.environ.get("PLANET_LOG_PATH", "planet_log.json")


# ====================================================================== PART 1: ENTRY ENGINE
def planet_price(root_base, factor, deg, price_scale):
    """Pine lines 45-49 (planetPrice). math.round() in Pine = nearest integer, ties rounded up."""
    offset = (deg / 360.0) * factor
    idx = math.floor((root_base - offset) / factor + 0.5)
    r = idx * factor + offset
    return max(r, 0.1) ** 2 * price_scale


def level_set(anchor, P=PINE):
    """Pine lines 42-43 and 55-79: every planetary line for this anchor, in Pine's order. Returns [(price, name), ...]."""
    root_base = math.sqrt(max(anchor / P["price_scale"], 1.0))
    out = []
    for sym, name, factor in PLANETS:
        for deg in DEGREES:
            out.append((planet_price(root_base, factor, deg, P["price_scale"]), f"{sym} {name} {deg}°"))
    return out


class Engine:
    """Runs the indicator candle by candle, exactly like Pine's bar-by-bar execution. feed() gets CLOSED candles only."""

    def __init__(self, tf_min, P=PINE):
        self.tf, self.P = tf_min, P
        self.n = 0                                   # bar_index of the next candle
        self.hs = deque(maxlen=P["lookback"])        # last lookbackBars highs / lows (for ta.highest / ta.lowest)
        self.ls = deque(maxlen=P["lookback"])
        self.prev = None                             # (high, low, close) of the previous candle: high[1], low[1], close[1]
        self.tr_seed = []                            # first 14 true ranges: ta.rma() starts from their average
        self.atr = None                              # ta.atr(14) = ta.rma(ta.tr(true), 14)
        self.last_bar = -999                         # var int lastBar
        self.last_side = 0                           # var int lastSide  (1 = bullish, -1 = bearish)
        self.last_ts = None                          # open time of the newest candle processed
        self.last_close = None
        self.levels = []                             # [(price, name)] of the newest candle (what Pine draws on the last bar)
        self.emitted = 0

    def feed(self, ts, o, h, l, c):
        P = self.P
        i = self.n
        self.n += 1
        self.last_ts, self.last_close = ts, c

        # ta.tr(true) and ta.atr(14)  (Pine lines 118-120)
        if self.prev is None:
            tr = h - l
        else:
            pc = self.prev[2]
            tr = max(h - l, abs(h - pc), abs(l - pc))
        if self.atr is None:
            self.tr_seed.append(tr)
            if len(self.tr_seed) == 14:
                self.atr = sum(self.tr_seed) / 14.0
        else:
            self.atr = (self.atr * 13.0 + tr) / 14.0

        # ta.highest(high, n) / ta.lowest(low, n) include the current candle (Pine line 42)
        self.hs.append(h)
        self.ls.append(l)
        prev, self.prev = self.prev, (h, l, c)

        if P["use_auto_anchor"]:
            if len(self.hs) < P["lookback"]:
                return None                          # Pine: na until enough candles -> no levels, no signal
            anchor = (max(self.hs) + min(self.ls)) / 2.0
        else:
            anchor = P["manual_anchor"]
        lv = level_set(anchor, P)
        self.levels = lv
        if self.atr is None or prev is None:
            return None                              # Pine: atr = na -> every comparison is false
        ph, pl = prev[0], prev[1]                    # high[1], low[1]

        if P["auto_tf_scale"]:                       # Pine lines 119-120
            tol = max(self.atr * 0.25, P["mintick"] * 5)
            mv = max(self.atr * 0.45, P["mintick"] * 10)
        else:
            tol, mv = P["hit_tol"], P["rev_move"]

        # Pine lines 106-110 and 125-126
        time_pass = True
        if P["only_time_zone"]:
            hour = ts.tz_convert(P["tz"]).hour
            time_pass = hour == P["hr1"] or hour == P["hr2"]
        cool_pass = (i - self.last_bar) >= P["cooldown"]

        bull = bear = None
        for price, name in lv:                       # Pine lines 134-140 (first match wins)
            hit_low = abs(pl - price) <= tol or abs(l - price) <= tol or (l <= price and c > price)
            move_up = c > o and (c - price) >= mv and c > ph
            if hit_low and move_up:
                bull = (price, name)
                break
        for price, name in lv:                       # Pine lines 143-149
            hit_high = abs(ph - price) <= tol or abs(h - price) <= tol or (h >= price and c < price)
            move_down = c < o and (price - c) >= mv and c < pl
            if hit_high and move_down:
                bear = (price, name)
                break

        green = P["show_arrows"] and time_pass and cool_pass and bull is not None and self.last_side != 1     # line 151
        red = P["show_arrows"] and time_pass and cool_pass and bear is not None and self.last_side != -1      # line 152
        if not (green or red):
            return None
        self.last_bar = i
        self.last_side = 1 if green else -1
        price, name = bull if green else bear
        first = self.emitted == 0
        self.emitted += 1
        return {"ts": ts.timestamp(), "side": self.last_side, "planet": name, "level": price,
                "o": o, "h": h, "l": l, "c": c, "atr": self.atr, "levels": [p for p, _ in lv], "warm": first}


# ====================================================================== PART 2: TP / SL
def make_trade(sig, prof=None):
    """Entry = close of the signal candle (the indicator confirms on the candle close).
    SL sits beyond the planetary line and the signal candle's extreme (SL_BUF_ATR x ATR further), never closer than MIN_RISK_ATR x ATR.
    TP1 = entry +/- TP1_R x risk, TP2 = entry +/- TP2_R x risk. Also reports the nearest planetary lines around entry."""
    p = prof or {"buf": SL_BUF_ATR, "minr": MIN_RISK_ATR, "tp1": TP1_R, "tp2": TP2_R}
    c, atr, lvl, levels = sig["c"], sig["atr"], sig["level"], sig["levels"]
    if sig["side"] == 1:
        sl = min(lvl, sig["l"]) - p["buf"] * atr
        risk = c - sl
        if risk < p["minr"] * atr:
            risk = p["minr"] * atr
            sl = c - risk
        tp1, tp2 = c + p["tp1"] * risk, c + p["tp2"] * risk
    else:
        sl = max(lvl, sig["h"]) + p["buf"] * atr
        risk = sl - c
        if risk < p["minr"] * atr:
            risk = p["minr"] * atr
            sl = c + risk
        tp1, tp2 = c - p["tp1"] * risk, c - p["tp2"] * risk
    above = [x for x in levels if x > c]
    below = [x for x in levels if x < c]
    line_up = min(above) if above else None
    line_dn = max(below) if below else None
    way = False
    gap = LINE_GAP_ATR * atr
    sgn = 1 if sig["side"] == 1 else -1
    ahead = sorted((x for x in levels if (x - c) * sgn > 0), key=lambda x: abs(x - c))      # lines in the trade direction, nearest first
    for x in ahead:                                           # TP1: stop just before the first line if it is not too close
        if abs(x - c) < abs(tp1 - c):
            cand = x - sgn * gap
            if (cand - c) * sgn >= MIN_TP1_R * risk:
                tp1, way = cand, True
            break
    for x in ahead:                                           # TP2: first line between TP1 and TP2
        if abs(tp1 - c) + 0.3 * risk <= abs(x - c) < abs(tp2 - c):
            tp2, way = x - sgn * gap, True
            break
    if abs(tp2 - c) < abs(tp1 - c) + 0.3 * risk:
        tp2 = c + sgn * (abs(tp1 - c) + 0.3 * risk)
    return {"entry": c, "sl": sl, "tp1": tp1, "tp2": tp2, "risk": risk, "line_up": line_up, "line_dn": line_dn, "way": way}


# ====================================================================== PART 3: TRACKING
def resolve(row, df1, now):
    """Walks the 1-minute candles after the signal and decides TP1 / TP2 / SL / expired.
    If SL and a target are touched inside the same minute we cannot know the order, so SL is assumed first (the pessimistic case).
    Once TP1 was reached first the signal counts as a win; it keeps running only to see whether TP2 is reached too."""
    if row.get("final"):
        return False
    start = pd.Timestamp(row["t_sig"], unit="s", tz="UTC")
    stop = pd.Timestamp(row["t_sig"] + EXPIRE_S, unit="s", tz="UTC")
    seg = df1.iloc[df1.index.searchsorted(start):df1.index.searchsorted(stop)]
    buy = row["side"] == "BUY"
    status, done = "OPEN", False
    for hi, lo in zip(seg["high"].values, seg["low"].values):
        sl_hit = lo <= row["sl"] if buy else hi >= row["sl"]
        t1_hit = hi >= row["tp1"] if buy else lo <= row["tp1"]
        t2_hit = hi >= row["tp2"] if buy else lo <= row["tp2"]
        if status == "OPEN":
            if sl_hit:
                status, done = "SL", True
                break
            if t2_hit:
                status, done = "TP2", True
                break
            if t1_hit:
                status = "TP1"
        else:                                         # TP1 already reached
            be_hit = lo <= row["entry"] if buy else hi >= row["entry"]
            if be_hit:
                done = True                           # after TP1 the stop moves to entry: it came back, trade closed, TP1 stays a win
                break
            if t2_hit:
                status, done = "TP2", True
                break
    if not done and now >= row["t_sig"] + EXPIRE_S:
        done = True
        if status == "OPEN":
            status = "EXP"
    changed = status != row["status"] or done != bool(row.get("final"))
    row["status"], row["final"] = status, done
    return changed


def stats_of(rows):
    rs = [r for r in rows if not r.get("warm")]
    c = Counter(r["status"] for r in rs)
    wins, loss = c["TP1"] + c["TP2"], c["SL"]
    resolved = wins + loss
    net = sum(abs(r["tp1"] - r["entry"]) / r["risk"] for r in rs if r["status"] in ("TP1", "TP2")) - loss
    return {"n": len(rs), "wins": wins, "tp2": c["TP2"], "sl": loss, "open": c["OPEN"], "exp": c["EXP"],
            "resolved": resolved, "win_pct": wins / resolved * 100 if resolved else None,
            "net_r": net, "live": sum(1 for r in rs if r.get("live"))}


def resolve_alts(row, df1, now):
    """The same signal tracked with every TP/SL profile (shadow test). Returns True if anything changed."""
    ch = False
    for name, a in (row.get("alts") or {}).items():
        t = {"side": row["side"], "t_sig": row["t_sig"], "entry": row["entry"], "sl": a["sl"], "tp1": a["tp1"], "tp2": a["tp2"],
             "status": a["status"], "final": a["final"]}
        if resolve(t, df1, now):
            a["status"], a["final"] = t["status"], t["final"]
            ch = True
    return ch


def shadow_stats(rows):
    """Win % / net R per profile over the given rows (finished trades only)."""
    out = {}
    for name in PROFILES:
        wins = loss = 0
        net = 0.0
        for r in rows:
            a = (r.get("alts") or {}).get(name)
            if not a or r.get("warm"):
                continue
            risk = abs(r["entry"] - a["sl"])
            if a["status"] in ("TP1", "TP2") and risk > 0:
                wins += 1
                net += abs(a["tp1"] - r["entry"]) / risk
            elif a["status"] == "SL":
                loss += 1
                net -= 1.0
        n = wins + loss
        out[name] = {"wins": wins, "sl": loss, "n": n, "win_pct": wins / n * 100 if n else None, "net_r": net,
                     "avg_pips": sum(abs(r["entry"] - r["alts"][name]["sl"]) for r in rows if r.get("alts") and not r.get("warm")) / max(1, len([r for r in rows if r.get("alts") and not r.get("warm")])) / PIP}
    return out


def backtest(df1, cooldowns=(12, 6, 3), tf=15):
    """Runs the indicator over a long 1-minute history with several cooldowns and all TP/SL profiles.
    Returns {"days", "bars", "rows": [{cd, prof, n, wins, sl, win_pct, net_r, per_day}]}. Uses the same Engine/make_trade/resolve as live."""
    bars = closed_bars(df1, tf)
    days = max(1.0, (df1.index[-1] - df1.index[0]).total_seconds() / 86400 * 5 / 7)       # trading days (weekends have no candles)
    end = df1.index[-1].timestamp()
    res = []
    for cd in cooldowns:
        eng = Engine(tf, dict(PINE, cooldown=cd))
        sigs = []
        for ts, b in zip(bars.index, bars.itertuples(index=False)):
            sg = eng.feed(ts, float(b.open), float(b.high), float(b.low), float(b.close))
            if sg:
                sigs.append(sg)
        rows = []
        for sg in sigs[1:]:                               # first signal after warm-up is skipped, like live
            t_sig = sg["ts"] + tf * 60
            row = {"side": "BUY" if sg["side"] == 1 else "SELL", "t_sig": t_sig, "entry": sg["c"], "alts": {}}
            for name, p in PROFILES.items():
                tr = make_trade(sg, p)
                row["alts"][name] = {"sl": tr["sl"], "tp1": tr["tp1"], "tp2": tr["tp2"], "status": "OPEN", "final": False}
            resolve_alts(row, df1, end)
            rows.append(row)
        sh = shadow_stats(rows)
        for name in PROFILES:
            x = sh[name]
            res.append({"cd": cd, "prof": name, "n": x["n"], "wins": x["wins"], "sl": x["sl"], "win_pct": x["win_pct"],
                        "net_r": x["net_r"], "signals": len(rows), "per_day": len(rows) / days})
    return {"days": days, "bars": len(bars), "rows": res, "t": time.time()}


BT = {"res": None, "running": False, "err": ""}


def best_profile():
    """Profile used for NEW signals: the best net-R profile of the backtest at the current cooldown (needs enough finished trades and a
    positive result), otherwise DEFAULT_PROFILE."""
    r = BT.get("res")
    if r:
        cand = [x for x in r["rows"] if x["cd"] == PINE["cooldown"] and x["n"] >= MIN_BT_TRADES and x["net_r"] > 0]
        if cand:
            return max(cand, key=lambda x: x["net_r"])["prof"]
    return DEFAULT_PROFILE


def closed_bars(df1, tf_min):
    """Candles of tf_min minutes built from the 1-minute data. A candle is complete only when the data already contains a
    1-minute candle at or after its end (so the candle still forming is never used and a signal can never repaint)."""
    if df1 is None or len(df1) == 0:
        return pd.DataFrame(columns=["open", "high", "low", "close"])
    b = df1.resample(f"{tf_min}min", label="left", closed="left").agg(
        {"open": "first", "high": "max", "low": "min", "close": "last"}).dropna()
    if b.empty:
        return b
    b = b[(b.index + pd.Timedelta(minutes=tf_min)) <= df1.index[-1]]
    if len(b) and df1.index[0] > b.index[0]:
        b = b.iloc[1:]                                # the first candle may start before our data does: incomplete
    return b


class Manager:
    def __init__(self):
        self.lock = threading.RLock()
        self.engines = {tf: Engine(tf) for tf in TFS}
        self.rows, self.ids = [], set()
        self.err, self.updated = "", 0.0
        self._load()

    # ---- persistence (Render's free disk is wiped on restart; history candles rebuild the recent signals anyway)
    def _load(self):
        try:
            with open(LOG_PATH, "r", encoding="utf-8") as f:
                self.rows = [r for r in json.load(f) if r.get("cfg") == CFG_VER]
            self.ids = {r["id"] for r in self.rows}
            for r in self.rows:
                r["sent"] = True                    # never re-announce old signals after a restart
        except Exception:
            self.rows, self.ids = [], set()

    def _save(self):
        try:
            tmp = LOG_PATH + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(self.rows[-KEEP_ROWS:], f)
            os.replace(tmp, LOG_PATH)
        except Exception as e:
            print("planet save error:", e)

    # ---- main step: call every ~20s with the newest 1-minute candles
    def update(self, df1, now=None):
        now = now or time.time()
        if df1 is None or len(df1) == 0:
            return
        with self.lock:
            changed = False
            try:
                for tf, eng in self.engines.items():
                    bars = closed_bars(df1, tf)
                    if eng.last_ts is not None:
                        bars = bars[bars.index > eng.last_ts]
                    for ts, b in zip(bars.index, bars.itertuples(index=False)):
                        sig = eng.feed(ts, float(b.open), float(b.high), float(b.low), float(b.close))
                        if not sig:
                            continue
                        rid = f"{tf}-{int(sig['ts'])}"
                        if rid in self.ids:
                            continue
                        t_sig = sig["ts"] + tf * 60
                        prof = best_profile()
                        tr = make_trade(sig, PROFILES[prof])
                        alts = {}
                        for pn, pp in PROFILES.items():
                            ta = make_trade(sig, pp)
                            alts[pn] = {"sl": ta["sl"], "tp1": ta["tp1"], "tp2": ta["tp2"], "status": "OPEN", "final": False}
                        self.rows.append({
                            "prof": prof, "alts": alts,
                            "id": rid, "tf": tf, "side": "BUY" if sig["side"] == 1 else "SELL", "planet": sig["planet"],
                            "level": sig["level"], "ts": sig["ts"], "t_sig": t_sig, "atr": sig["atr"],
                            "entry": tr["entry"], "sl": tr["sl"], "tp1": tr["tp1"], "tp2": tr["tp2"], "risk": tr["risk"],
                            "line_up": tr["line_up"], "line_dn": tr["line_dn"], "way": tr["way"],
                            "status": "OPEN", "final": False, "warm": sig["warm"], "cfg": CFG_VER,
                            "live": (now - t_sig) <= 2 * tf * 60 + 180})
                        self.ids.add(rid)
                        changed = True
                for r in self.rows:
                    if resolve(r, df1, now):
                        changed = True
                    if resolve_alts(r, df1, now):
                        changed = True
                self.err = ""
            except Exception as e:                    # never take the dashboard down
                self.err = repr(e)[:160]
                print("planet update error:", repr(e))
            self.updated = now
            self.rows = [r for r in self.rows if now - r["t_sig"] <= 2 * HOLD_S]
            if len(self.rows) > KEEP_ROWS:
                self.rows = self.rows[-KEEP_ROWS:]
            if changed:
                self._save()

    def active(self):
        """Signals that are still running (not finished): copies, newest last."""
        with self.lock:
            return [dict(r) for r in self.rows if not r.get("final")]

    def new_live(self):
        """Fresh live signals that were not announced yet (for the phone alert). History rebuilt after a restart is never announced."""
        with self.lock:
            out = [r for r in self.rows if r.get("live") and not r.get("warm") and not r.get("sent")]
            for r in out:
                r["sent"] = True
            return [dict(r) for r in out]

    # ---- everything the dashboard needs
    def view(self, price=None):
        with self.lock:
            out = []
            for tf, eng in self.engines.items():
                nw = time.time()
                allr = [r for r in self.rows if r["tf"] == tf and not r.get("warm")]
                rows = [r for r in allr if nw - r["t_sig"] <= HOLD_S]
                ref = price if price else eng.last_close
                up = dn = None
                if ref is not None and eng.levels:
                    above = [(p, n) for p, n in eng.levels if p > ref]
                    below = [(p, n) for p, n in eng.levels if p < ref]
                    up = min(above) if above else None
                    dn = max(below) if below else None
                out.append({"tf": tf, "bars": eng.n, "ready": eng.n >= PINE["lookback"] + 1,
                            "last": dict(allr[-1]) if allr else None,
                            "recent": [dict(r) for r in rows[-14:][::-1]],
                            "stats": stats_of(rows), "near_up": up, "near_dn": dn, "shadow": shadow_stats(rows),
                            "prof": best_profile(),
                            "last_bar": eng.last_ts.timestamp() if eng.last_ts is not None else None})
            return {"tfs": out, "err": self.err, "updated": self.updated, "bt": BT.get("res"), "bt_running": BT["running"], "bt_err": BT["err"]}


MGR = Manager()
