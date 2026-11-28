"""Event layer: (1) scheduled US releases from the economic calendar (CPI, PPI, FOMC, jobs, ...),
(2) sudden market shocks, (3) breaking headlines about data/Fed. Decides when the dashboard must go into
FAST mode (4-10x quicker polling, AI and signal confirmation) and keeps a report of how gold reacted."""
import re
import time

from signal_engine import score_headline
from tracker import price_at

PRE_S = 600            # fast mode starts 10 min BEFORE a scheduled release
LIVE_S = 1200          # and stays on for 20 min after it
NEWS_FRESH_S = 900     # a headline counts as "breaking" for 15 minutes
NEWS_TRIGGER = 0.6
STRICT = re.compile(r"\bcpi\b|\bppi\b|fomc|nonfarm|payrolls|jobs report|rate decision|interest rate|powell|\bpce\b|"
                    r"inflation (data|report|numbers)|unemployment rate|jobless claims", re.I)


def calendar_state(cal, now=None):
    now = now or time.time()
    live = [e for e in cal if 0 <= now - e["ts"] <= LIVE_S]
    pre = [e for e in cal if 0 < e["ts"] - now <= PRE_S]
    nxt = [e for e in cal if e["ts"] > now][:6]
    if live:
        return {"mode": "LIVE", "current": live[-1], "live": live, "pre": pre, "next": nxt}
    if pre:
        return {"mode": "PRE", "current": pre[0], "live": [], "pre": pre, "next": nxt}
    return {"mode": "NORMAL", "current": None, "live": [], "pre": [], "next": nxt}


def detect(market, news, seen, now=None, fast=False):
    """Returns a list of human-readable trigger reasons. `seen` = headline keys already handled."""
    now = now or time.time()
    f = 0.6 if fast else 1.0      # in fast mode every threshold is 40% lower
    ev = []
    g = market.get("gold")
    if g:
        p5 = abs(g.get("pct_5m", 0))
        if p5 >= 0.12 * f or (abs(g.get("z5", 0)) >= 3.5 and p5 >= 0.06 * f):
            ev.append(f"Gold {g['pct_5m']:+.2f}% in 5 min")
    d = market.get("dxy")
    if d and abs(d.get("pct_5m", 0)) >= 0.10 * f:
        ev.append(f"Dollar index {d['pct_5m']:+.2f}% in 5 min")
    y = market.get("us10y")
    if y and abs(y.get("chg_5m", 0)) >= 0.03 * f:
        ev.append(f"US 10Y yield {y['chg_5m'] * 100:+.0f} bp in 5 min")
    o = market.get("wti")
    if o and abs(o.get("pct_5m", 0)) >= 0.8 * f:
        ev.append(f"Crude oil {o['pct_5m']:+.2f}% in 5 min")
    v = market.get("vix")
    if v and abs(v.get("pct_5m", 0)) >= 4.0 * f:
        ev.append(f"VIX {v['pct_5m']:+.1f}% in 5 min")
    nq = market.get("ndx")
    if nq and abs(nq.get("pct_5m", 0)) >= 0.35 * f:
        ev.append(f"US100 {nq['pct_5m']:+.2f}% in 5 min")
    ni = market.get("nifty")
    if ni and abs(ni.get("pct_5m", 0)) >= 0.5 * f:
        ev.append(f"Nifty {ni['pct_5m']:+.2f}% in 5 min")
    if len(seen) > 3000:      # safe: only headlines younger than NEWS_FRESH_S are ever examined
        seen.clear()
    for n in news or []:
        if not n.get("ts") or now - n["ts"] > NEWS_FRESH_S:
            continue
        k = n["title"][:70]
        if k in seen:
            continue
        seen.add(k)
        s = score_headline(n["title"])
        if abs(s) >= NEWS_TRIGGER * (0.8 if fast else 1.0):
            ev.append(f"Breaking: {n['title'][:90]} ({'bullish' if s > 0 else 'bearish'} for gold)")
        elif STRICT.search(n["title"]):
            ev.append(f"Data/Fed news: {n['title'][:90]}")
    return ev


class ReportBook:
    """Remembers how gold moved 1 / 5 / 15 minutes after each scheduled release."""

    def __init__(self):
        self.rows = {}

    def update(self, cal, gold, now=None, ai_reason=""):
        now = now or time.time()
        series = gold["series"] if gold else None
        for e in cal:
            age = now - e["ts"]
            if age < 0 or age > 6 * 3600:
                continue
            r = self.rows.get(e["key"])
            if r is None:
                base = price_at(series, e["ts"]) if series is not None else None
                if base is None and series is not None and age < 120:
                    base = float(series.iloc[-1])
                r = self.rows[e["key"]] = {k: e[k] for k in ("title", "impact", "ts", "forecast", "previous")}
                r.update(base=base, m1=None, m5=None, m15=None, reason="")
            if r["base"] and series is not None:
                for lab, sec in (("m1", 60), ("m5", 300), ("m15", 900)):
                    if r[lab] is None and age >= sec:
                        p = price_at(series, e["ts"] + sec)
                        if p:
                            r[lab] = (p - r["base"]) / r["base"] * 100
            if ai_reason and age <= 1800:
                r["reason"] = ai_reason
        if len(self.rows) > 40:
            for k in sorted(self.rows, key=lambda k: self.rows[k]["ts"])[:10]:
                del self.rows[k]

    def recent(self, n=4):
        return sorted(self.rows.values(), key=lambda r: -r["ts"])[:n]
