"""Event detector: finds sudden market moves or breaking headlines that can move gold,
so the dashboard re-analyses immediately instead of waiting for the next scheduled run."""
import time

from signal_engine import score_headline

NEWS_FRESH_S = 900      # a headline counts as "breaking" for 15 minutes
NEWS_TRIGGER = 0.6      # |headline score| needed


def detect(market, news, seen, now=None):
    """Returns list of human-readable trigger reasons. `seen` = set of headline keys already handled."""
    now = now or time.time()
    ev = []
    g = market.get("gold")
    if g:
        if abs(g.get("pct_5m", 0)) >= 0.12 or (abs(g.get("z5", 0)) >= 3.5 and abs(g.get("pct_5m", 0)) >= 0.06):
            ev.append(f"Gold {g['pct_5m']:+.2f}% in 5 min")
    d = market.get("dxy")
    if d and abs(d.get("pct_5m", 0)) >= 0.10:
        ev.append(f"Dollar index {d['pct_5m']:+.2f}% in 5 min")
    y = market.get("us10y")
    if y and abs(y.get("chg_5m", 0)) >= 0.03:
        ev.append(f"US 10Y yield {y['chg_5m'] * 100:+.0f} bp in 5 min")
    o = market.get("wti")
    if o and abs(o.get("pct_5m", 0)) >= 0.8:
        ev.append(f"Crude oil {o['pct_5m']:+.2f}% in 5 min")
    v = market.get("vix")
    if v and abs(v.get("pct_5m", 0)) >= 4.0:
        ev.append(f"VIX {v['pct_5m']:+.1f}% in 5 min")
    for n in news or []:
        if not n.get("ts") or now - n["ts"] > NEWS_FRESH_S:
            continue
        k = n["title"][:70]
        if k in seen:
            continue
        seen.add(k)
        s = score_headline(n["title"])
        if abs(s) >= NEWS_TRIGGER:
            ev.append(f"Breaking: {n['title'][:90]} ({'bullish' if s > 0 else 'bearish'} for gold)")
    return ev
