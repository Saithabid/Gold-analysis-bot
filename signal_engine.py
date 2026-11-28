"""Scoring engine: turns indicators + news + order flow into one BUY / SELL / NEUTRAL signal
with a confidence %. Pure Python, no paid services."""
import math
import time

try:
    from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer
    _vader = SentimentIntensityAnalyzer()
except Exception:  # vader optional
    _vader = None

# Gold-specific lexicon: positive = bullish for gold, negative = bearish for gold
BULL = {
    "war": 1.0, "escalat": 1.0, "invasion": 1.0, "missile": 0.8, "attack": 0.8, "strike": 0.6,
    "drone": 0.5, "explosion": 0.7, "tension": 0.7, "conflict": 0.6, "nuclear": 0.7,
    "hormuz": 0.6, "sanction": 0.5, "tariff": 0.4, "safe haven": 1.0, "safe-haven": 1.0,
    "rate cut": 1.0, "dovish": 0.9, "weak jobs": 0.8, "recession": 0.7, "banking crisis": 0.8,
    "central bank buying": 0.8, "inflation cools": 0.8, "inflation eases": 0.8, "inflation slows": 0.8,
    "cooler than expected": 0.8, "softer than expected": 0.7, "weaker than expected": 0.6, "jobs miss": 0.8,
    "payrolls miss": 0.8, "unemployment rises": 0.7, "fed cuts": 1.0, "cuts rates": 1.0, "pause rate": 0.5, "gold rises": 0.8, "gold jumps": 0.8, "gold surges": 1.0,
    "gold climbs": 0.8, "gold hits record": 1.0, "record high": 0.5,
}
BEAR = {
    "ceasefire": -0.8, "truce": -0.8, "peace deal": -0.9, "peace talks": -0.6, "de-escalat": -0.9,
    "rate hike": -1.0, "hawkish": -0.9, "hot inflation": -0.7, "strong jobs": -0.7,
    "inflation rises": -0.7, "inflation accelerates": -0.8, "hotter than expected": -0.8,
    "stronger than expected": -0.6, "payrolls beat": -0.8, "jobs beat": -0.8, "unemployment falls": -0.7,
    "raises rates": -1.0, "fed hikes": -1.0, "higher for longer": -0.8, "strong dollar": -0.9, "dollar rallies": -0.8, "dollar surges": -0.8, "yields rise": -0.7,
    "yields jump": -0.8, "gold falls": -0.8, "gold drops": -0.8, "gold slips": -0.6,
    "gold slides": -0.8, "gold tumbles": -1.0, "risk-on": -0.5,
}


def score_headline(title):
    t = title.lower()
    kw = sum(w for k, w in BULL.items() if k in t) + sum(w for k, w in BEAR.items() if k in t)
    s = math.tanh(kw)
    # VADER only for gold-specific headlines (sentiment of gold news ~ gold direction)
    if _vader and "gold" in t:
        s = 0.7 * s + 0.3 * _vader.polarity_scores(title)["compound"]
    return max(-1.0, min(1.0, s))


def score_news(items):
    now = time.time()
    scored, num, den = [], 0.0, 0.0
    for it in items:
        s = score_headline(it["title"])
        age_h = (now - it["ts"]) / 3600 if it.get("ts") else 12
        w = math.exp(-max(age_h, 0) / 8.0)  # newer headlines count more
        scored.append({**it, "score": s, "w": w, "impact": round(s * w * 100)})
        if abs(s) > 0.01:  # neutral headlines don't dilute the signal
            num += s * w
            den += w
    avg = num / den if den else 0.0
    scored.sort(key=lambda x: (x["ts"] or 0), reverse=True)
    return avg, scored


def _tanh(x, scale):
    return math.tanh(x / scale)


def compute(market, fred, news_items, flow):
    factors = []

    def add(name, weight, value, note):
        factors.append({"name": name, "weight": weight, "value": value, "note": note})

    m = market or {}
    f = fred or {}

    d = m.get("dxy")
    if d:
        add("US Dollar (DXY)", 0.20, -_tanh(d["pct_1d"], 0.35), f"{d['last']:.2f} ({d['pct_1d']:+.2f}% 24h) - dollar up = gold down")
    y = m.get("us10y")
    if y:
        add("US 10Y yield", 0.15, -_tanh(y["chg_1d"], 0.06), f"{y['last']:.3f}% ({y['chg_1d']*100:+.1f} bp 24h)")
    r = f.get("real10")
    if r:
        add("10Y real yield", 0.10, -_tanh(r["chg5"], 0.10), f"{r['last']:.2f}% ({r['chg5']*100:+.0f} bp 5d)")
    avg, scored = score_news(news_items or [])
    if news_items:
        add("News sentiment", 0.25, _tanh(avg, 0.5), f"{len(news_items)} headlines, avg {avg:+.2f}")
    if flow:
        v = math.tanh((flow["buy_ratio"] - 0.5) * 5)
        if flow.get("book_imbalance") is not None:
            v = 0.7 * v + 0.3 * math.tanh((flow["book_imbalance"] - 0.5) * 5)
        add("Order flow (proxy)", 0.06, v, f"Buy {flow['buy_ratio']*100:.0f}% / Sell {100-flow['buy_ratio']*100:.0f}% ({flow['source']})")
    g = m.get("gold")
    if g:
        mom = 0.5 * _tanh(g.get("pct_15m", g["pct_1h"]), 0.10) + 0.5 * _tanh(g["pct_1h"], 0.25)
        add("Gold momentum", 0.15, mom, f"{g['last']:.1f} ({g.get('pct_15m', 0):+.2f}% 15m, {g['pct_1h']:+.2f}% 1h, {g['pct_1d']:+.2f}% 24h)")
    o = m.get("wti")
    if o:
        add("Crude oil (WTI)", 0.05, _tanh(o["pct_1d"], 2.0), f"{o['last']:.2f} ({o['pct_1d']:+.2f}% 24h)")

    if not factors:
        return {"score": 0.0, "decision": "NO DATA", "confidence": 0.0, "prob_up": 50.0,
                "factors": [], "news": scored, "reasons": []}

    wsum = sum(x["weight"] for x in factors)
    score = sum(x["weight"] * x["value"] for x in factors) / wsum  # -1..+1 (missing data re-normalized)

    if score >= 0.12:
        decision = "BUY"
    elif score <= -0.12:
        decision = "SELL"
    else:
        decision = "NEUTRAL"

    p_up = 1 / (1 + math.exp(-4.5 * score))
    base = max(p_up, 1 - p_up) * 100
    sign = 1 if score >= 0 else -1
    agree = sum(x["weight"] for x in factors if x["value"] * sign > 0.05) / wsum
    confidence = 50 + (base - 50) * (0.5 + 0.5 * agree)  # disagreement lowers confidence

    # top drivers = factors that moved the score most (shown as chips on the dashboard)
    drivers = sorted(factors, key=lambda x: abs(x["weight"] * x["value"]), reverse=True)[:3]
    reasons = [{"text": x["name"], "bull": x["value"] > 0} for x in drivers if abs(x["value"]) > 0.05]

    return {"score": score, "decision": decision, "confidence": confidence,
            "prob_up": p_up * 100, "factors": factors, "news": scored, "reasons": reasons}
