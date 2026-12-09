"""Scoring engine: turns indicators + news + order flow into one BUY / SELL / NEUTRAL signal
with a confidence %. Pure Python, no paid services."""
import math
import re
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


GEO = ("war", "escalat", "invasion", "missile", "attack", "strike", "drone", "explosion", "tension", "conflict", "nuclear",
       "hormuz", "sanction", "tariff", "ceasefire", "truce", "peace", "de-escalat")      # geopolitics: weak, slow-moving gold driver
NOISE = re.compile(r"^(i|we|my|how|why|what|when|where|inside|meet|the story of|a look)\b|opinion|podcast|interview|photos?\b|"
                   r"in pictures|explainer|what to know|newsletter|review:|\bwatch:|\bquiz\b|^analysis\b", re.I)


def score_headline(title):
    t = title.lower()
    kw = 0.0
    for d in (BULL, BEAR):
        for k, w in d.items():
            if k in t:
                kw += w * (0.5 if k in GEO or any(g in k for g in GEO) else 1.0)   # "war" in every headline must not mean constant BUY
    if NOISE.search(title.strip()):
        kw *= 0.25                                                                    # feature / opinion pieces are not market news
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
        w = math.exp(-max(age_h, 0) / 4.0)  # newer headlines count more (half the weight after ~2.8h)
        scored.append({**it, "score": s, "w": w, "impact": round(s * w * 100)})
        if abs(s) > 0.01:  # neutral headlines don't dilute the signal
            num += s * w
            den += w
    avg = num / den if den else 0.0
    scored.sort(key=lambda x: (x["ts"] or 0), reverse=True)
    return avg, scored


def _tanh(x, scale):
    return math.tanh(x / scale)


W_MOM, W_TREND = 0.20, 0.15      # price action = 35% of the score (was 15%): the market itself is the best witness
FLAT_15M, FLAT_1H, FLAT_DAMP = 0.05, 0.15, 0.55      # gold flat (sideways) in the last hour: halve the call, it needs a real move to be sure
MOM_PA, MOM_1H, MOM_15M, MOM_FLOOR = 0.30, 0.20, 0.04, 0.15   # a clear 1-hour move must not be talked down to WAIT by slow daily macro numbers
VETO_START, VETO_SPAN, VETO_MAX = 0.45, 0.35, 0.75   # strong price action against the call shrinks the score by up to 75%


def compute(market, fred, news_items, flow):
    factors = []

    def add(name, weight, value, note):
        factors.append({"name": name, "weight": weight, "value": value, "note": note})

    m = market or {}
    f = fred or {}

    d = m.get("dxy")
    if d:
        add("US Dollar (DXY)", 0.14, -_tanh(d["pct_1d"], 0.35), f"{d['last']:.2f} ({d['pct_1d']:+.2f}% 24h) - dollar up = gold down")
    y = m.get("us10y")
    if y:
        add("US 10Y yield", 0.11, -_tanh(y["chg_1d"], 0.06), f"{y['last']:.3f}% ({y['chg_1d']*100:+.1f} bp 24h)")
    r = f.get("real10")
    if r:
        add("10Y real yield", 0.07, -_tanh(r["chg5"], 0.10), f"{r['last']:.2f}% ({r['chg5']*100:+.0f} bp 5d)")
    avg, scored = score_news(news_items or [])
    if news_items:
        add("News sentiment", 0.12, _tanh(avg, 0.5), f"{len(news_items)} headlines, avg {avg:+.2f}")
    if flow:
        v = math.tanh((flow["buy_ratio"] - 0.5) * 5)
        if flow.get("book_imbalance") is not None:
            v = 0.7 * v + 0.3 * math.tanh((flow["book_imbalance"] - 0.5) * 5)
        add("Order flow (proxy)", 0.06, v, f"Buy {flow['buy_ratio']*100:.0f}% / Sell {100-flow['buy_ratio']*100:.0f}% ({flow['source']})")
    g = m.get("gold")
    pa = 0.0   # price-action score (-1..+1): what gold itself has been doing, from 5 minutes up to 24 hours
    if g:
        mom = (0.25 * _tanh(g.get("pct_5m", 0.0), 0.06) + 0.35 * _tanh(g.get("pct_15m", g["pct_1h"]), 0.10)
               + 0.40 * _tanh(g["pct_1h"], 0.25))
        add("Gold momentum", W_MOM, mom, f"{g['last']:.1f} ({g.get('pct_5m', 0):+.2f}% 5m, {g.get('pct_15m', 0):+.2f}% 15m, {g['pct_1h']:+.2f}% 1h)")
        trend = 0.6 * _tanh(g.get("pct_4h", 0.0), 0.5) + 0.4 * _tanh(g.get("pct_1d", 0.0), 0.9)
        add("Gold trend (4h/24h)", W_TREND, trend, f"{g.get('pct_4h', 0):+.2f}% 4h, {g.get('pct_1d', 0):+.2f}% 24h")
        pa = (W_MOM * mom + W_TREND * trend) / (W_MOM + W_TREND)
    o = m.get("wti")
    if o:
        add("Crude oil (WTI)", 0.04, _tanh(o["pct_1d"], 2.0), f"{o['last']:.2f} ({o['pct_1d']:+.2f}% 24h)")

    if not factors:
        return {"score": 0.0, "decision": "NO DATA", "confidence": 0.0, "prob_up": 50.0,
                "factors": [], "news": scored, "reasons": []}

    wsum = sum(x["weight"] for x in factors)
    score = sum(x["weight"] * x["value"] for x in factors) / wsum  # -1..+1 (missing data re-normalized)
    veto = False
    if score * pa < 0 and abs(pa) >= VETO_START:
        # Macro/news say one thing but gold is clearly moving the other way (e.g. SELL while gold rallies for hours):
        # do not keep shouting the macro view, shrink it smoothly (no hard flip, so no whipsaw).
        score *= 1 - VETO_MAX * min(1.0, (abs(pa) - VETO_START) / VETO_SPAN)
        veto = True

    mom = False
    if g and abs(pa) >= MOM_PA:
        sg = 1 if pa > 0 else -1
        p15, p1, p4 = g.get("pct_15m", 0.0), g["pct_1h"], g.get("pct_4h", 0.0)
        if (p15 * sg >= MOM_15M and p1 * sg >= MOM_1H and p4 * sg > -0.25 and g.get("pct_5m", 0.0) * sg > -0.03
                and score * sg < MOM_FLOOR):          # not while the last 5 minutes already bounce back (do not chase)
            score = sg * MOM_FLOOR          # gold itself has been moving one way for an hour: at least a light signal that way
            mom = True

    if score >= 0.12:
        decision = "BUY"
    elif score <= -0.12:
        decision = "SELL"
    else:
        decision = "NEUTRAL"

    flat = False
    if g and not veto and not mom and abs(g.get("pct_15m", 0.0)) < FLAT_15M and abs(g["pct_1h"]) < FLAT_1H:
        # Price is going nowhere: macro/news/old trend alone must not keep shouting BUY or SELL (shown as "SIDEWAYS" on the page)
        score *= FLAT_DAMP
        flat = True
    p_up = 1 / (1 + math.exp(-4.5 * score))
    base = max(p_up, 1 - p_up) * 100
    sign = 1 if score >= 0 else -1
    agree = sum(x["weight"] for x in factors if x["value"] * sign > 0.05) / wsum
    confidence = 50 + (base - 50) * (0.5 + 0.5 * agree)  # disagreement lowers confidence

    # top drivers = factors that moved the score most (shown as chips on the dashboard)
    drivers = sorted(factors, key=lambda x: abs(x["weight"] * x["value"]), reverse=True)[:3]
    reasons = [{"text": x["name"], "bull": x["value"] > 0} for x in drivers if abs(x["value"]) > 0.05]
    if flat:
        reasons.insert(0, {"text": "Market sideways hai (signal halka)", "bull": score > 0})
        reasons = reasons[:3]
    if mom:
        reasons.insert(0, {"text": "Gold 1 ghante se ek taraf chal raha hai (price action)", "bull": score > 0})
        reasons = reasons[:3]
    if veto:
        reasons.insert(0, {"text": "Price macro ke khilaf chal raha hai (signal kamzor)", "bull": pa > 0})
        reasons = reasons[:3]

    return {"score": score, "decision": decision, "confidence": confidence,
            "prob_up": p_up * 100, "factors": factors, "news": scored, "reasons": reasons,
            "price_action": pa, "veto": veto, "flat": flat, "mom": mom}
