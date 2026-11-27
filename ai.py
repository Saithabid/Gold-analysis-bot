"""Second-opinion layer: asks a FREE LLM API (Google Gemini) to read all the collected data once
and give its own BUY/SELL/NEUTRAL view. combine() then merges it with the rule-based engine.
No key set -> everything still works, AI part just shows 'not connected'."""
import json
import os
import re
import time

import requests

import data

MODELS = [m for m in (os.environ.get("GEMINI_MODEL"), "gemini-2.5-flash", "gemini-2.0-flash") if m]
CONF_CAP = 90  # we never display more than this: nobody can honestly be 99% sure about gold


def enabled():
    return bool(os.environ.get("GEMINI_API_KEY", "").strip())


def _fmt(d, nd=2):
    return f"{d['last']:.{nd}f} ({d['pct_1d']:+.2f}% 24h, {d['pct_1h']:+.2f}% 1h)" if d else "n/a"


def build_prompt(market, fred, news, flow):
    m, f = market or {}, fred or {}
    lines = [
        f"Gold (XAUUSD): {_fmt(m.get('gold'))}",
        f"US Dollar index: {_fmt(m.get('dxy'))}",
        f"US 10Y yield %: {_fmt(m.get('us10y'), 3)}",
        f"US 5Y yield %: {_fmt(m.get('us5y'), 3)}",
        f"WTI crude: {_fmt(m.get('wti'))}",
        f"Brent crude: {_fmt(m.get('brent'))}",
    ]
    if f.get("real10"):
        lines.append(f"10Y real yield: {f['real10']['last']:.2f}% (5d change {f['real10']['chg5']*100:+.0f} bp)")
    if f.get("fedfunds"):
        lines.append(f"Fed funds rate: {f['fedfunds']['last']:.2f}%")
    if flow:
        lines.append(f"Gold-token order flow ({flow['source']}): taker buy {flow['buy_ratio']*100:.0f}% / sell {100-flow['buy_ratio']*100:.0f}%")
    heads = []
    for n in (news or [])[:28]:
        age = f"{int((time.time()-n['ts'])/3600)}h ago" if n.get("ts") else ""
        heads.append(f"- [{n['cat']}] {n['title']} {age}")
    return (
        "You are a cautious macro analyst for gold (XAUUSD). Using ONLY the data below, judge the most likely "
        "direction of gold over the next 1-4 hours. Consider the dollar, yields, oil, geopolitics (Iran/Gulf, "
        "Russia/Ukraine, US policy), the Fed and order flow. If evidence is mixed or weak, answer NEUTRAL. "
        "Never claim certainty.\n\nMARKET DATA\n" + "\n".join(lines) + "\n\nLATEST HEADLINES\n" + "\n".join(heads) +
        '\n\nReply with JSON only: {"decision":"BUY"|"SELL"|"NEUTRAL","confidence":<integer 50-90>,'
        '"reason":"<max 25 words>"}'
    )


def ask(market, fred, news, flow):
    """Returns {'decision','confidence','reason','model'} or None."""
    key = os.environ.get("GEMINI_API_KEY", "").strip()
    if not key:
        data._health("ai", None, "not connected (GEMINI_API_KEY nahi hai)")
        return None
    prompt = build_prompt(market, fred, news, flow)
    for model in MODELS:
        try:
            r = requests.post(
                f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent",
                params={"key": key},
                json={"contents": [{"parts": [{"text": prompt}]}],
                      "generationConfig": {"temperature": 0.2, "responseMimeType": "application/json"}},
                timeout=30)
            r.raise_for_status()
            txt = r.json()["candidates"][0]["content"]["parts"][0]["text"]
            txt = re.sub(r"^```(?:json)?|```$", "", txt.strip(), flags=re.M).strip()
            j = json.loads(txt)
            dec = str(j["decision"]).upper().strip()
            if dec not in ("BUY", "SELL", "NEUTRAL"):
                raise ValueError("bad decision " + dec)
            conf = max(50, min(CONF_CAP, int(float(j.get("confidence", 60)))))
            out = {"decision": dec, "confidence": conf, "reason": str(j.get("reason", ""))[:220],
                   "model": model, "ts": time.time()}
            data._health("ai", True, f"{model}: {dec}")
            return out
        except Exception as e:
            data._err("ai", f"{model}: {e!r}")
    data._health("ai", False, "API error (key/limit check karein)")
    return None


def combine(res, ai):
    """Merge rule-engine result with the AI view. Never returns confidence above CONF_CAP."""
    out = dict(res)
    out["agreement"] = "no_ai"
    out["ai_note"] = ("AI confirmation: not connected (GEMINI_API_KEY daalein)" if not enabled()
                      else "AI confirmation: waiting for first answer...")
    if res["decision"] == "NO DATA":
        return out
    eng, conf = res["decision"], res["confidence"]
    if ai:
        a, ac = ai["decision"], ai["confidence"]
        why = f" - {ai['reason']}" if ai.get("reason") else ""
        if eng in ("BUY", "SELL"):
            if a == eng:
                conf = 0.6 * conf + 0.4 * ac + 4
                out["agreement"] = "confirmed"
                out["ai_note"] = f"AI CONFIRMED {a} ({ai['model']}){why}"
            elif a == "NEUTRAL":
                conf = max(50, conf - 10)
                out["agreement"] = "ai_unsure"
                out["ai_note"] = f"AI is unsure (NEUTRAL), confidence reduced{why}"
            else:
                out["decision"], conf = "NEUTRAL", 50
                out["agreement"] = "conflict"
                out["ai_note"] = f"AI says {a} but engine says {eng}: conflict, wait{why}"
        else:
            out["agreement"] = "mixed"
            out["ai_note"] = f"Engine NEUTRAL, AI says {a}{why}"
    conf = min(CONF_CAP, conf)
    out["confidence"] = conf
    if out["decision"] == "BUY":
        out["prob_up"] = conf
    elif out["decision"] == "SELL":
        out["prob_up"] = 100 - conf
    return out
