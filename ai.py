"""Panel of Gemini analysts (free API). Three roles read the same verified data independently;
the panel only gives BUY/SELL when the majority agrees, otherwise NEUTRAL.
combine() then merges the panel with the rule engine and applies the price-verification gate."""
import json
import os
import re
import time
from concurrent.futures import ThreadPoolExecutor

import requests

import data

MODELS = [m for m in (os.environ.get("GEMINI_MODEL"), "gemini-2.5-flash", "gemini-2.0-flash") if m]
CONF_CAP = 90  # never display more than this: nobody can honestly be 99% sure about gold

ROLES = {
    "Macro": "You are a macro strategist. Focus on the US dollar, real yields, Treasury yields, the Fed, inflation and jobs data.",
    "Geopolitics": "You are a geopolitical and news analyst. Focus on US policy, Iran/Gulf, Israel, Russia/Ukraine and any shock headline, and whether it is risk-off (bullish gold) or de-escalation (bearish gold).",
    "Skeptic": "You are a risk skeptic. Actively look for why an obvious call could be wrong: news already priced in, stale or mixed data, crowded positioning. Answer NEUTRAL unless the evidence is strong and consistent.",
}


def enabled():
    return bool(data.key("GEMINI_API_KEY"))


def _fmt(d, nd=2):
    if not d:
        return "n/a"
    return (f"{d['last']:.{nd}f} (5m {d.get('pct_5m', 0):+.2f}%, 15m {d.get('pct_15m', 0):+.2f}%, "
            f"1h {d.get('pct_1h', 0):+.2f}%, 24h {d['pct_1d']:+.2f}%)")


def build_prompt(market, fred, news, flow, event=None, verif=None):
    m, f = market or {}, fred or {}
    lines = [f"Gold (XAUUSD): {_fmt(m.get('gold'))}",
             f"US Dollar index: {_fmt(m.get('dxy'))}",
             f"US 10Y yield %: {_fmt(m.get('us10y'), 3)}",
             f"WTI crude: {_fmt(m.get('wti'))}", f"Brent crude: {_fmt(m.get('brent'))}",
             f"Nasdaq-100 (US100): {_fmt(m.get('ndx'))}", f"Dow (US30): {_fmt(m.get('dji'))}",
             f"VIX: {_fmt(m.get('vix'))}"]
    if f.get("real10"):
        lines.append(f"10Y real yield: {f['real10']['last']:.2f}% (5d change {f['real10']['chg5']*100:+.0f} bp)")
    if f.get("fedfunds"):
        lines.append(f"Fed funds rate: {f['fedfunds']['last']:.2f}%")
    if flow:
        lines.append(f"Gold-token order flow (proxy, {flow['source']}): taker buy {flow['buy_ratio']*100:.0f}%")
    if verif and verif.get("price"):
        lines.append(f"Verified gold spot: {verif['price']:.2f} ({verif['status']}, {len(verif['sources'])} sources)")
    heads = []
    for n in (news or [])[:30]:
        age = f"{int((time.time() - n['ts']) / 60)}m ago" if n.get("ts") else ""
        heads.append(f"- [{n['cat']}] {n['title']} ({age})")
    ev = ""
    if event:
        ev = "\n\nBREAKING TRIGGER(S): " + "; ".join(event) + "\nTreat these as the most important input."
    return ("Using ONLY the data below, judge the most likely direction of gold over the next 15-60 minutes. "
            "If evidence is mixed or weak, answer NEUTRAL. Never claim certainty.\n\nMARKET DATA\n" + "\n".join(lines) +
            ev + "\n\nLATEST HEADLINES (last 48h)\n" + "\n".join(heads) +
            '\n\nReply with JSON only: {"decision":"BUY"|"SELL"|"NEUTRAL","confidence":<integer 50-90>,'
            '"reason":"<max 25 words>"}')


def _call(role, prompt, apikey):
    for model in MODELS:
        try:
            r = requests.post(
                f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent",
                params={"key": apikey},
                json={"systemInstruction": {"parts": [{"text": ROLES[role]}]},
                      "contents": [{"parts": [{"text": prompt}]}],
                      "generationConfig": {"temperature": 0.2, "responseMimeType": "application/json"}},
                timeout=30)
            r.raise_for_status()
            txt = r.json()["candidates"][0]["content"]["parts"][0]["text"]
            txt = re.sub(r"^```(?:json)?|```$", "", txt.strip(), flags=re.M).strip()
            j = json.loads(txt)
            dec = str(j["decision"]).upper().strip()
            if dec not in ("BUY", "SELL", "NEUTRAL"):
                raise ValueError("bad decision " + dec)
            return {"role": role, "decision": dec, "model": model,
                    "confidence": max(50, min(CONF_CAP, int(float(j.get("confidence", 60))))),
                    "reason": str(j.get("reason", ""))[:200]}
        except Exception as e:
            data._err("ai_" + role, f"{model}: {e!r}")
    return None


def ask(market, fred, news, flow, event=None, verif=None):
    """Runs the analyst panel. Returns aggregate dict or None."""
    apikey = data.key("GEMINI_API_KEY")
    if not apikey:
        data._health("ai", None, "not connected (GEMINI_API_KEY nahi hai)")
        return None
    prompt = build_prompt(market, fred, news, flow, event, verif)
    with ThreadPoolExecutor(max_workers=3) as ex:
        results = list(ex.map(lambda r: _call(r, prompt, apikey), list(ROLES)))
    ok = [r for r in results if r]
    if not ok:
        data._health("ai", False, "API error (key/limit check karein)")
        return None
    need = 2 if len(ok) >= 3 else len(ok)
    buy = [r for r in ok if r["decision"] == "BUY"]
    sell = [r for r in ok if r["decision"] == "SELL"]
    grp, dec = ([], "NEUTRAL")
    if len(buy) >= need and len(buy) > len(sell):
        grp, dec = buy, "BUY"
    elif len(sell) >= need and len(sell) > len(buy):
        grp, dec = sell, "SELL"
    if grp:
        conf = sum(r["confidence"] for r in grp) / len(grp) - 3 * (3 - len(ok))
        reason = grp[0]["reason"]
    else:
        conf, reason = 55, next((r["reason"] for r in ok if r["decision"] == "NEUTRAL"), "")
    out = {"decision": dec, "confidence": max(50, min(CONF_CAP, conf)), "reason": reason,
           "model": ok[0]["model"], "n_ok": len(ok), "ts": time.time(),
           "votes": [{"role": r["role"], "decision": r["decision"], "confidence": r["confidence"],
                      "reason": r["reason"]} for r in ok]}
    data._health("ai", True, f"{len(ok)}/3 analysts: {dec}")
    return out


def combine(res, ai, verif=None):
    """Merge rule engine + analyst panel + price verification. Adds eff_score for the state machine."""
    out = dict(res)
    out["agreement"] = "no_ai"
    out["votes"] = []
    out["eff_score"] = res.get("score", 0.0)
    out["verif_note"] = ""
    out["ai_note"] = ("AI analysts: not connected (GEMINI_API_KEY daalein)" if not enabled()
                      else "AI analysts: pehle jawab ka intezar...")
    if res["decision"] == "NO DATA":
        return out
    eng, conf, eff = res["decision"], res["confidence"], res["score"]
    if ai:
        a, ac = ai["decision"], ai["confidence"]
        why = f" - {ai['reason']}" if ai.get("reason") else ""
        out["votes"] = ai.get("votes", [])
        n = ai.get("n_ok", 1)
        if eng in ("BUY", "SELL"):
            if a == eng:
                conf = 0.6 * conf + 0.4 * ac + 4
                eff = max(-1.0, min(1.0, eff * 1.15))
                out["agreement"] = "confirmed"
                out["ai_note"] = f"AI PANEL CONFIRMED {a} ({n}/3 analysts){why}"
            elif a == "NEUTRAL":
                conf, eff = max(50, conf - 10), eff * 0.7
                out["agreement"] = "ai_unsure"
                out["ai_note"] = f"AI panel unsure (NEUTRAL), confidence reduced{why}"
            else:
                out["decision"], conf, eff = "NEUTRAL", 50, 0.0
                out["agreement"] = "conflict"
                out["ai_note"] = f"AI panel says {a} but engine says {eng}: conflict, wait{why}"
        else:
            out["agreement"] = "mixed"
            out["ai_note"] = f"Engine NEUTRAL, AI panel says {a}{why}"
    status = (verif or {}).get("status")
    if status == "conflict":
        out["decision"], conf, eff = "NEUTRAL", 50, 0.0
        out["verif_note"] = f"Price sources mein ${verif['spread']:.1f} ka farq: signal ruk gaya"
    elif status == "single" and out["decision"] in ("BUY", "SELL"):
        conf = min(conf, 70)
        out["verif_note"] = "Price sirf 1 source se hai (unverified): confidence limit 70%"
    out["confidence"] = min(CONF_CAP, conf)
    out["eff_score"] = eff
    if out["decision"] == "BUY":
        out["prob_up"] = out["confidence"]
    elif out["decision"] == "SELL":
        out["prob_up"] = 100 - out["confidence"]
    return out
