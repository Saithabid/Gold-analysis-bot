"""Panel of Gemini analysts (free API) in ONE request: Macro, Geopolitics and Skeptic answer together
(1 call instead of 3 = 3x faster and 3x cheaper on the free quota). BUY/SELL only when the majority agrees.
Models are auto-discovered from the API (so renamed/retired models do not break it) and tried in order,
with cool-downs on 429/404 and a rolling 24h call budget. combine() merges the panel with the rule engine."""
import json
import os
import re
import time
from collections import deque

import requests

import data

CONF_CAP = 90          # never display more than this: nobody can honestly be 99% sure about gold
AI_STALE_S = 1200      # an AI view older than 20 min is ignored
DAILY_CAP = int(os.environ.get("GEMINI_DAILY_CAP") or 900)
STATIC_MODELS = ["gemini-3.5-flash-lite", "gemini-3.1-flash-lite", "gemini-3.6-flash", "gemini-3.8-flash"]   # 2.0 is shut down, 2.5 is limited to old users
_BAD = re.compile(r"preview|exp|tts|image|live|audio|thinking|8b|robotics|computer|embed|vision", re.I)
_CALLS = deque()       # timestamps of calls in the last 24h
_COOL = {}             # model -> cooldown until
_WHY = {}              # model -> short reason of its last failure (shown on the status chip)
_BACKOFF = {"until": 0.0, "why": ""}   # every model rate-limited -> stop calling for a few minutes
_MODELS = {"list": None, "t": 0.0}

SYSTEM = ("You simulate a panel of three INDEPENDENT gold (XAUUSD) analysts who each read the same data.\n"
          "1) Macro: US dollar, real/Treasury yields, the Fed, CPI/PPI/inflation/jobs data.\n"
          "2) Geopolitics: US policy, Iran/Gulf, Israel, Russia/Ukraine and shock headlines (risk-off = bullish gold, "
          "de-escalation = bearish gold).\n"
          "3) Skeptic: actively look for why an obvious call could be wrong (priced-in news, stale/mixed data, "
          "crowded positioning); answer NEUTRAL unless evidence is strong and consistent.\n"
          'Reply with JSON only: {"analysts":[{"role":"Macro","decision":"BUY|SELL|NEUTRAL","confidence":50-90,'
          '"reason":"max 25 words"},{"role":"Geopolitics",...},{"role":"Skeptic",...}]}')


def enabled():
    return bool(data.key("GEMINI_API_KEY"))


def calls_24h():
    now = time.time()
    while _CALLS and now - _CALLS[0] > 86400:
        _CALLS.popleft()
    return len(_CALLS)


def _discover(apikey):
    now = time.time()
    if _MODELS["list"] is not None and now - _MODELS["t"] < 6 * 3600:
        return _MODELS["list"]
    names = []
    try:
        r = requests.get("https://generativelanguage.googleapis.com/v1beta/models",
                         headers={"x-goog-api-key": apikey}, timeout=10)      # key in a header, never in the URL (errors would leak it)
        if r.status_code != 200:
            raise RuntimeError(f"HTTP {r.status_code}: {data.redact(r.text)[:140]}")
        for m in r.json().get("models", []):
            n = m.get("name", "").replace("models/", "")
            if "generateContent" in m.get("supportedGenerationMethods", []) and re.search(r"gemini-.*flash", n) \
                    and not _BAD.search(n):
                names.append(n)
    except Exception as e:
        data._err("ai_models", e)

    def ver(n):
        m = re.search(r"gemini-(\d+(?:\.\d+)?)", n)
        return float(m.group(1)) if m else 0.0

    names.sort(key=lambda n: (0 if "lite" in n else 1, -ver(n)))   # lite first: biggest free quota
    _MODELS["list"], _MODELS["t"] = names, (now if names else now - 6 * 3600 + 180)
    return names


def model_chain(apikey):
    chain, seen = [], set()
    for n in [os.environ.get("GEMINI_MODEL", "").strip()] + _discover(apikey)[:5] + STATIC_MODELS:
        if n and n not in seen:
            seen.add(n)
            chain.append(n)
    now = time.time()
    return [n for n in chain if _COOL.get(n, 0) <= now]


def _fmt(d, nd=2):
    if not d:
        return "n/a"
    return (f"{d['last']:.{nd}f} (5m {d.get('pct_5m', 0):+.2f}%, 15m {d.get('pct_15m', 0):+.2f}%, "
            f"1h {d.get('pct_1h', 0):+.2f}%, 24h {d['pct_1d']:+.2f}%)")


def build_prompt(market, fred, news, flow, event=None, verif=None, cal=None, reaction=None):
    m, f = market or {}, fred or {}
    lines = [f"Gold (XAUUSD): {_fmt(m.get('gold'))}", f"US Dollar index: {_fmt(m.get('dxy'))}",
             f"US 10Y yield %: {_fmt(m.get('us10y'), 3)}", f"WTI crude: {_fmt(m.get('wti'))}",
             f"Brent crude: {_fmt(m.get('brent'))}", f"Nasdaq-100 (US100): {_fmt(m.get('ndx'))}",
             f"Dow (US30): {_fmt(m.get('dji'))}", f"Nifty 50: {_fmt(m.get('nifty'))}", f"VIX: {_fmt(m.get('vix'))}"]
    if f.get("real10"):
        lines.append(f"10Y real yield: {f['real10']['last']:.2f}% (5d change {f['real10']['chg5']*100:+.0f} bp)")
    if f.get("fedfunds"):
        lines.append(f"Fed funds rate: {f['fedfunds']['last']:.2f}%")
    if flow:
        lines.append(f"Gold-token order flow (proxy, {flow['source']}): taker buy {flow['buy_ratio']*100:.0f}%")
    if verif and verif.get("price"):
        lines.append(f"Verified gold spot: {verif['price']:.2f} ({verif['status']}, {len(verif['sources'])} sources)")
    extra = ""
    if cal and cal.get("current"):
        e, now = cal["current"], time.time()
        mins = (e["ts"] - now) / 60
        when = f"in {mins:.0f} min" if mins > 0 else f"{-mins:.0f} min ago"
        extra += (f"\n\nSCHEDULED US RELEASE: {e['title']} (impact {e['impact']}) {when}; "
                  f"forecast {e['forecast'] or 'n/a'}, previous {e['previous'] or 'n/a'}.")
        if reaction and reaction.get("move_pct") is not None:
            extra += f" Gold moved {reaction['move_pct']:+.2f}% since the release."
        extra += " Compare the ACTUAL figure in the newest headlines with the forecast: a hot print is bearish for gold, a cool/weak print is bullish."
    elif cal and cal.get("next"):
        n = cal["next"][0]
        extra += f"\n\nNEXT US RELEASE: {n['title']} in {(n['ts'] - time.time()) / 60:.0f} min."
    if event:
        extra += "\n\nBREAKING TRIGGER(S): " + "; ".join(event) + "\nTreat these as the most important input."
    heads = []
    for n in (news or [])[:30]:
        age = f"{int((time.time() - n['ts']) / 60)}m ago" if n.get("ts") else ""
        heads.append(f"- [{n['cat']}] {n['title']} ({age})")
    return ("Using ONLY the data below, judge the most likely direction of gold over the next 15-60 minutes. "
            "If evidence is mixed or weak, answer NEUTRAL. Never claim certainty.\n\nMARKET DATA\n" + "\n".join(lines) +
            extra + "\n\nLATEST HEADLINES (last 48h, newest first)\n" + "\n".join(heads))


def _panel_call(prompt, apikey):
    """One request -> list of analyst votes. Raises RuntimeError if every model failed."""
    last = "no model available"
    chain = model_chain(apikey)
    if not chain:
        now = time.time()
        cooling = [f"{m.replace('gemini-', '')}: {_WHY.get(m, 'cooldown')}" for m, t in _COOL.items() if t > now]
        last = "all models cooling down - " + ("; ".join(cooling[:3]) or "retrying soon")
    deadline = time.time() + 50          # one analyst run never blocks longer than ~50s, however many models time out
    n429 = 0
    for model in chain:
        if time.time() > deadline:
            last = f"{model}: skipped, 50s limit reached; " + last
            break
        try:
            r = requests.post(
                f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent",
                headers={"x-goog-api-key": apikey},
                json={"systemInstruction": {"parts": [{"text": SYSTEM}]},
                      "contents": [{"parts": [{"text": prompt}]}],
                      "generationConfig": {"temperature": 0.2, "responseMimeType": "application/json"}},
                timeout=20)
            if r.status_code == 429:
                _COOL[model] = time.time() + 180
                _WHY[model] = "429 limit"
                n429 += 1
                last = f"{model}: 429 rate/quota limit"
                continue
            if r.status_code in (400, 403, 404):
                _COOL[model] = time.time() + 6 * 3600 if r.status_code == 404 else time.time() + 900
                _WHY[model] = f"HTTP {r.status_code}"
                last = f"{model}: HTTP {r.status_code} {data.redact(r.text)[:110]}"
                continue
            if r.status_code >= 500:
                _COOL[model] = time.time() + 120
                _WHY[model] = f"HTTP {r.status_code}"
                last = f"{model}: HTTP {r.status_code}"
                continue
            r.raise_for_status()
            _CALLS.append(time.time())
            txt = r.json()["candidates"][0]["content"]["parts"][0]["text"]
            txt = re.sub(r"^```(?:json)?|```$", "", txt.strip(), flags=re.M).strip()
            j = json.loads(txt)
            raw = j["analysts"] if isinstance(j, dict) and "analysts" in j else [j] if isinstance(j, dict) else j
            votes = []
            for a in raw:
                dec = str(a.get("decision", "")).upper().strip()
                if dec not in ("BUY", "SELL", "NEUTRAL"):
                    continue
                votes.append({"role": str(a.get("role", "Panel"))[:14], "decision": dec, "model": model,
                              "confidence": max(50, min(CONF_CAP, int(float(a.get("confidence", 60))))),
                              "reason": str(a.get("reason", ""))[:200]})
            if not votes:
                raise ValueError("no valid analyst answers")
            return votes
        except Exception as e:
            last = data.redact(f"{model}: {e!r}")[:160]
            data._err("ai", last)
            if isinstance(e, requests.RequestException):      # timeout / connection problem: skip this model for a while
                _COOL[model] = time.time() + 300
                _WHY[model] = "timeout" if isinstance(e, requests.Timeout) else "network error"
    if chain and n429 == len(chain):
        _BACKOFF["until"], _BACKOFF["why"] = time.time() + 300, last
    raise RuntimeError(last)


def ask(market, fred, news, flow, event=None, verif=None, cal=None, reaction=None):
    """Runs the analyst panel. Returns aggregate dict or None."""
    apikey = data.key("GEMINI_API_KEY")
    if not apikey:
        data._health("ai", None, "not connected (GEMINI_API_KEY nahi hai)")
        return None
    data._health("ai", None, "analysts soch rahe hain...")
    if time.time() < _BACKOFF["until"]:
        data._health("ai", False, f"rate limit: {int(_BACKOFF['until'] - time.time())}s wait ({_BACKOFF['why'][:60]})")
        return None
    if calls_24h() >= DAILY_CAP:
        data._health("ai", False, f"daily budget {DAILY_CAP} reached (GEMINI_DAILY_CAP)")
        return None
    try:
        ok = _panel_call(build_prompt(market, fred, news, flow, event, verif, cal, reaction), apikey)
    except Exception as e:
        data._health("ai", False, f"{str(e)[:150]}")
        return None
    need = 2 if len(ok) >= 3 else len(ok)
    buy = [r for r in ok if r["decision"] == "BUY"]
    sell = [r for r in ok if r["decision"] == "SELL"]
    grp, dec = [], "NEUTRAL"
    if len(buy) >= need and len(buy) > len(sell):
        grp, dec = buy, "BUY"
    elif len(sell) >= need and len(sell) > len(buy):
        grp, dec = sell, "SELL"
    if grp:
        conf = sum(r["confidence"] for r in grp) / len(grp) - 3 * max(0, 3 - len(ok))
        reason = grp[0]["reason"]
    else:
        conf, reason = 55, next((r["reason"] for r in ok if r["decision"] == "NEUTRAL"), "")
    out = {"decision": dec, "confidence": max(50, min(CONF_CAP, conf)), "reason": reason,
           "model": ok[0]["model"], "n_ok": len(ok), "ts": time.time(),
           "votes": [{k: r[k] for k in ("role", "decision", "confidence", "reason")} for r in ok]}
    data._health("ai", True, f"{len(ok)}/3 analysts {dec} · {ok[0]['model']} · {calls_24h()} calls/24h")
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
    if ai and time.time() - ai.get("ts", 0) > AI_STALE_S:
        ai = None
        out["ai_note"] = "AI jawab 20 min se purana hai, naya jawab aa raha hai (engine akela chal raha hai)"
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
