"""Gold Pulse v4 - XAUUSD monitor. Price check every 15s, full analysis every minute, instant re-analysis on events.
Run:    python app.py
Deploy: gunicorn app:server --workers 1 --threads 4 --timeout 120
Keys (Render > Environment): GEMINI_API_KEY, TWELVEDATA_API_KEY, FINNHUB_API_KEY"""
import json
import os
import re
import tempfile
import threading
import time
from datetime import datetime, timedelta, timezone

import plotly.graph_objects as go
from dash import Dash, Input, Output, ctx, dcc, html

import ai
import data
import entry_gate
import events
import monitor
import notify
import planet
import signal_engine
import signal_state
import tracker

VERSION = "v8.7.1"
PKT = timezone(timedelta(hours=5))
STATE = {"market": {}, "fred": {}, "news": [], "flow": None, "ai": None, "quotes": {}, "verif": None,
         "event": None, "alerts": [], "monitor": [], "pos": {"cot": None, "mfx": None}, "result": None, "updated": None, "seen": set(), "cal": [], "calstate": None}
REPORTS = events.ReportBook()
FAST = {"on": False}   # FAST mode = scheduled release (10 min before .. 20 min after) or a fresh shock
LOCK = threading.Lock()
MASTER_FILE = os.environ.get("MASTER_PATH", os.path.join(tempfile.gettempdir(), "gold_master.json"))


def _load_master():
    try:
        with open(MASTER_FILE) as f:
            j = json.load(f)
        return {"on": bool(j.get("on", True)), "since": float(j.get("since", time.time()))}
    except Exception:
        return {"on": True, "since": time.time()}        # no saved choice: run as before


MASTER = _load_master()     # the ON/OFF switch. OFF = no worker touches any network / API / AI, page shows the last data dimmed


def set_master(on):
    was_off_s = time.time() - MASTER["since"] if not MASTER["on"] else 0
    MASTER["on"], MASTER["since"] = bool(on), time.time()
    if on and was_off_s > 600:                           # woke up after a long pause: the old signal/entry is stale, start fresh
        SIG.cur = SIG.since = SIG.entry = SIG.pend = None
    try:
        with open(MASTER_FILE, "w") as f:
            json.dump(MASTER, f)
    except Exception as e:
        print("master save error:", repr(e))
    if on:                                               # waking up: do not wait for the old schedules
        for k in NXT:
            NXT[k] = 0.0
SIG = signal_state.SignalState()


def snapshot():
    """Copy of STATE for the page. Never blocks the UI for more than 1s, even if a worker holds LOCK."""
    got = LOCK.acquire(timeout=1.0)
    try:
        return dict(STATE)
    finally:
        if got:
            LOCK.release()
NXT = {k: 0.0 for k in ("others", "fh", "td", "news", "flow", "fred", "ai", "cal")}
AI_BUSY = {"v": False, "last": 0.0}
PUB = {"ts": 0.0, "err": "", "n": 0}   # last successful publish / last error (shown on /status)


# ------------------------------------------------------------ background worker
def _publish():
    try:
        now = time.time()
        closed_now = not data.gold_market_open(now)
        with LOCK:
            verif = data.verify_gold(dict(STATE["quotes"]), closed_now)
            STATE["verif"] = verif
            res = signal_engine.compute(STATE["market"], STATE["fred"], STATE["news"], STATE["flow"])
            res = ai.combine(res, STATE["ai"], verif)
            g = STATE["market"].get("gold")
            res["price"] = verif["price"] or (g["last"] if g else None)
            res["closed"] = closed_now                              # weekend / Friday-close rule, independent of feeds
            ages = [now - q["ts"] for q in STATE["quotes"].values() if q and q.get("ts")] + ([g["age_s"]] if g else [])
            res["stale"] = bool(ages) and min(ages) > 1200 and not res["closed"]   # market should be open but data is old
            if res["closed"] and res["decision"] != "NO DATA":
                # market closed: never create a new signal, just remember the last one
                held = SIG.cur or "NEUTRAL"
                res.update(raw_decision=res["decision"], decision=held, confidence=min(res["confidence"], 50.0),
                           prob_up=50.0, since=SIG.since, entry=SIG.entry)
            elif res["decision"] != "NO DATA":
                ev = STATE["event"]
                cs0 = STATE["calstate"]
                fresh = bool(ev and ev.get("big") and now - ev["ts"] < 180) or bool(cs0 and cs0["mode"] == "LIVE")
                raw, raw_conf = res["decision"], res["confidence"]
                eff_in, gate_checks, gate_dir = res["eff_score"], None, None
                tgt = ("BUY" if eff_in >= signal_state.ENTER else "SELL" if eff_in <= -signal_state.ENTER else None)
                if tgt and SIG.cur in (None, "NEUTRAL"):              # a NEW signal must pass the entry checklist first
                    ok_gate, gate_checks = entry_gate.check(res, g, STATE["calstate"], verif, tgt, now)
                    gate_dir = tgt
                    if not ok_gate and not fresh:
                        eff_in = 0.0                                  # not allowed to start yet: stay WAIT
                final = SIG.step(eff_in, fresh, res["price"], now, FAST["on"])
                stopped = None
                if final in ("BUY", "SELL") and SIG.entry and g:      # a held signal that price has clearly beaten must not stay alive
                    risk = monitor.ref_risk(g["series"], res["price"])
                    adverse = (SIG.entry - res["price"]) * (1 if final == "BUY" else -1)
                    if adverse >= 2 * risk or (adverse >= risk and raw != final):
                        stopped = f"{final} signal band: price entry se ${adverse:.0f} khilaf gaya (SL zone), engine ab {raw}"
                        SIG._set("NEUTRAL", res["price"], now)
                        final = "NEUTRAL"
                conf, pup = signal_state.confidence_for(final, res["eff_score"], raw, raw_conf)
                res.update(raw_decision=raw, decision=final, confidence=conf, prob_up=pup,
                           since=SIG.since, entry=SIG.entry, gate=gate_checks, gate_dir=gate_dir, stopped=stopped)
                if final == "NEUTRAL" and raw == "NEUTRAL" and not fresh:
                    res["ai_note"] = "AI aaram par: signal WAIT (peela) hai. BUY/SELL banne par hi AI tajziya karega (quota bachane ke liye)"
            else:
                res.update(since=None, entry=None)
            STATE["result"] = res
            STATE["updated"] = datetime.now(PKT)
            PUB["ts"], PUB["n"], PUB["err"] = time.time(), PUB["n"] + 1, ""
        tracker.update(None if res.get("closed") else res, g)  # file IO outside the lock
        _notify_signal(res)
    except Exception as e:
        PUB["err"] = repr(e)[:200]
        print("publish error:", repr(e))


NOTE = {"sig": None}


def _notify_signal(res):
    """Phone alert (Telegram, optional) when the dashboard's main signal really changes."""
    try:
        d = res.get("decision")
        if res.get("closed") or d in (None, "NO DATA"):
            return
        if NOTE["sig"] is not None and d != NOTE["sig"]:
            if LOCK.acquire(timeout=0.5):
                try:
                    STATE["alerts"].append({"ts": time.time(), "kind": "signal",
                                            "text": f"SIGNAL badla: {NOTE['sig']} → {d} (price {res.get('price') or 0:,.2f}, confidence {res.get('confidence', 0):.0f}%)"})
                finally:
                    LOCK.release()
            notify.send(f"📊 GOLD SIGNAL: {NOTE['sig']} → {d} | price {res.get('price') or 0:,.2f} | confidence {res.get('confidence', 0):.0f}%"
                        + (f" | {res['reasons'][0]['text']}" if res.get("reasons") else ""))
        NOTE["sig"] = d
    except Exception as e:
        print("notify signal error:", repr(e))


def _safe(fn, *a):
    try:
        return fn(*a)
    except Exception as e:
        print(getattr(fn, "__name__", "fn"), "error:", repr(e))
        return None


def _run_ai(reasons):
    try:
        with LOCK:
            snap = (dict(STATE["market"]), dict(STATE["fred"]), list(STATE["news"]), STATE["flow"], STATE["verif"],
                    STATE["calstate"])
        reaction = _reaction(snap[5], snap[0].get("gold"))
        a = _safe(lambda: ai.ask(snap[0], snap[1], snap[2], snap[3], reasons, snap[4], snap[5], reaction))
        if a:
            with LOCK:
                STATE["ai"] = a
        else:
            NXT["ai"] = time.time() + 120
        _publish()
    finally:
        AI_BUSY["v"] = False


def _reaction(cs, g):
    """How far gold has moved since the current scheduled release."""
    if not cs or not cs.get("current") or not g:
        return None
    r = REPORTS.rows.get(cs["current"]["key"])
    if not r or not r.get("base"):
        return None
    return {"move_pct": (g["last"] / r["base"] - 1) * 100}


def trigger_ai(reasons=None):
    if AI_BUSY["v"]:
        return
    AI_BUSY["v"], AI_BUSY["last"] = True, time.time()
    threading.Thread(target=_run_ai, args=(reasons,), daemon=True).start()


START = time.time()
FIRST = {"news": True}


def iv(normal, fast):
    return lambda: fast if FAST["on"] else normal


WSTAT = {}
WLIMIT = {"engine": 45, "gold": 60, "others": 120, "twelve": 60, "swiss": 45,
          "flow": 60, "news": 120, "fred": 90, "calendar": 90, "planet": 60, "monitor": 30, "cot": 60, "mfx": 60, "backtest": 30}


def _spawn(name):
    st = WSTAT[name]
    st["gen"] += 1
    gen = st["gen"]

    def run():
        while st["gen"] == gen:            # an older (hung) thread stops itself when it finally returns
            if not MASTER["on"]:           # switch is OFF: do nothing (no data call, no credit, no AI), just stay alive
                st["start"] = st["end"] = time.time()
                time.sleep(1)
                continue
            t0 = time.time()
            st["start"] = t0
            try:
                st["fn"]()
                st["ok"], st["err"] = True, ""
            except Exception as e:
                st["ok"], st["err"] = False, repr(e)[:160]
                print(name, "error:", repr(e))
            st["end"], st["runs"] = time.time(), st["runs"] + 1
            iv_ = st["interval"]
            every = iv_() if callable(iv_) else iv_
            time.sleep(max(1, every - (time.time() - t0)))

    threading.Thread(target=run, daemon=True, name=f"{name}#{gen}").start()


def _worker(name, interval, fn):
    """Each data source runs in its OWN thread, so one slow/blocked source can never freeze the others.
    The watchdog restarts any worker that hangs or dies."""
    old = WSTAT.get(name)
    if old:
        old["gen"] += 1                 # a leftover thread of the same name stops itself after its current run
    WSTAT[name] = {"fn": fn, "interval": interval, "gen": 0, "runs": 0, "start": 0.0, "end": 0.0,
                   "ok": None, "err": "", "restarts": 0}
    _spawn(name)


WD_EVERY = 10


def watchdog():
    while True:
        time.sleep(WD_EVERY)
        now = time.time()
        for name, st in WSTAT.items():
            running = st["start"] > st["end"]
            limit = WLIMIT.get(name, 90)
            hung = running and now - st["start"] > limit
            iv_ = st["interval"]
            every = iv_() if callable(iv_) else iv_
            dead = (not running) and st["end"] and now - st["end"] > max(300, 3 * every + 120)   # slow jobs (cot/mfx 30 min) are not "dead"
            if (hung or dead) and st["restarts"] < 30:
                st["restarts"] += 1
                st["err"] = f"watchdog restart ({'hung' if hung else 'dead'})"
                st["start"] = st["end"] = now
                _spawn(name)
                print("watchdog restarted", name)


def job_gold():
    g = data.fetch_gold()
    if g:
        with LOCK:
            STATE["market"]["gold"] = g
            if g["src"] == "Yahoo" and g.get("sym") == "XAUUSD=X":      # futures (GC=F) is NOT spot: never a verifier
                STATE["quotes"]["Yahoo"] = {"p": g["last"], "ts": g["ts"]}
            else:
                STATE["quotes"].pop("Yahoo", None)


def job_others():
    o = data.fetch_others()
    if o:
        with LOCK:
            for k, v in o.items():
                if v:
                    STATE["market"][k] = v


def _store_quote(name, q):
    with LOCK:
        if q:
            STATE["quotes"][name] = q
        else:
            STATE["quotes"].pop(name, None)


def job_swiss():
    _store_quote("Swissquote", data.quote_swissquote())


def job_twelve():
    _store_quote("TwelveData", data.fetch_twelvedata())


def job_planet():
    """Feeds the newest closed 1-minute-based candles to the planetary indicator (no network, uses the TwelveData history)."""
    df = data.td_history()
    if df is not None:
        planet.MGR.update(df)
        for r in planet.MGR.new_live():
            notify.send(f"🪐 PLANET M{r['tf']} {r['side']} | Entry {r['entry']:,.2f} | SL {r['sl']:,.2f} | TP1 {r['tp1']:,.2f} | TP2 {r['tp2']:,.2f}")
        data._health("planet", planet.MGR.err == "", ("error: " + planet.MGR.err) if planet.MGR.err else
                     " / ".join(f"M{k} {e.n} candles" for k, e in planet.MGR.engines.items()))
    else:
        data._health("planet", None, "TwelveData candles ka intezar")


def job_cot():
    p = data.fetch_cot()
    if p:
        with LOCK:
            STATE["pos"]["cot"] = p


def job_mfx():
    p = data.fetch_myfxbook()
    with LOCK:
        STATE["pos"]["mfx"] = p


def _backtest_thread():
    try:
        planet.BT["running"], planet.BT["err"] = True, ""
        df = data.td_backfill()
        if df is None:
            raise RuntimeError("TwelveData candles nahi hain")
        planet.BT["res"] = planet.backtest(df)
    except Exception as e:
        planet.BT["err"] = data.redact(repr(e))[:140]
        planet.BT["t_fail"] = time.time()
        print("backtest error:", planet.BT["err"])
    finally:
        planet.BT["running"] = False


def job_backtest():
    """Once per ~12h: pulls ~2 months of 1-minute candles (about 12 credits) and back-tests the planet indicator in a side thread."""
    if planet.BT["running"] or not data.key("TWELVEDATA_API_KEY") or data.td_history() is None:
        return
    r = planet.BT.get("res")
    if r and time.time() - r["t"] < 12 * 3600:
        return
    if time.time() - planet.BT.get("t_fail", 0) < 1800:
        return
    threading.Thread(target=_backtest_thread, daemon=True, name="backtest").start()


MON = {}


def job_monitor():
    """Watches every active signal; warns (card + Telegram) when a pullback looks like a reversal, or a target / SL zone is reached."""
    now = time.time()
    with LOCK:
        g, res = STATE["market"].get("gold"), STATE["result"]
    if not g or not res:
        return
    price = res.get("price") or g["last"]
    closes = g["series"]
    pa = res.get("price_action", 0.0)
    dec = res.get("decision")
    trades = []
    for r in planet.MGR.active():
        trades.append({"name": f"Planet M{r['tf']} {r['side']}", "side": r["side"], "entry": r["entry"], "risk": r["risk"], "tp1": r["tp1"],
                       "level": r["level"], "atr": r["atr"], "tp1_hit": r["status"] == "TP1"})
    if SIG.cur in ("BUY", "SELL") and SIG.entry and not res.get("closed"):
        trades.append({"name": f"Main signal {SIG.cur}", "side": SIG.cur, "entry": SIG.entry, "risk": monitor.ref_risk(closes, price), "tp1": None})
    out = [monitor.assess(t, price, closes, pa, dec) for t in trades]
    with LOCK:
        STATE["monitor"] = out
        seen = set()
        for a in out:
            k = a["name"] + f"|{a['entry']:.2f}"
            seen.add(k)
            st = a["state"]
            if st in ("OK", "PULLBACK"):
                MON[k] = st
                continue
            if MON.get(k) != st:
                MON[k] = st
                txt = (f"{a['name']} (entry {a['entry']:,.2f}, ab {a['pips']:+.0f} pips): {st} - {a['text']}")
                STATE["alerts"].append({"ts": now, "kind": "monitor", "text": txt})
                threading.Thread(target=notify.send, args=("🛡 " + txt,), daemon=True).start()
        for k in [k for k in MON if k not in seen]:
            MON.pop(k, None)


def job_flow():
    fl = data.fetch_orderflow()
    with LOCK:
        STATE["flow"] = fl


def job_news():
    if time.time() < NXT["news"]:
        return
    n = data.fetch_news()
    if n:
        with LOCK:
            STATE["news"] = n
            if FIRST["news"]:  # old headlines are not "breaking"
                STATE["seen"].update(x["title"][:70] for x in n)
        FIRST["news"] = False
        NXT["news"] = time.time() + (30 if FAST["on"] else 120)
    else:
        NXT["news"] = time.time() + 45


def job_fred():
    if time.time() < NXT["fred"]:
        return
    fr = data.fetch_fred()
    if fr and any(fr.values()):
        with LOCK:
            STATE["fred"] = fr
        NXT["fred"] = time.time() + 6 * 3600
    else:
        NXT["fred"] = time.time() + 300


def job_calendar():
    if time.time() < NXT["cal"]:
        return
    ev = data.fetch_calendar()
    if ev is not None:
        with LOCK:
            STATE["cal"] = ev
        NXT["cal"] = time.time() + 1800   # the free feed rate-limits: max 1 call / 30 min
    else:
        NXT["cal"] = time.time() + 600


SENT = {"b": None}


def _sentiment_shift(now):
    """News mood (bullish / mixed / bearish) with hysteresis; a change is an alert. Called with LOCK held."""
    items = STATE["news"]
    if not items:
        return
    avg, _ = signal_engine.score_news(items)
    cur = SENT["b"]
    new = cur
    if cur in (None, "mixed"):
        new = "bullish" if avg > 0.20 else "bearish" if avg < -0.20 else "mixed"
    elif cur == "bullish" and avg < 0.10:
        new = "mixed" if avg > -0.20 else "bearish"
    elif cur == "bearish" and avg > -0.10:
        new = "mixed" if avg < 0.20 else "bullish"
    if cur is not None and new != cur:
        STATE["alerts"].append({"ts": now, "kind": "sentiment",
                                "text": f"NEWS MOOD badal gaya: {cur} → {new} (score {avg:+.2f}, {len(items)} headlines)"})
        threading.Thread(target=notify.send, args=(f"🌡 GOLD NEWS MOOD: {cur} → {new} (score {avg:+.2f})",), daemon=True).start()
    SENT["b"] = new


ALERT_KEEP_S = 6 * 3600
LATCH = {}   # market-move kind -> last time it fired


def _latch(evs, now):
    """A market-move trigger ("Gold +0.08% in 5 min") stays true for the whole 5-minute window, so without this it fired on
    every 5-second tick: Gemini was called every 20s (426 calls in 14h, quota gone) and fast mode never switched off.
    Now each kind fires once, then is silent for 5 minutes. Headlines (Breaking / Data-Fed) are already de-duplicated."""
    out = []
    for e in evs:
        if e.startswith("Nifty"):      # Indian index: not a gold driver, and its feed glitches (Yahoo 429) -> false "halchal"
            continue
        if e.startswith(("Breaking:", "Data/Fed news:")):
            out.append(e)
            continue
        m = re.match(r"[A-Za-z0-9 ]+?(?= [+-]\d)", e)
        kind = m.group(0) if m else e[:12]
        if now - LATCH.get(kind, 0.0) >= 300:
            LATCH[kind] = now
            out.append(e)
    return out


def _is_big(evs, g):
    """Only real shocks (breaking/data headline, or gold >= 0.25% in 5 min) switch on FAST mode (4x quicker signal changes)."""
    if any(e.startswith(("Breaking:", "Data/Fed news:")) for e in evs):
        return True
    return bool(g) and abs(g.get("pct_5m", 0) or 0) >= 0.25


def job_engine():
    now = time.time()
    with LOCK:
        cal = list(STATE["cal"])
    cs = events.calendar_state(cal, now)
    with LOCK:
        STATE["calstate"] = cs
        evs = events.detect(STATE["market"], STATE["news"], STATE["seen"], now, cs["mode"] != "NORMAL")
        evs = _latch(evs, now)
        if evs:
            STATE["event"] = {"ts": now, "reasons": evs[:3], "big": _is_big(evs, STATE["market"].get("gold"))}
            for e in evs:
                if e.startswith(("Breaking:", "Data/Fed news:")):
                    STATE["alerts"].append({"ts": now, "kind": "news", "text": e})
        live = cs.get("live") or []
        for e in live:                                    # a scheduled release (CPI, FOMC, ...) has just come out
            k = "rel-" + str(e.get("key"))
            if k not in STATE["seen"]:
                STATE["seen"].add(k)
                STATE["alerts"].append({"ts": now, "kind": "release", "text": f"RELEASE: {e['title']} abhi aaya (forecast {e.get('forecast') or '-'}, pichla {e.get('previous') or '-'})"})
                evs = list(evs) + [f"RELEASE: {e['title']}"]
        STATE["alerts"][:] = [a for a in STATE["alerts"] if now - a["ts"] < ALERT_KEEP_S][-30:]
        _sentiment_shift(now)
        fresh_alerts = [a["text"] for a in STATE["alerts"] if now - a["ts"] < 8 and a.get("kind") in ("news", "release")]
        ev, ai_view, g = STATE["event"], STATE["ai"], STATE["market"].get("gold")
    for t in fresh_alerts:
        notify.send("📰 GOLD ALERT: " + t)
    FAST["on"] = cs["mode"] != "NORMAL" or bool(ev and ev.get("big") and now - ev["ts"] < 300)
    REPORTS.update(cal, g, now, ai_view["reason"] if ai_view and now - ai_view["ts"] < 900 else "")
    _publish()
    if ai.enabled() and STATE["news"]:
        gap = now - AI_BUSY["last"]
        with LOCK:
            cur = STATE["result"] or {}
        active = cur.get("decision") in ("BUY", "SELL") or cur.get("raw_decision") in ("BUY", "SELL")   # a signal exists or is forming
        stale = not ai_view or now - ai_view["ts"] > 300
        run = False
        if active:                                                          # AI only works while there is a BUY/SELL to judge
            run = now >= NXT["ai"]                                          # normal 5-minute cycle
            run = run or (stale and gap >= 60)                              # a signal just formed: get a fresh opinion
            run = run or (bool(evs) and gap >= (30 if FAST["on"] else 90))  # shock / breaking headline
        run = run or (cs["mode"] == "LIVE" and gap >= 25)                   # every 25s while a release is live
        run = run or (cs["mode"] == "PRE" and cs["current"]["ts"] - now <= 90 and gap >= 60)  # baseline before it
        if run:
            NXT["ai"] = now + 300
            trigger_ai(evs[:3] if evs else None)


WORKERS = (("gold", iv(15, 5), job_gold), ("others", iv(60, 15), job_others),
           ("twelve", 180, job_twelve), ("swiss", iv(20, 8), job_swiss),
           ("flow", iv(60, 20), job_flow), ("news", iv(15, 10), job_news), ("fred", 60, job_fred),
           ("calendar", 60, job_calendar), ("engine", iv(5, 2), job_engine),
           ("planet", 20, job_planet), ("monitor", 15, job_monitor),
           ("cot", 1800, job_cot), ("mfx", 1800, job_mfx), ("backtest", 600, job_backtest))
BOOT = {"pid": None, "wd": None, "lock": threading.Lock()}


def ensure_workers():
    """Start the background threads in THIS process; safe to call any number of times (it is called on every request).
    Needed because gunicorn can fork AFTER the app was imported (--preload, or the master process importing the app):
    threads do not survive a fork, so the child would show frozen data and never run Gemini. If the process id changed,
    or the watchdog thread is gone, everything is started again. Locks are re-created too (a lock held by a thread
    that no longer exists in the child would block the page forever)."""
    global LOCK
    if os.environ.get("GOLD_NO_THREAD"):
        return False
    wd = BOOT["wd"]
    if BOOT["pid"] == os.getpid() and wd is not None and wd.is_alive():
        return False
    with BOOT["lock"]:
        wd = BOOT["wd"]
        if BOOT["pid"] == os.getpid() and wd is not None and wd.is_alive():
            return False
        if BOOT["pid"] is not None and BOOT["pid"] != os.getpid():     # we are a forked child
            LOCK = threading.Lock()
            AI_BUSY["v"] = False
            WSTAT.clear()
        BOOT["pid"] = os.getpid()
        for n, iv_, fn in WORKERS:
            _worker(n, iv_, fn)
        BOOT["wd"] = threading.Thread(target=watchdog, daemon=True, name="watchdog")
        BOOT["wd"].start()
        print("workers started, pid", os.getpid())
        return True


ensure_workers()

# ------------------------------------------------------------------- styling
CSS = """
:root{--card:rgba(255,255,255,.05);--bd:rgba(255,255,255,.09);--mut:#94a3b8;--up:#22c55e;--dn:#ef4444;--am:#f59e0b}
*{box-sizing:border-box}
html,body{margin:0;padding:0;max-width:100%;overflow-x:hidden}
body{background:radial-gradient(900px 500px at 0% -10%,rgba(56,189,248,.20),transparent 60%),
radial-gradient(800px 500px at 100% 0%,rgba(168,85,247,.20),transparent 60%),#070b18;background-attachment:fixed;
color:#e8ecf8;font-family:Inter,system-ui,-apple-system,"Segoe UI",Roboto,sans-serif}
.wrap{max-width:1200px;margin:0 auto;padding:14px}
.top{display:flex;justify-content:space-between;align-items:center;gap:10px;margin-bottom:14px;flex-wrap:wrap}
.brand{font-weight:800;font-size:22px;letter-spacing:.5px;background:linear-gradient(90deg,#fde68a,#f5b301,#f59e0b);
-webkit-background-clip:text;background-clip:text;color:transparent}
.brand small{display:block;font-size:11px;font-weight:600;letter-spacing:1.5px;color:var(--mut);-webkit-text-fill-color:var(--mut)}
.live{display:flex;align-items:center;gap:8px;font-size:12px;color:var(--mut)}
.dot{width:9px;height:9px;border-radius:50%;background:var(--up);animation:pulse 1.6s infinite}
.dot.wait{background:var(--am)}
@keyframes pulse{0%{box-shadow:0 0 0 0 rgba(34,197,94,.7)}70%{box-shadow:0 0 0 10px rgba(34,197,94,0)}100%{box-shadow:0 0 0 0 rgba(34,197,94,0)}}
.mbar{display:flex;align-items:center;gap:12px;flex-wrap:wrap}
.msw{border:0;border-radius:999px;padding:11px 20px;font-weight:800;font-size:14px;letter-spacing:.5px;cursor:pointer;color:#fff}
.msw.on{background:linear-gradient(90deg,#16a34a,#22c55e);box-shadow:0 0 18px rgba(34,197,94,.35)}
.msw.off{background:linear-gradient(90deg,#b91c1c,#ef4444);box-shadow:0 0 18px rgba(239,68,68,.35)}
.mnote{font-size:12px;color:var(--mut);flex:1;min-width:200px}
#shell.dim{opacity:.38;filter:grayscale(.85)}
.cols{display:grid;grid-template-columns:minmax(0,1fr);gap:14px}
@media(min-width:960px){.cols{grid-template-columns:minmax(0,1.15fr) minmax(0,1fr)}}
.col{display:flex;flex-direction:column;gap:14px;min-width:0}
.card{background:var(--card);border:1px solid var(--bd);border-radius:18px;padding:16px;min-width:0;backdrop-filter:blur(6px)}
.card h3{margin:0 0 12px;font-size:12px;letter-spacing:1.4px;text-transform:uppercase;color:var(--mut);font-weight:700}
.hero{border-radius:24px;padding:22px 20px;color:#fff;position:relative;overflow:hidden;min-width:0}
.hero.buy{background:linear-gradient(135deg,#047857 0%,#16a34a 55%,#4ade80 135%);box-shadow:0 14px 44px rgba(34,197,94,.35)}
.hero.sell{background:linear-gradient(135deg,#991b1b 0%,#dc2626 55%,#f87171 135%);box-shadow:0 14px 44px rgba(239,68,68,.35)}
.hero.neutral{background:linear-gradient(135deg,#b45309 0%,#f59e0b 70%,#fcd34d 140%);box-shadow:0 14px 44px rgba(245,158,11,.30)}
.hero.nodata,.hero.closed{background:linear-gradient(135deg,#1e293b,#334155)}
.hero-top{display:flex;justify-content:space-between;align-items:flex-start;gap:10px;flex-wrap:wrap}
.hero-tag{font-size:12px;font-weight:700;letter-spacing:2px;opacity:.92}
.hero-px{text-align:right;font-size:13px;opacity:.95}
.hero-px b{display:block;font-size:24px;font-weight:800}
.hero-big{font-size:clamp(52px,17vw,96px);font-weight:800;line-height:1.02;margin:6px 0 2px;letter-spacing:1px}
.hero-sub{font-size:15px;opacity:.97;margin-bottom:10px}
.hold{font-size:13px;font-weight:600;background:rgba(0,0,0,.20);border-radius:12px;padding:8px 12px;margin-bottom:12px;line-height:1.45}
.hero-row{display:flex;gap:10px}
.hero-box{flex:1;background:rgba(255,255,255,.16);border-radius:14px;padding:10px 8px;text-align:center;min-width:0}
.hero-num{font-size:clamp(22px,7vw,34px);font-weight:800}
.hero-lbl{font-size:10px;letter-spacing:1.2px;opacity:.9;font-weight:700}
.hero-bar{height:10px;background:rgba(255,255,255,.25);border-radius:99px;margin:14px 0 4px;overflow:hidden}
.hero-bar>div{height:100%;background:#fff;border-radius:99px}
.chips{display:flex;flex-wrap:wrap;gap:6px;margin-top:10px}
.chip{font-size:12px;font-weight:600;padding:4px 10px;border-radius:99px;background:rgba(255,255,255,.18)}
.chip.good{background:rgba(255,255,255,.30)}
.chip.bad{background:rgba(0,0,0,.30)}
.trend{display:flex;align-items:center;gap:8px;flex-wrap:wrap;margin:2px 0 12px}
.trend .tl{font-size:13px;font-weight:800;letter-spacing:.5px;background:rgba(255,255,255,.22);border-radius:99px;padding:5px 12px}
.banner{background:rgba(0,0,0,.28);border:1px solid rgba(255,255,255,.35);border-radius:12px;padding:8px 12px;margin-bottom:12px;font-size:13px;font-weight:700;animation:blink 1.4s infinite}
@keyframes blink{50%{background:rgba(0,0,0,.12)}}
.ainote{margin-top:12px;font-size:12px;font-weight:600;line-height:1.4;background:rgba(0,0,0,.22);border-radius:12px;padding:9px 12px}
.price{display:flex;align-items:baseline;gap:10px;flex-wrap:wrap}
.price .v{font-size:34px;font-weight:800}
.meter{position:relative;height:14px;border-radius:99px;background:linear-gradient(90deg,#ef4444,#f59e0b 50%,#22c55e);margin:10px 4px 6px}
.meter>i{position:absolute;top:-5px;width:6px;height:24px;border-radius:4px;background:#fff;box-shadow:0 0 0 3px rgba(0,0,0,.35);transform:translateX(-50%)}
.mlab{display:flex;justify-content:space-between;font-size:11px;font-weight:700;color:var(--mut)}
.split{display:flex;height:38px;border-radius:12px;overflow:hidden;font-weight:800;font-size:14px;color:#fff}
.split>div{display:flex;align-items:center;padding:0 10px;white-space:nowrap;overflow:hidden}
.split .b{background:linear-gradient(90deg,#16a34a,#22c55e)}
.split .s{background:linear-gradient(90deg,#ef4444,#dc2626);justify-content:flex-end}
.small{font-size:11px;color:var(--mut);margin-top:8px;line-height:1.45}
.tiles{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:10px}
@media(min-width:560px){.tiles{grid-template-columns:repeat(3,minmax(0,1fr))}}
.tile{background:var(--card);border:1px solid var(--bd);border-radius:16px;padding:12px;min-width:0}
.t-name{font-size:11px;font-weight:700;letter-spacing:1px;color:var(--mut);text-transform:uppercase}
.t-val{font-size:22px;font-weight:800;margin:2px 0 6px}
.t-src{font-size:10px;color:#64748b;margin-top:6px}
.pill{display:inline-block;font-size:12px;font-weight:700;padding:2px 8px;border-radius:99px}
.up{background:rgba(34,197,94,.16);color:#4ade80}
.down{background:rgba(239,68,68,.16);color:#f87171}
.flat{background:rgba(148,163,184,.16);color:#cbd5e1}
.imp{font-size:11px;font-weight:700;margin-top:6px}
.imp.up,.imp.down,.imp.flat{background:none}
.frow{margin-bottom:12px}
.fhead{display:flex;justify-content:space-between;gap:8px;font-size:14px;font-weight:700}
.fhead span:last-child{font-size:12px}
.ftrack{position:relative;height:9px;border-radius:99px;background:rgba(255,255,255,.08);margin:6px 0 3px}
.ftrack>div{position:absolute;top:0;height:9px;border-radius:99px}
.ftrack:after{content:"";position:absolute;left:50%;top:-2px;width:1px;height:13px;background:rgba(255,255,255,.35)}
.fnote{font-size:11px;color:var(--mut)}
.nitem{padding:12px 0;border-bottom:1px solid rgba(255,255,255,.07)}
.nitem:last-child{border-bottom:none}
.nmeta{display:flex;flex-wrap:wrap;gap:6px;align-items:center;margin-bottom:5px;font-size:11px;color:var(--mut)}
.ncat{font-weight:700;padding:2px 8px;border-radius:99px;border:1px solid}
.nitem a{color:#e8ecf8;text-decoration:none;font-size:14px;line-height:1.35;font-weight:500}
.more>summary{cursor:pointer;list-style:none;padding:13px 16px;border-radius:14px;background:var(--card);border:1px solid var(--bd);font-weight:700;font-size:13px;color:#e8ecf8;display:flex;justify-content:space-between;align-items:center}
.more>summary::-webkit-details-marker{display:none}
.more>summary::after{content:"▾";opacity:.7}.more[open]>summary::after{content:"▴"}
.more[open]>summary{margin-bottom:12px}
.morebody{display:grid;gap:12px;min-width:0}
.btn{margin-top:10px;width:100%;padding:11px;border-radius:12px;border:1px solid var(--bd);background:rgba(255,255,255,.07);color:#e8ecf8;font-weight:700;font-size:13px;cursor:pointer}
.btn.hide{display:none}
.rec{display:flex;flex-wrap:wrap;gap:8px;margin-bottom:10px}
.rbox{flex:1;min-width:84px;background:rgba(255,255,255,.06);border-radius:12px;padding:8px;text-align:center}
.rbox b{display:block;font-size:20px}.rbox span{font-size:10px;color:var(--mut);font-weight:700;letter-spacing:1px}
.pblock{display:grid;grid-template-columns:minmax(0,1.5fr) minmax(0,1fr);gap:12px;margin-bottom:12px}
@media(max-width:520px){.pblock{grid-template-columns:minmax(0,1fr)}}
.pbox2{border-radius:22px;padding:18px;color:#fff;background:linear-gradient(135deg,#312e81,#6d28d9);box-shadow:0 8px 24px rgba(79,70,229,.25)}
.pbtop{display:flex;justify-content:space-between;align-items:center}
.pbt{font-size:13px;font-weight:800;letter-spacing:1.5px;background:rgba(255,255,255,.2);border-radius:99px;padding:4px 12px;display:inline-block}
.pbadge{font-size:12px;font-weight:800;padding:4px 12px;border-radius:99px;background:rgba(0,0,0,.28)}
.pbadge.go{background:#fff;color:#4c1d95}.pbadge.win{background:#bbf7d0;color:#14532d}.pbadge.loss{background:#fecaca;color:#7f1d1d}
.pbig{font-size:38px;font-weight:800;margin:8px 0 2px;line-height:1.1}
.pbwhen{font-size:14px}.pbs{font-size:12px;opacity:.8;margin-top:6px;line-height:1.4}
.prows2{display:grid;gap:6px;margin-top:12px}
.prow2{display:flex;align-items:center;gap:8px;background:rgba(0,0,0,.22);border-radius:12px;padding:9px 12px}
.prow2 .pk{font-size:12px;font-weight:700;width:80px;opacity:.85}.prow2 b{font-size:19px;flex:1}.prow2 .pn{font-size:11px;opacity:.75}
.prow2.s b{color:#fecaca}.prow2.t b{color:#bbf7d0}
.pside2{background:var(--card);border:1px solid var(--bd);border-radius:22px;padding:14px;min-width:0}
.plh{font-size:12px;font-weight:700;letter-spacing:1px;color:var(--mut);text-transform:uppercase}
.plsums{display:flex;gap:12px;align-items:baseline;margin:8px 0;font-size:13px;color:var(--mut)}
.plsum b{font-size:22px;color:#e8ecf8}.plsum.w b{color:#86efac}.plsum.l b{color:#fca5a5}
.pllist{display:grid;gap:4px;max-height:260px;overflow:auto}
.plrow{display:flex;justify-content:space-between;font-size:13px;padding:6px 8px;border-radius:8px;background:rgba(255,255,255,.05)}
.pr.w{color:#86efac}.pr.l{color:#fca5a5}.pr.o{color:#94a3b8}
.health{display:flex;flex-wrap:wrap;gap:8px;margin-top:14px}
.hchip{font-size:11px;font-weight:600;padding:5px 10px;border-radius:99px;background:var(--card);border:1px solid var(--bd);color:var(--mut)}
.hchip b{display:inline-block;width:8px;height:8px;border-radius:50%;margin-right:6px;background:var(--am)}
.hchip.ok b{background:var(--up)}.hchip.fail b{background:var(--dn)}
.foot{color:#64748b;font-size:11px;text-align:center;margin:16px 0 6px;line-height:1.5}
"""

app = Dash(__name__, title="Gold Pulse", update_title=None,
           meta_tags=[{"name": "viewport", "content": "width=device-width, initial-scale=1"}])
server = app.server


@server.before_request
def _keep_workers_alive():
    ensure_workers()          # no-op when the threads of this process are already running


app.index_string = (
    "<!DOCTYPE html><html><head>{%metas%}<title>{%title%}</title>{%favicon%}{%css%}"
    '<link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700;800&display=swap" rel="stylesheet">'
    "<style>" + CSS + "</style></head><body>{%app_entry%}"
    "<footer>{%config%}{%scripts%}{%renderer%}</footer></body></html>"
)

app.layout = html.Div([
    dcc.Interval(id="tick", interval=15_000, n_intervals=0),
    dcc.Interval(id="boot", interval=3_000, n_intervals=0, max_intervals=25),
    html.Div(html.Div([html.Button("●  ON", id="master", n_clicks=0, className="msw on"),
                       html.Div("", id="master-note", className="mnote")], className="mbar"), className="wrap",
             style={"paddingBottom": "0", "paddingTop": "10px"}),
    html.Div([
        html.Div(id="root", className="wrap", style={"paddingBottom": "0"}),
        html.Div(className="wrap", style={"paddingTop": "0", "paddingBottom": "0"}, children=html.Div([
            html.H3("Live news: last 48h, sorted by impact on gold"),
            html.Div(id="news-list"),
            html.Button("See more", id="news-toggle", n_clicks=0, className="btn"),
        ], className="card", style={"marginTop": "14px"})),
        html.Div(id="root2", className="wrap", style={"paddingTop": "0"}),
    ], id="shell", className=""),
])

# ------------------------------------------------------------------- helpers
CAT_COLORS = {"India/Nifty": "#f472b6", "Gold": "#f5b301", "Fed/Macro": "#38bdf8", "Iran/Gulf": "#fb923c",
              "Russia/Ukraine": "#a78bfa", "USA Politics": "#2dd4bf"}
HEALTH_LABELS = [("gold", "Gold feed"), ("td", "TwelveData"), ("sq", "Swissquote"), ("market", "Market data"),
                 ("news", "News"), ("fred", "Fed"), ("cal", "Calendar"), ("flow", "Order flow"), ("ai", "AI analysts"), ("ds", "DeepSeek"), ("gq", "Groq"),
                 ("planet", "Planet indicator"), ("cot", "CFTC COT"), ("mfx", "Myfxbook")]


def _cls(v, eps=0.005):
    return "up" if v > eps else "down" if v < -eps else "flat"


def _arrow(v, eps=0.005):
    return "▲" if v > eps else "▼" if v < -eps else "■"


def ago(ts):
    if not ts:
        return ""
    s = int(time.time() - ts)
    return f"{s}s" if s < 90 else f"{s // 60}m" if s < 5400 else f"{s // 3600}h" if s < 172800 else f"{s // 86400}d"


def dur(sec):
    h, m = divmod(int(sec) // 60, 60)
    return f"{h}h {m}m" if h else f"{m}m"


def tile(name, value, chg_text=None, chg=0.0, impact=None, src=None):
    kids = [html.Div(name, className="t-name"), html.Div(value, className="t-val")]
    if chg_text is not None:
        kids.append(html.Span(f"{_arrow(chg)} {chg_text}", className=f"pill {_cls(chg)}"))
    if impact is not None:
        label = "Gold ▲ bullish" if impact > 0 else "Gold ▼ bearish" if impact < 0 else "Gold ■ neutral"
        kids.append(html.Div(label, className=f"imp {_cls(impact, 0)}"))
    if src:
        kids.append(html.Div(src, className="t-src"))
    return html.Div(kids, className="tile")


def srcline(d):
    if not d:
        return None
    if d["src"] == "FRED":
        return "FRED · daily (1 din purana)"
    return f"{d['src']} · {ago(d['ts'])} ago"


def health_strip():
    chips = []
    for k, label in HEALTH_LABELS:
        h = data.HEALTH.get(k, {"ok": None, "detail": "waiting"})
        cls = "ok" if h["ok"] else "fail" if h["ok"] is False else ""
        chips.append(html.Span([html.B(), f"{label}: {h['detail']}"], className=f"hchip {cls}"))
    return html.Div(chips, className="health")


def topbar(updated):
    live = updated is not None
    age = int(time.time() - PUB["ts"]) if PUB["ts"] else None
    stale = age is not None and age > 60
    label = ("⏸ BAND: purana data (updates ruke hue hain)" if not MASTER["on"] else
             "Connecting..." if not live else
             f"⚠ Signal engine {age}s se ruka hua hai" if stale else
             f"Updated {updated.strftime('%H:%M:%S')} PKT · {age}s pehle")
    return html.Div([
        html.Div(["◆ GOLD PULSE", html.Small(f"XAUUSD LIVE MONITOR · {VERSION}")], className="brand"),
        html.Div([html.Span(className="dot wait" if (stale or not live or not MASTER["on"]) else "dot"), html.Span(label)], className="live"),
    ], className="top")


def trend_of(g):
    a, b = g.get("pct_15m", 0), g.get("pct_1h", 0)
    if a < -0.03 and b < -0.03:
        return "DOWN", "▼", "Abhi bhi neeche (DOWN) chal raha hai"
    if a > 0.03 and b > 0.03:
        return "UP", "▲", "Abhi bhi upar (UP) chal raha hai"
    return "SIDEWAYS", "■", "Abhi range mein (sideways) hai"


def gold_chart(g, entry=None):
    s = g["series"].iloc[-360:]
    try:
        x = s.index.tz_convert("Asia/Karachi")
    except Exception:
        x = s.index
    lo, hi = float(s.min()), float(s.max())
    if entry:
        lo, hi = min(lo, entry), max(hi, entry)
    pad = (hi - lo) * 0.08 or 1
    fig = go.Figure(go.Scatter(x=x, y=s.values, mode="lines", line=dict(color="#f5b301", width=2.2),
                               fill="tozeroy", fillcolor="rgba(245,179,1,0.12)"))
    shapes = []
    if entry:
        shapes.append(dict(type="line", xref="paper", x0=0, x1=1, yref="y", y0=entry, y1=entry,
                           line=dict(color="#ffffff", width=1, dash="dot")))
    fig.update_layout(
        template="plotly_dark", paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)",
        margin=dict(l=44, r=8, t=8, b=28), hovermode="x unified", showlegend=False, shapes=shapes,
        yaxis=dict(range=[lo - pad, hi + pad], gridcolor="rgba(255,255,255,.06)"),
        xaxis=dict(gridcolor="rgba(255,255,255,.04)"), font=dict(color="#94a3b8", size=11))
    return fig


# --------------------------------------------------------------------- hero
def verif_chips(v):
    if not v or v["status"] == "none":
        return []
    head = {"verified": f"✔ PRICE VERIFIED · {len(v['sources'])} sources · spread ${v['spread']:.2f}",
            "single": "⚠ UNVERIFIED · 1 source only",
            "conflict": f"✖ SOURCES DISAGREE · ${v['spread']:.2f}"}[v["status"]]
    chips = [html.Span(head, className="chip " + ("good" if v["status"] == "verified" else "bad"))]
    for s in v["sources"]:
        chips.append(html.Span(f"{'✔' if s['ok'] else '✖'} {s['name']} {s['p']:,.2f}", className="chip"))
    return chips


def hero(res, g, verif, ev, cs=None):
    if not res or res["decision"] == "NO DATA":
        msg = "Data load ho raha hai..." if (not res or time.time() - START < 150) else "Abhi data nahi mil raha"
        return html.Div([html.Div("GOLD (XAUUSD) SIGNAL", className="hero-tag"),
                         html.Div("WAIT", className="hero-big"),
                         html.Div(msg + " Neeche status dekhein.", className="hero-sub")], className="hero nodata")
    price = res.get("price")
    px = html.Div([html.Span("GOLD SPOT"), html.B(f"{price:,.2f}" if price else "n/a")], className="hero-px")
    if res.get("closed"):
        last = {"BUY": "BUY", "SELL": "SELL"}.get(res["decision"], "WAIT")
        return html.Div([
            html.Div([html.Div("GOLD (XAUUSD) SIGNAL", className="hero-tag"), px], className="hero-top"),
            html.Div("MARKET CLOSED", className="hero-big", style={"fontSize": "clamp(34px,11vw,64px)"}),
            html.Div("Gold market band hai (weekend / Friday close). Sunday raat khulte hi signal khud shuru ho jayega. "
                     "Neeche ke numbers aakhri band hone wali price ke hain.", className="hero-sub"),
            html.Div(f"Aakhri signal: {last} · naya signal band market mein nahi banta", className="hold"),
            html.Div(verif_chips(verif), className="chips"),
        ], className="hero closed")
    dec, conf, up = res["decision"], res["confidence"], res["prob_up"]
    cls, word, sub = {
        "BUY": ("buy", "▲ BUY", "PUMP: gold upar jane ka rujhan"),
        "SELL": ("sell", "▼ SELL", "DUMP: gold neeche jane ka rujhan"),
        "NEUTRAL": ("neutral", "● WAIT", "Abhi saaf direction nahi, wait karein"),
    }[dec]
    if res.get("agreement") == "conflict":
        sub = "AI analysts aur engine mein ikhtilaf hai, wait karein"
    elif dec in ("BUY", "SELL") and conf < 60:
        sub += " (kamzor signal, ehtiyat karein)"
    if res.get("verif_note"):
        sub = sub + " · " + res["verif_note"]
    kids = []
    if res.get("stale"):
        kids.append(html.Div("⚠ Market khula hai magar price data 20 min se purana hai: signal par bharosa na karein", className="banner"))
    if cs and cs.get("mode") in ("PRE", "LIVE") and cs.get("current"):
        e, dt = cs["current"], cs["current"]["ts"] - time.time()
        fc = f"forecast {e['forecast'] or '-'} · previous {e['previous'] or '-'}"
        if cs["mode"] == "PRE":
            txt = f"⏰ {e['title']} ({e['impact']}) {int(dt // 60):02d}:{int(dt % 60):02d} baad · {fc} · FAST MODE ON"
        else:
            rr = REPORTS.rows.get(e["key"])
            mv = f" · gold {(g['last'] / rr['base'] - 1) * 100:+.2f}% since release" if rr and rr.get("base") and g else ""
            txt = f"🔴 LIVE: {e['title']} {int(-dt) // 60}m {int(-dt) % 60}s pehle aaya · {fc}{mv} · FAST MODE ON"
        kids.append(html.Div(txt, className="banner"))
    if ev:
        kids.append(html.Div("⚡ HALCHAL: " + " | ".join(ev["reasons"]) + f" ({ago(ev['ts'])} ago)", className="banner"))
    kids.append(html.Div([html.Div("GOLD (XAUUSD) SIGNAL", className="hero-tag"), px], className="hero-top"))
    kids += [html.Div(word, className="hero-big"), html.Div(sub, className="hero-sub")]
    if g:
        tname, tar, tmsg = trend_of(g)
        tchips = [html.Span(f"{tar} {tname}", className="tl")]
        for lab, k in (("15m", "pct_15m"), ("1h", "pct_1h"), ("4h", "pct_4h")):
            tchips.append(html.Span(f"{lab} {g.get(k, 0):+.2f}%", className="chip"))
        kids.append(html.Div(tchips, className="trend"))
        kids.append(html.Div(tmsg + (" (signal ke ulta, ehtiyat karein)" if
                    (dec == "BUY" and tname == "DOWN") or (dec == "SELL" and tname == "UP") else ""), className="small",
                    style={"marginTop": "-6px", "marginBottom": "10px", "color": "#fff", "opacity": ".9"}))
    if res.get("since") and dec in ("BUY", "SELL") and res.get("entry") and price:
        mv = (price - res["entry"]) * (1 if dec == "BUY" else -1)      # profit (+) / loss (-) FROM THE SIGNAL'S SIDE (SELL: price up = minus)
        good = mv > 0.01
        kids.append(html.Div(
            f"Signal {datetime.fromtimestamp(res['since'], PKT).strftime('%H:%M')} se ({dur(time.time() - res['since'])}) · "
            f"entry {res['entry']:,.2f} · ab {'faida' if mv >= 0 else 'nuqsan'} {mv:+.2f}$ " + ("(signal sahi chal raha ✔)" if good else "(abhi signal ke khilaf ✖)" if mv < -0.01 else ""),
            className="hold"))
    kids += [
        html.Div([
            html.Div([html.Div(f"{conf:.0f}%", className="hero-num"), html.Div("CONFIDENCE", className="hero-lbl")], className="hero-box"),
            html.Div([html.Div(f"{up:.0f}%", className="hero-num"), html.Div("UP CHANCE", className="hero-lbl")], className="hero-box"),
            html.Div([html.Div(f"{100 - up:.0f}%", className="hero-num"), html.Div("DOWN CHANCE", className="hero-lbl")], className="hero-box"),
        ], className="hero-row"),
        html.Div(html.Div(style={"width": f"{max(2, min(100, conf))}%"}), className="hero-bar"),
        html.Div([html.Span(f"{'▲' if r['bull'] else '▼'} {r['text']}", className="chip") for r in res["reasons"]], className="chips"),
    ]
    if res.get("stopped"):
        kids.append(html.Div("🛑 " + res["stopped"] + ". Naye signal ka intezar.", className="small",
                             style={"color": "#fff", "fontWeight": "700", "background": "rgba(0,0,0,.28)", "padding": "8px 12px",
                                    "borderRadius": "12px", "marginTop": "8px"}))
    gate = res.get("gate")
    if gate and dec == "NEUTRAL":                       # a BUY/SELL is forming but the checklist has not passed yet
        bad = [c for c in gate if not c["ok"]]
        kids.append(html.Div([html.Div(f"🧠 {res.get('gate_dir')} soch rahe hain, abhi entry nahi: " +
                                       ("checklist poori nahi" if bad else "ek aur tasdeeq ka intezar"), className="small",
                                       style={"color": "#fff", "fontWeight": "700", "marginBottom": "4px"}),
                              *[html.Div(f"{'✔' if c['ok'] else '✖'} {c['name']}: {c['note']}", className="small",
                                         style={"color": "#fff", "opacity": ".92"}) for c in gate]], className="hold"))
    if res.get("votes"):
        kids.append(html.Div([html.Span(f"🤖 {v['role']}: {v['decision']} {v['confidence']}%", className="chip") for v in res["votes"]], className="chips"))
    kids.append(html.Div(verif_chips(verif), className="chips"))
    kids.append(html.Div(res.get("ai_note", ""), className="ainote"))
    return html.Div(kids, className=f"hero {cls}")


def cal_card(cs):
    rows = []
    for e in (cs["next"][:5] if cs else []):
        mins = (e["ts"] - time.time()) / 60
        left = f"{int(mins // 60)}h {int(mins % 60)}m" if mins >= 60 else f"{int(mins)}m"
        t = datetime.fromtimestamp(e["ts"], PKT).strftime("%a %d %b %H:%M")
        rows.append(html.Div([
            html.Div([html.Span(e["impact"], className="pill " + ("down" if e["impact"] == "High" else "flat")),
                      html.Span(f"{t} PKT · {left} baad")], className="nmeta"),
            html.Div(f"{e['title']} · forecast {e['forecast'] or '-'} / previous {e['previous'] or '-'}",
                     style={"fontSize": "14px", "fontWeight": "500"})], className="nitem"))
    if not rows:
        rows = [html.Div("Calendar abhi load nahi hua (neeche Calendar chip dekhein). Breaking-news triggers phir bhi chalte hain.",
                         className="small")]
    return html.Div([html.H3("Upcoming US data (PKT): FAST mode 10 min pehle shuru"), *rows,
                     html.Div("CPI, PPI, FOMC, jobs, inflation, interest rate: in par dashboard 10 min pehle tez ho jata hai aur "
                              "release ke baad har 25 second mein AI tajziya karta hai.", className="small")], className="card")


def report_card():
    rows = []
    for r in REPORTS.recent(4):
        fm = lambda v: "⏳" if v is None else f"{v:+.2f}%"
        t = datetime.fromtimestamp(r["ts"], PKT).strftime("%d %b %H:%M")
        rows.append(html.Div([
            html.Div([html.Span(f"{t} PKT"), html.Span(f"1m {fm(r['m1'])}", className="chip"),
                      html.Span(f"5m {fm(r['m5'])}", className="chip"), html.Span(f"15m {fm(r['m15'])}", className="chip")],
                     className="nmeta"),
            html.Div(f"{r['title']} (forecast {r['forecast'] or '-'} / previous {r['previous'] or '-'})",
                     style={"fontSize": "14px", "fontWeight": "600"}),
            html.Div(("AI: " + r["reason"]) if r["reason"] else "", className="small")], className="nitem"))
    if not rows:
        return None
    return html.Div([html.H3("Event report: release ke baad gold ne kya kiya"), *rows], className="card")


def record_card():
    s = tracker.stats()
    boxes = [html.Div([html.B(f"{hit / n * 100:.0f}%" if n else "-"), html.Span(f"{h} sahi ({hit}/{n})")], className="rbox")
             for h, (hit, n) in s["hz"].items()]
    recent = []
    for r in s["recent"]:
        o = r.get("out", {})
        marks = " ".join(f"{h}{'✔' if o[h] else '✖'}" if o.get(h) is not None else f"{h}⏳" for h in ("1h", "4h"))
        t = datetime.fromtimestamp(r["ts"], PKT).strftime("%d %b %H:%M")
        recent.append(html.Span(f"{'▲ BUY' if r['dir'] == 'BUY' else '▼ SELL'} {t} · {marks}", className="hchip"))
    note = (f"Ab tak {s['total']} signals log hue. Kam se kam 30 signals ke baad hi % par bharosa karein. "
            "Free server restart/redeploy par yeh history reset ho sakti hai.")
    return html.Div([html.H3("Signal track record (asli accuracy)"), html.Div(boxes, className="rec"),
                     html.Div(recent, className="health", style={"marginTop": "0"}), html.Div(note, className="small")],
                    className="card")


def _fp(x):
    return "-" if x is None else f"{x:,.2f}"


def _ago_txt(sec):
    sec = max(0, int(sec))
    if sec < 90:
        return "abhi abhi"
    return f"{dur(sec)} pehle"


def _pips(d):
    return abs(d) / planet.PIP


def planet_card(price=None):
    """Sun + All Planets Reversal indicator. One calm indigo signal box (entry / SL / TP1 / TP2 with pips and a profit-booking plan),
    a side list of the last 24 hours' results, and the shadow / back-test comparison of the TP/SL profiles."""
    try:
        v = planet.MGR.view(price)
    except Exception as e:
        return html.Div([html.H3("Planet indicator"), html.Div(f"Display error: {e}", className="small")], className="card")
    now = time.time()
    blocks, extra = [], []
    for t in v["tfs"]:
        tf, L, s_ = t["tf"], t["last"], t["stats"]
        if not t["ready"]:
            box = html.Div([html.Div(f"M{tf}", className="pbt"), html.Div("Tayyar ho raha hai", className="pbig"),
                            html.Div(f"Candles jama ho rahi hain ({t['bars']}/{planet.PINE['lookback'] + 1})", className="pbs")], className="pbox2")
        elif L is None:
            box = html.Div([html.Div(f"M{tf}", className="pbt"), html.Div("Koi signal nahi", className="pbig"),
                            html.Div("Naya signal candle band hone par yahin aayega.", className="pbs")], className="pbox2")
        else:
            buy = L["side"] == "BUY"
            age = now - L["t_sig"]
            far = price is not None and abs(price - L["entry"]) > 0.35 * L["risk"]
            if L["status"] == "OPEN":
                badge, bcls = (("ABHI LEIN", "go") if age <= tf * 60 * 1.5 and not far else ("Late: entry na lein", "late"))
            else:
                badge, bcls = {"TP1": ("TP1 HIT ✔", "win"), "TP2": ("TP2 HIT ✔✔", "win"), "SL": ("SL HIT ✖", "loss"),
                               "EXP": ("Khatam (24h)", "late")}[L["status"]]
            sl_note = "Entry par (breakeven)" if L["status"] in ("TP1", "TP2") else f"{_pips(L['entry'] - L['sl']):.0f} pips"
            rows = [("Entry", _fp(L["entry"]), "yahan se", "e"), ("Stop loss", _fp(L["sl"]), sl_note, "s"),
                    ("TP 1", _fp(L["tp1"]), f"+{_pips(L['tp1'] - L['entry']):.0f} pips", "t"),
                    ("TP 2", _fp(L["tp2"]), f"+{_pips(L['tp2'] - L['entry']):.0f} pips", "t")]
            kids = [html.Div([html.Span(f"M{tf}", className="pbt"), html.Span(badge, className=f"pbadge {bcls}")], className="pbtop"),
                    html.Div(f"{'▲ BUY' if buy else '▼ SELL'}", className="pbig"),
                    html.Div([html.B(datetime.fromtimestamp(L["t_sig"], PKT).strftime("%d %b, %H:%M PKT")), f" · {_ago_txt(age)}"], className="pbwhen"),
                    html.Div(f"M{tf} candle band hone par signal bana", className="pbs"),
                    html.Div([html.Div([html.Span(n, className="pk"), html.B(val), html.Span(nt, className="pn")], className=f"prow2 {c}")
                              for n, val, nt, c in rows], className="prows2"),
                    html.Div(f"Profit booking: TP1 ({_pips(L['tp1'] - L['entry']):.0f} pips) par aadha band, SL entry par; baqi TP2 ({_pips(L['tp2'] - L['entry']):.0f} pips) par.",
                             className="pbs"),
                    html.Div("1 pip = $0.10 price move (100 pips = $10)", className="pbs")]
            if L["status"] == "OPEN" and price:
                kids.append(html.Div(f"Abhi price {_fp(price)} · entry se {(price - L['entry']) / planet.PIP:+.0f} pips", className="pbs"))
            if L.get("way"):
                kids.append(html.Div("TP planet line se pehle rakha hai (wahan price ruk sakta hai).", className="pbs"))
            box = html.Div(kids, className="pbox2")
        hist = [html.Div([html.Span(f"{'▲' if r['side'] == 'BUY' else '▼'} {datetime.fromtimestamp(r['t_sig'], PKT).strftime('%H:%M')}"),
                          html.B({"TP1": "TP1 ✔", "TP2": "TP2 ✔✔", "SL": "SL ✖", "EXP": "khatam", "OPEN": "chal raha"}[r["status"]],
                                 className="pr " + ("w" if r["status"] in ("TP1", "TP2") else "l" if r["status"] == "SL" else "o"))],
                         className="plrow") for r in t["recent"]]
        sh = t.get("shadow") or {}
        shl = [html.Div([html.Span(n), html.B(f"{x['win_pct']:.0f}% · {x['net_r']:+.1f}R · {x['n']}") if x["n"] else html.B("-")], className="plrow")
               for n, x in sh.items()]
        side = html.Div([html.Div(f"M{tf} · pichle 24 ghante", className="plh"),
                         html.Div([html.Span([html.B(str(s_["wins"])), " TP"], className="plsum w"),
                                   html.Span([html.B(str(s_["sl"])), " SL"], className="plsum l"),
                                   html.Span(f"{s_['win_pct']:.0f}% jeet" if s_["win_pct"] is not None else "-", className="plsum")],
                                  className="plsums"),
                         html.Div(hist if hist else html.Div("Abhi koi nahi", className="pbs"), className="pllist"),
                         html.Div(f"Net {s_['net_r']:+.1f}R", className="pbs") if s_["resolved"] else None,
                         ], className="pside2")
        blocks.append(html.Div([box, side], className="pblock"))
        extra.append(html.Div([html.Div("SL/TP profile test (24h, live): jeet% · net R · trades", className="plh"), html.Div(shl, className="pllist"),
                               html.Div(f"Dikhaya ja raha profile: {t['prof']}", className="pbs")]))
    bt = v.get("bt")
    if bt:
        extra.append(html.Div([html.Div(f"Back-test: pichle ~{bt['days']:.0f} trading din ({bt['bars']} M15 candles), abhi cooldown {planet.PINE['cooldown']}", className="plh",
                                        style={"marginTop": "10px"}), *bt_charts(bt),
                               html.Div("Cooldown kam karne se signal zyada aate hain (Render mein PLANET_COOLDOWN), lekin sirf tab jab net R behtar ho. "
                                        "Spread/commission is hisab mein shamil nahi. Past ka nateeja future ki guarantee nahi.", className="small")]))
    elif v.get("bt_running"):
        extra.append(html.Div("Back-test chal raha hai (purani candles aa rahi hain)...", className="small"))
    elif v.get("bt_err"):
        extra.append(html.Div(f"Back-test: {v['bt_err']}", className="small"))
    if extra:
        blocks.append(more("Test / back-test (see more)", extra))
    note = ("TradingView indicator ka hu-ba-hu port. Signal candle band hone ke baad aata hai (3 min tak der ho sakti hai). "
            "TP planet line se pehle ruk jata hai; TP1 hit ke baad SL entry par aa jata hai. Fehrist 24 ghante baad khud hat jati hai. "
            "Guarantee nahi, financial advice nahi.")
    if v["err"]:
        note += f" Error: {v['err']}"
    return html.Div([html.H3("Sun + Planets: Entry / TP / SL"), *blocks, html.Div(note, className="small")], className="card")


def alert_card(alerts):
    """Breaking headlines, data releases, news-mood shifts, signal changes and trade warnings of the last 3 hours."""
    now = time.time()
    rows = [a for a in alerts if now - a["ts"] < 3 * 3600][::-1][:6]
    if not rows:
        return None
    items = []
    for a in rows:
        t, kind = a["text"], a.get("kind", "news")
        bull, bear = "(bullish for gold)" in t, "(bearish for gold)" in t
        if kind == "monitor":
            cls, label = "down", "⚠ Trade warning"
        elif kind == "sentiment":
            cls, label = "flat", "🌡 News mood"
        elif kind == "signal":
            cls, label = "flat", "📊 Signal"
        elif kind == "release":
            cls, label = "flat", "● Data release"
        else:
            cls = "up" if bull else "down" if bear else "flat"
            label = f"{'▲' if bull else '▼' if bear else '●'} {'Gold ke liye acha' if bull else 'Gold ke liye bura' if bear else 'Zaroori khabar'}"
        title = re.sub(r"^(Breaking: |Data/Fed news: )", "", t).replace(" (bullish for gold)", "").replace(" (bearish for gold)", "")
        items.append(html.Div([html.Div([html.Span(label, className=f"pill {cls}"),
                                         html.Span(f"{datetime.fromtimestamp(a['ts'], PKT).strftime('%H:%M')} PKT · {ago(a['ts'])} pehle")], className="nmeta"),
                               html.Div(title, style={"fontSize": "14px", "fontWeight": "600", "lineHeight": "1.35"})], className="nitem"))
    return html.Div([html.H3("Alerts (khabar / mood / signal / trade)"), *items], className="card")


_MSTYLE = {"OK": ("up", "THEEK"), "PULLBACK": ("up", "PULLBACK: HOLD"), "CAUTION": ("flat", "EHTIYAT: HOLD"),
           "REVERSAL": ("down", "REVERSAL: EXIT"), "SLZONE": ("down", "SL ZONE: EXIT"), "TARGET": ("up", "TARGET: PROFIT BOOK"),
           "BREAKEVEN": ("flat", "ENTRY PAR EXIT")}


def monitor_card(mon):
    """Live health of every active signal: pullback (hold) or reversal (exit)."""
    if not mon:
        return None
    items = []
    for a in mon:
        cls, lab = _MSTYLE.get(a["state"], ("flat", a["state"]))
        kids = [html.Div([html.Span(lab, className=f"pill {cls}"), html.Span(f"{a['name']} · entry {_fp(a['entry'])} · ab {_fp(a['price'])}")], className="nmeta"),
                html.Div(f"{a['pips']:+.0f} pips · {a['adverse_r']:.2f}R khilaf" if a["move"] < 0 else f"{a['pips']:+.0f} pips profit",
                         style={"fontSize": "16px", "fontWeight": "700", "margin": "4px 0"}),
                html.Div(a["text"], className="small", style={"marginTop": "2px"})]
        kids += [html.Div("• " + e, className="small", style={"marginTop": "2px"}) for e in a["evidence"]]
        items.append(html.Div(kids, className="nitem"))
    return html.Div([html.H3("Active signals monitor"), *items,
                     html.Div("Rules: pullback = chhota naqsan bina ulat-palat ke saboot ke; reversal = kam az kam 2 saboot (setup toota, momentum, "
                              "main signal ulta, gold ki chaal ulti). Yeh andaza hai, guarantee nahi.", className="small")], className="card")


_FIG_BASE = dict(template="plotly_dark", paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)", font=dict(color="#94a3b8", size=11),
                 showlegend=False)
_GRAPH_CFG = {"displayModeBar": False, "responsive": True}


def more(title, children, cls="more"):
    """Collapsed block (pure HTML <details>): See more / See less, no server round-trip."""
    return html.Details([html.Summary(title), html.Div(children, className="morebody")], className=cls)


def pos_card(pos, fl=None):
    """ONE graph for who is long / short: big funds (CFTC COT, weekly), retail crowd (Myfxbook) and the order-flow proxy
    (Kraken PAXG). Plus a small history of the funds' net position. Information only, NOT part of the signal score."""
    pos = pos or {}
    cot, mfx = pos.get("cot"), pos.get("mfx")
    rows = []                                  # (label, long %)
    if cot:
        rows.append((f"Bade funds · COT ({cot['date'][5:]})", cot["long_pct"]))
    if mfx:
        rows.append(("Retail · Myfxbook", mfx["long_pct"]))
    if fl:
        rows.append(("Order flow · PAXG", fl["buy_ratio"] * 100))
    if not rows:
        return None
    labels = [r[0] for r in rows][::-1]
    lg = [r[1] for r in rows][::-1]
    fig = go.Figure()
    fig.add_bar(y=labels, x=lg, orientation="h", marker_color="#22c55e", text=[f"Long/Buy {v:.0f}%" for v in lg], textposition="inside",
                insidetextanchor="start", hoverinfo="skip")
    fig.add_bar(y=labels, x=[100 - v for v in lg], orientation="h", marker_color="#ef4444", text=[f"Short/Sell {100 - v:.0f}%" for v in lg],
                textposition="inside", insidetextanchor="end", hoverinfo="skip")
    fig.update_layout(**_FIG_BASE, barmode="stack", margin=dict(l=4, r=4, t=4, b=4), height=46 * len(rows) + 26,
                      xaxis=dict(range=[0, 100], visible=False), yaxis=dict(automargin=True, tickfont=dict(size=11, color="#cbd5e1")))
    kids = [html.H3("Kaun long / kaun short"), dcc.Graph(figure=fig, config=_GRAPH_CFG, style={"height": f"{46 * len(rows) + 26}px"})]
    hist = (cot or {}).get("hist") or []
    if len(hist) >= 3:
        f2 = go.Figure(go.Bar(x=[h[0][5:] for h in hist], y=[h[1] for h in hist],
                              marker_color=["#22c55e" if h[1] >= 0 else "#ef4444" for h in hist], hovertemplate="%{x}: %{y:,}<extra></extra>"))
        f2.update_layout(**_FIG_BASE, margin=dict(l=44, r=4, t=4, b=24), height=110,
                         yaxis=dict(gridcolor="rgba(255,255,255,.06)", tickformat=".2s"), xaxis=dict(type="category", tickfont=dict(size=9)))
        d = cot.get("d_net")
        kids += [html.Div(f"Bade funds ka net long, pichle {len(hist)} hafte" + (f" (is hafte {d:+,})" if d is not None else ""), className="plh",
                          style={"marginTop": "10px"}),
                 dcc.Graph(figure=f2, config=_GRAPH_CFG, style={"height": "110px"})]
    kids.append(html.Div("Sirf maloomat, signal ke score mein shamil nahi. COT har hafte aata hai (Friday). Retail crowd aksar ulta chalti hai. "
                         "Order flow asal XAUUSD OTC nahi, Kraken ke gold-token PAXG ka hai (signal mein weight 6%).", className="small"))
    return html.Div(kids, className="card")


def bt_charts(bt):
    """Back-test as graphs: net R and win % per cooldown for each TP/SL profile."""
    cds = sorted({x["cd"] for x in bt["rows"]}, reverse=True)
    names = list(planet.PROFILES)
    colors = {"tight": "#f59e0b", "wide": "#6366f1", "far": "#14b8a6"}

    def fig_for(key, title, fmt, line=None):
        f = go.Figure()
        for n in names:
            vals = []
            for cd in cds:
                x = next(r for r in bt["rows"] if r["cd"] == cd and r["prof"] == n)
                vals.append(x[key] if x[key] is not None else 0)
            f.add_bar(name=n, x=[f"cooldown {c}" for c in cds], y=vals, marker_color=colors[n], text=[fmt.format(v) for v in vals],
                      textposition="outside", cliponaxis=False)
        if line is not None:
            f.add_hline(y=line, line_dash="dot", line_color="#94a3b8")
        f.update_layout(**dict(_FIG_BASE, showlegend=True), barmode="group", height=190, margin=dict(l=36, r=4, t=22, b=28), title=dict(text=title, font=dict(size=12)),
                        legend=dict(orientation="h", y=-0.2, font=dict(size=10)), yaxis=dict(gridcolor="rgba(255,255,255,.06)"))
        return f
    per_day = ", ".join(f"cooldown {c}: {next(r for r in bt['rows'] if r['cd'] == c)['per_day']:.1f} signal/din" for c in cds)
    return [dcc.Graph(figure=fig_for("net_r", "Net R (zyada = behtar, 0 se neeche = nuqsan)", "{:+.0f}", 0), config=_GRAPH_CFG, style={"height": "190px"}),
            dcc.Graph(figure=fig_for("win_pct", "Jeet % (50% = barabar)", "{:.0f}%", 50), config=_GRAPH_CFG, style={"height": "190px"}),
            html.Div(per_day, className="small")]


# --------------------------------------------------------------------- build
def news_items(res, expanded, raw=None):
    now = time.time()
    src = (res.get("news") if res else None) or (signal_engine.score_news(raw)[1] if raw else [])
    items = [n for n in src if n.get("ts") and now - n["ts"] <= data.NEWS_MAX_AGE]
    items.sort(key=lambda n: (-abs(n.get("impact", 0)), -n["ts"]))
    shown = items if expanded else items[:2]
    out = []
    for n in shown[:60]:
        imp = n.get("impact", 0)
        cls = "up" if imp >= 5 else "down" if imp <= -5 else "flat"
        col = CAT_COLORS.get(n["cat"], "#94a3b8")
        out.append(html.Div([
            html.Div([html.Span(n["cat"], className="ncat", style={"color": col, "borderColor": col + "66", "background": col + "1a"}),
                      html.Span(f"Impact {imp:+d}%", className=f"pill {cls}"),
                      html.Span(f"{n.get('src', '')} · {ago(n['ts'])} ago")], className="nmeta"),
            html.A(n["title"], href=n["link"], target="_blank", rel="noopener"),
        ], className="nitem"))
    return out, max(0, len(items) - 2)


def build(expanded=False):
    st = snapshot()
    res, mk, fr, fl, verif = st["result"], st["market"], st["fred"], st["flow"], st["verif"]
    ev = st["event"] if st["event"] and time.time() - st["event"]["ts"] < 600 else None
    cs = st["calstate"]
    top = topbar(st["updated"])
    foot = html.Div("Sirf information/educational maqsad ke liye, financial advice nahi. Signal 100% sahi nahi hota. "
                    "Hamesha stop-loss use karein.", className="foot")
    if not res or res["decision"] == "NO DATA":
        nw, nx = news_items(res, expanded, st["news"])
        return ([top, hero(res, None, verif, None)], nw, ("See less" if expanded else f"See more ({nx})"),
                "btn" if nx else "btn hide", [health_strip(), foot])

    g = mk.get("gold")
    pos = max(3, min(97, (res["score"] + 1) / 2 * 100))
    meter = html.Div([html.H3("Market bias (engine score)"),
                      html.Div(html.I(style={"left": f"{pos}%"}), className="meter"),
                      html.Div([html.Span("STRONG SELL"), html.Span("NEUTRAL"), html.Span("STRONG BUY")], className="mlab")],
                     className="card")
    flow = pos_card(st["pos"], fl) or html.Div([html.H3("Kaun long / kaun short"), html.Div("Abhi data available nahi.", className="small")], className="card")

    tiles = []
    if g:
        gp = res.get("price") or g["last"]
        gname = "Gold (PAXG)" if g.get("src") == "Kraken PAXG" else "Gold futures" if g.get("sym") == "GC=F" else "Gold spot"
        tiles.append(tile(gname, f"{gp:,.2f}", f"{g['pct_1d']:+.2f}% 24h", g["pct_1d"], src=srcline(g)))
    d = mk.get("dxy")
    if d:
        tiles.append(tile("Dollar DXY" if d["src"] != "FRED" else "USD index*", f"{d['last']:.2f}", f"{d['pct_1d']:+.2f}%", d["pct_1d"],
                          0 if abs(d["pct_1d"]) < 0.05 else -d["pct_1d"], srcline(d)))
    for k, label in (("ndx", "US100 · Nasdaq-100"), ("dji", "US30 · Dow Jones"), ("nifty", "NIFTY 50 (India)")):
        x = mk.get(k)
        if x:
            tiles.append(tile(label, f"{x['last']:,.1f}", f"{x['pct_1d']:+.2f}%", x["pct_1d"], src=srcline(x)))
    v = mk.get("vix")
    if v:
        tiles.append(tile("VIX (fear)", f"{v['last']:.2f}", f"{v['pct_1d']:+.2f}%", v["pct_1d"], src=srcline(v)))
    for k, label in (("wti", "Crude WTI"), ("brent", "Crude Brent")):
        o = mk.get(k)
        if o:
            tiles.append(tile(label, f"{o['last']:.2f}", f"{o['pct_1d']:+.2f}%", o["pct_1d"], src=srcline(o)))
    for k, label in (("us10y", "US 10Y"), ("us5y", "US 5Y"), ("us3m", "US 3M")):
        y = mk.get(k)
        if y:
            tiles.append(tile(label + " yield", f"{y['last']:.3f}%", f"{y['chg_1d'] * 100:+.1f} bp", y["chg_1d"],
                              0 if abs(y["chg_1d"]) < 0.01 else -y["chg_1d"], srcline(y)))
    if fr.get("real10"):
        r = fr["real10"]
        tiles.append(tile("10Y real yield", f"{r['last']:.2f}%", f"{r['chg5'] * 100:+.0f} bp 5d", r["chg5"],
                          0 if abs(r["chg5"]) < 0.02 else -r["chg5"], "FRED · daily"))
    if fr.get("fedfunds"):
        tiles.append(tile("Fed funds rate", f"{fr['fedfunds']['last']:.2f}%", src="FRED · daily"))

    chart = html.Div([html.H3("Gold trend (1-minute, last 6h)"),
                      dcc.Graph(figure=gold_chart(g, res.get("entry")), config={"displayModeBar": False, "responsive": True},
                                style={"height": "260px"})], className="card") if g else None

    rows = []
    for x in res["factors"]:
        vv = x["value"]
        c = "#22c55e" if vv > 0.05 else "#ef4444" if vv < -0.05 else "#64748b"
        w = abs(vv) * 50
        rows.append(html.Div([
            html.Div([html.Span(x["name"]), html.Span(f"{'BULLISH' if vv > 0.05 else 'BEARISH' if vv < -0.05 else 'NEUTRAL'}  {vv:+.2f}", style={"color": c})], className="fhead"),
            html.Div(html.Div(style={"background": c, "left": f"{50 if vv >= 0 else 50 - w}%", "width": f"{w}%"}), className="ftrack"),
            html.Div(f"{x['note']}  (weight {x['weight']:.0%})", className="fnote"),
        ], className="frow"))
    factors = html.Div([html.H3("Why this signal"), *rows], className="card")

    left = [c for c in (hero(res, g, verif, ev, cs), alert_card(st["alerts"]), monitor_card(st["monitor"]), meter, flow) if c is not None]
    lower = [c for c in (cal_card(cs), report_card(), factors, record_card()) if c is not None]
    right = [c for c in (chart, planet_card(g["last"] if g else None), more("Calendar / report / factors / record (see more)", lower) if lower else None) if c is not None]
    root = [top, html.Div([html.Div(left, className="col"), html.Div(right, className="col")], className="cols"),
            html.Div(more("Market data: original sources (see more)", html.Div(tiles, className="tiles")), style={"marginTop": "14px"})]
    news, extra = news_items(res, expanded, st["news"])
    label = "See less" if expanded else f"See more ({extra})"
    return root, news or html.Div("Abhi koi news nahi (48h).", className="small"), label, "btn" if extra else "btn hide", [more("System health (see more)", health_strip()), foot]


def _bt_status():
    r = planet.BT.get("res")
    return {"running": planet.BT["running"], "err": planet.BT["err"],
            "rows": [{k: (round(x[k], 2) if isinstance(x[k], float) else x[k]) for k in ("cd", "prof", "n", "win_pct", "net_r", "per_day")}
                     for x in r["rows"]] if r else None, "days": round(r["days"]) if r else None}


def _planet_status():
    try:
        v = planet.MGR.view()
        return {"err": v["err"], "tfs": [{"tf": t["tf"], "bars": t["bars"], "ready": t["ready"], "stats": t["stats"],
                                          "last": t["last"]} for t in v["tfs"]]}
    except Exception as e:
        return {"err": repr(e)}


@server.route("/status")
def status():
    """Open  https://<your-app>.onrender.com/status  to see what works and the last errors (no secrets shown)."""
    from flask import jsonify
    ensure_workers()
    st = snapshot()
    res, upd, ev, verif, cs = st["result"], st["updated"], st["event"], st["verif"], st["calstate"]
    now = time.time()
    workers = {n: {"runs": w["runs"], "ok": w["ok"], "err": w["err"], "restarts": w["restarts"],
                   "running_for_s": round(now - w["start"]) if w["start"] > w["end"] else 0,
                   "last_end_ago_s": round(now - w["end"]) if w["end"] else None} for n, w in WSTAT.items()}
    return jsonify(version=VERSION, updated=str(upd), publish_age_s=round(now - PUB["ts"]) if PUB["ts"] else None,
                   publish_count=PUB["n"], publish_error=PUB["err"], market_open=data.gold_market_open(),
                   decision=res["decision"] if res else None, confidence=round(res["confidence"], 1) if res else None,
                   raw_decision=res.get("raw_decision") if res else None, closed=res.get("closed") if res else None,
                   agreement=res.get("agreement") if res else None, price_check=verif, last_event=ev,
                   fast_mode=FAST["on"], master_on=MASTER["on"], planet=_planet_status(), telegram={"on": notify.enabled(), **notify.STAT}, monitor=[{k: a[k] for k in ("name", "state", "advice", "pips", "adverse_r")} for a in st["monitor"]],
                   positioning=st["pos"], backtest=_bt_status(),
                   alerts=[a["text"][:100] for a in st["alerts"][-5:]], ai_calls_24h=ai.calls_24h(), news_count=len(st["news"]),
                   calendar={"mode": cs["mode"], "next": [{"title": e["title"], "in_min": round((e["ts"] - now) / 60)}
                                                         for e in cs["next"][:4]]} if cs else None,
                   keys_set={"gemini": bool(data.key("GEMINI_API_KEY")), "deepseek": bool(data.key("DEEPSEEK_API_KEY")), "groq": bool(data.key("GROQ_API_KEY")), "twelvedata": bool(data.key("TWELVEDATA_API_KEY")),
                             "finnhub": bool(data.key("FINNHUB_API_KEY"))},
                   pid=os.getpid(), workers=workers, health=data.HEALTH, last_errors=data.LAST_ERR, uptime_s=int(now - START),
                   threads=sorted(t.name for t in threading.enumerate() if t.daemon))


def master_view():
    """(button text, button class, note, shell class) for the current switch position."""
    if MASTER["on"]:
        return "●  ON  (band karne ke liye dabayein)", "msw on", "Chal raha hai. Data, news aur signal live hain.", ""
    mins = int((time.time() - MASTER["since"]) / 60)
    return ("○  OFF  (chalane ke liye dabayein)", "msw off",
            f"BAND ({mins} min se): koi data, news, AI ya API limit use nahi ho rahi. Neeche purana (puraana) data dhundla dikh raha hai.", "dim")


@app.callback(Output("root", "children"), Output("news-list", "children"), Output("news-toggle", "children"),
              Output("news-toggle", "className"), Output("root2", "children"), Output("tick", "interval"),
              Output("master", "children"), Output("master", "className"), Output("master-note", "children"),
              Output("shell", "className"),
              Input("tick", "n_intervals"), Input("boot", "n_intervals"), Input("news-toggle", "n_clicks"),
              Input("master", "n_clicks"))
def update(_t, _b, clicks, _m):
    try:
        if ctx.triggered_id == "master":
            set_master(not MASTER["on"])
        mv = master_view()
        if MASTER["on"]:
            ensure_workers()
            if time.time() - PUB["ts"] > 20 and LOCK.acquire(timeout=0.5):
                LOCK.release()
                _publish()         # engine thread stalled: compute a fresh signal from the latest data right now
        return (*build(bool((clicks or 0) % 2)), 5_000 if (FAST["on"] and MASTER["on"]) else 15_000, *mv)
    except Exception as e:  # never show a blank page
        print("build error:", repr(e))
        return [topbar(None), html.Div(f"Display error: {e}", className="card")], [], "See more", "btn hide", [health_strip()], 15_000, *master_view()


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 8050)), debug=False)
