"""Signal track record: logs every BUY/SELL signal with the gold price at that moment and later
checks (after 1h / 4h / 24h) whether price really moved in that direction. Gives the REAL hit-rate.
Saved in signal_log.json (Render free disk is wiped on redeploy/restart, so the history can reset)."""
import json
import os
import threading
import time

import pandas as pd

PATH = os.environ.get("LOG_PATH", "signal_log.json")
HORIZONS = {"1h": 3600, "4h": 4 * 3600, "24h": 24 * 3600}
_lock = threading.Lock()


def _load():
    try:
        with open(PATH, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return []


def _save(rows):
    try:
        tmp = PATH + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(rows, f)
        os.replace(tmp, PATH)
    except Exception as e:
        print("tracker save error:", e)


def price_at(series, t):
    ts = pd.Timestamp(t, unit="s", tz="UTC")
    prev = series[series.index <= ts]
    if len(prev) == 0 or (ts - prev.index[-1]).total_seconds() > 3 * 3600:
        return None
    return float(prev.iloc[-1])


def update(res, gold):
    """Call after every publish: evaluates old signals, records a new one when appropriate."""
    if not gold:
        return
    series, now = gold["series"], time.time()
    market_open = now - series.index[-1].timestamp() < 1800
    with _lock:
        rows, changed = _load(), False
        for r in rows:
            out = r.setdefault("out", {})
            for h, sec in HORIZONS.items():
                if h in out or now < r["ts"] + sec:
                    continue
                p = price_at(series, r["ts"] + sec)
                if p is None:
                    if now > r["ts"] + sec + 3 * 86400:
                        out[h], changed = None, True
                    continue
                d = p - r["price"]
                out[h] = bool(d > 0 if r["dir"] == "BUY" else d < 0)
                changed = True
        if res and res.get("decision") in ("BUY", "SELL") and market_open:
            last = rows[-1] if rows else None
            if not last or last["dir"] != res["decision"] or now - last["ts"] >= 2 * 3600:
                rows.append({"ts": now, "dir": res["decision"], "conf": round(res["confidence"]),
                             "price": gold["last"], "out": {}})
                changed = True
        if changed:
            _save(rows[-500:])


def stats():
    rows = _load()
    hz = {}
    for h in HORIZONS:
        done = [r["out"][h] for r in rows if r.get("out", {}).get(h) is not None]
        hz[h] = (sum(done), len(done))
    return {"total": len(rows), "hz": hz, "recent": rows[-6:][::-1]}
