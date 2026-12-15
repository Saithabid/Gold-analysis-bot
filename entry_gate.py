"""Entry gate: a NEW BUY/SELL is only allowed after a checklist ("soch samajh kar entry").
Pure function, no network. An already running signal is never touched by it (no whipsaw): it only decides
whether a signal may START. The result (list of checks) is shown on the page so the user sees WHY it waits."""

AGREE = 0.10          # a group "agrees" when its value points our way by more than this
CHASE_15M = 0.30      # % : gold already ran this much in 15 min in our direction -> late, wait for a pullback
TREND_4H = 0.35       # % : bigger trend (4h) clearly the other way
PRE_REL_S = 600       # no new entry in the last 10 minutes before a High-impact US release


def groups(res):
    """Evidence groups -> value in -1..+1 each (None = group not available)."""
    f = {x["name"]: x for x in res.get("factors", [])}
    out = {"price": res.get("price_action") if f.get("Gold momentum") else None}
    macro = [f[n] for n in ("US Dollar (DXY)", "US 10Y yield", "10Y real yield") if n in f]
    if macro:
        w = sum(x["weight"] for x in macro)
        out["macro"] = sum(x["weight"] * x["value"] for x in macro) / w
    out["news"] = f["News sentiment"]["value"] if "News sentiment" in f else None
    out["flow"] = f["Order flow (proxy)"]["value"] if "Order flow (proxy)" in f else None
    ag = res.get("agreement")
    out["ai"] = (1.0 if ag == "confirmed" else None)   # sign is applied below (AI confirmed = same side as the engine)
    return out


def check(res, g, cs, verif, direction, now):
    """direction: 'BUY' or 'SELL'. Returns (allowed, checks) where checks = [{name, ok, note}]."""
    sg = 1 if direction == "BUY" else -1
    checks = []

    def add(name, ok, note):
        checks.append({"name": name, "ok": bool(ok), "note": note})

    st = (verif or {}).get("status")
    add("Price verified", st in ("verified", "single", None) and st != "conflict",
        "2 sources match" if st == "verified" else "1 source" if st == "single" else "sources mein farq" if st == "conflict" else "n/a")

    pre = bool(cs and cs.get("mode") == "PRE" and cs.get("current") and 0 < cs["current"]["ts"] - now <= PRE_REL_S
               and str(cs["current"].get("impact", "")).lower() == "high")
    add("Release se door", not pre, "High-impact release 10 min mein: news ka intezar" if pre else "theek")

    p15 = (g or {}).get("pct_15m", 0.0) * sg
    add("Late nahi (chase)", p15 < CHASE_15M, f"15m mein {p15:+.2f}% pehle hi chal chuka" if p15 >= CHASE_15M else f"15m {p15:+.2f}%")

    p4 = (g or {}).get("pct_4h", 0.0) * sg
    p1 = (g or {}).get("pct_1h", 0.0) * sg
    counter = p4 <= -TREND_4H and p1 < 0.45
    add("Bara trend ulta nahi", not counter, f"4h trend {p4:+.2f}% khilaf" if counter else f"4h {p4:+.2f}%")

    gr = groups(res)
    ai_agree = gr.pop("ai")
    vals = {k: v for k, v in gr.items() if v is not None}
    agree = [k for k, v in vals.items() if v * sg > AGREE]
    against = [k for k, v in vals.items() if v * sg < -AGREE]
    if ai_agree:
        agree.append("ai")
    ok_ev = len(agree) >= 3 or (len(agree) >= 2 and "price" in agree)
    ok_ev = ok_ev and len(against) < len(agree)
    add("Kam az kam 2-3 saboot", ok_ev, "saath: " + (", ".join(agree) or "koi nahi") + (" | khilaf: " + ", ".join(against) if against else ""))
    return all(c["ok"] for c in checks), checks
