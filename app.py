"""Gold Pulse v4 - XAUUSD monitor. Price check every 15s, full analysis every minute, instant re-analysis on events.
Run:    python app.py
Deploy: gunicorn app:server --workers 1 --threads 4 --timeout 120
Keys (Render > Environment): GEMINI_API_KEY, TWELVEDATA_API_KEY, FINNHUB_API_KEY"""
import os
import threading
import time
from datetime import datetime, timedelta, timezone

import plotly.graph_objects as go
from dash import Dash, Input, Output, dcc, html

import ai
import data
import events
import signal_engine
import signal_state
import tracker

VERSION = "v4"
PKT = timezone(timedelta(hours=5))
STATE = {"market": {}, "fred": {}, "news": [], "flow": None, "ai": None, "quotes": {}, "verif": None,
         "event": None, "result": None, "updated": None, "seen": set()}
LOCK = threading.Lock()
SIG = signal_state.SignalState()
NXT = {k: 0.0 for k in ("others", "fh", "td", "news", "flow", "fred", "ai")}
AI_BUSY = {"v": False, "last": 0.0}


# ------------------------------------------------------------ background worker
def _publish():
    try:
        now = time.time()
        with LOCK:
            verif = data.verify_gold(dict(STATE["quotes"]))
            STATE["verif"] = verif
            res = signal_engine.compute(STATE["market"], STATE["fred"], STATE["news"], STATE["flow"])
            res = ai.combine(res, STATE["ai"], verif)
            g = STATE["market"].get("gold")
            res["price"] = verif["price"] or (g["last"] if g else None)
            res["closed"] = bool(g and g["age_s"] > 1200)
            if res["decision"] != "NO DATA":
                ev = STATE["event"]
                fresh = bool(ev and now - ev["ts"] < 180)
                raw, raw_conf = res["decision"], res["confidence"]
                final = SIG.step(res["eff_score"], fresh, res["price"], now)
                conf, pup = signal_state.confidence_for(final, res["eff_score"], raw, raw_conf)
                res.update(raw_decision=raw, decision=final, confidence=conf, prob_up=pup,
                           since=SIG.since, entry=SIG.entry)
            else:
                res.update(since=None, entry=None)
            STATE["result"] = res
            STATE["updated"] = datetime.now(PKT)
        tracker.update(res, g)  # file IO outside the lock
    except Exception as e:
        print("publish error:", repr(e))


def _safe(fn, *a):
    try:
        return fn(*a)
    except Exception as e:
        print(getattr(fn, "__name__", "fn"), "error:", repr(e))
        return None


def _run_ai(reasons):
    try:
        with LOCK:
            snap = (dict(STATE["market"]), dict(STATE["fred"]), list(STATE["news"]), STATE["flow"], STATE["verif"])
        a = _safe(lambda: ai.ask(snap[0], snap[1], snap[2], snap[3], reasons, snap[4]))
        if a:
            with LOCK:
                STATE["ai"] = a
        else:
            NXT["ai"] = time.time() + 120
        _publish()
    finally:
        AI_BUSY["v"] = False


def trigger_ai(reasons=None):
    if AI_BUSY["v"]:
        return
    AI_BUSY["v"], AI_BUSY["last"] = True, time.time()
    threading.Thread(target=_run_ai, args=(reasons,), daemon=True).start()


def refresh_loop():
    first_news = True
    while True:
        t0 = time.time()
        g = _safe(data.fetch_gold)
        if g:
            with LOCK:
                STATE["market"]["gold"] = g
                if g["src"] == "Yahoo":
                    STATE["quotes"]["Yahoo"] = {"p": g["last"], "ts": g["ts"]}
                else:
                    STATE["quotes"].pop("Yahoo", None)
        now = time.time()
        if now >= NXT["others"]:
            o = _safe(data.fetch_others)
            if o:
                with LOCK:
                    for k, v in o.items():
                        if v:
                            STATE["market"][k] = v
            NXT["others"] = now + 60
        if now >= NXT["fh"]:
            q = _safe(data.quote_finnhub)
            with LOCK:
                if q:
                    STATE["quotes"]["Finnhub"] = q
                else:
                    STATE["quotes"].pop("Finnhub", None)
            NXT["fh"] = now + 15
        if now >= NXT["td"]:
            q = _safe(data.quote_twelvedata)
            with LOCK:
                if q:
                    STATE["quotes"]["TwelveData"] = q
                else:
                    STATE["quotes"].pop("TwelveData", None)
            NXT["td"] = now + 180        # free plan: 800 calls/day
        if now >= NXT["flow"]:
            fl = _safe(data.fetch_orderflow)
            with LOCK:
                STATE["flow"] = fl
            NXT["flow"] = now + 60
        if now >= NXT["news"]:
            n = _safe(data.fetch_news)
            if n:
                with LOCK:
                    STATE["news"] = n
                    if first_news:
                        STATE["seen"].update(x["title"][:70] for x in n)  # don't treat old headlines as breaking
                first_news = False
                NXT["news"] = now + 120
            else:
                NXT["news"] = now + 45
        if now >= NXT["fred"]:
            fr = _safe(data.fetch_fred)
            if fr and any(fr.values()):
                with LOCK:
                    STATE["fred"] = fr
                NXT["fred"] = now + 6 * 3600
            else:
                NXT["fred"] = now + 300

        with LOCK:
            evs = events.detect(STATE["market"], STATE["news"], STATE["seen"], now)
            if evs:
                STATE["event"] = {"ts": now, "reasons": evs[:3]}
        _publish()

        if ai.enabled() and STATE["news"]:
            urgent = bool(evs) and time.time() - AI_BUSY["last"] >= 45
            if time.time() >= NXT["ai"] or urgent:
                NXT["ai"] = time.time() + 300
                trigger_ai(evs[:3] if evs else None)

        time.sleep(max(3, 15 - (time.time() - t0)))


if not os.environ.get("GOLD_NO_THREAD"):
    threading.Thread(target=refresh_loop, daemon=True).start()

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
.btn{margin-top:10px;width:100%;padding:11px;border-radius:12px;border:1px solid var(--bd);background:rgba(255,255,255,.07);color:#e8ecf8;font-weight:700;font-size:13px;cursor:pointer}
.btn.hide{display:none}
.rec{display:flex;flex-wrap:wrap;gap:8px;margin-bottom:10px}
.rbox{flex:1;min-width:84px;background:rgba(255,255,255,.06);border-radius:12px;padding:8px;text-align:center}
.rbox b{display:block;font-size:20px}.rbox span{font-size:10px;color:var(--mut);font-weight:700;letter-spacing:1px}
.health{display:flex;flex-wrap:wrap;gap:8px;margin-top:14px}
.hchip{font-size:11px;font-weight:600;padding:5px 10px;border-radius:99px;background:var(--card);border:1px solid var(--bd);color:var(--mut)}
.hchip b{display:inline-block;width:8px;height:8px;border-radius:50%;margin-right:6px;background:var(--am)}
.hchip.ok b{background:var(--up)}.hchip.fail b{background:var(--dn)}
.foot{color:#64748b;font-size:11px;text-align:center;margin:16px 0 6px;line-height:1.5}
"""

app = Dash(__name__, title="Gold Pulse", update_title=None,
           meta_tags=[{"name": "viewport", "content": "width=device-width, initial-scale=1"}])
server = app.server
app.index_string = (
    "<!DOCTYPE html><html><head>{%metas%}<title>{%title%}</title>{%favicon%}{%css%}"
    '<link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700;800&display=swap" rel="stylesheet">'
    "<style>" + CSS + "</style></head><body>{%app_entry%}"
    "<footer>{%config%}{%scripts%}{%renderer%}</footer></body></html>"
)

app.layout = html.Div([
    dcc.Interval(id="tick", interval=15_000, n_intervals=0),
    dcc.Interval(id="boot", interval=3_000, n_intervals=0, max_intervals=25),
    html.Div(id="root", className="wrap", style={"paddingBottom": "0"}),
    html.Div(className="wrap", style={"paddingTop": "0", "paddingBottom": "0"}, children=html.Div([
        html.H3("Live news: last 48h, sorted by impact on gold"),
        html.Div(id="news-list"),
        html.Button("See more", id="news-toggle", n_clicks=0, className="btn"),
    ], className="card", style={"marginTop": "14px"})),
    html.Div(id="root2", className="wrap", style={"paddingTop": "0"}),
])

# ------------------------------------------------------------------- helpers
CAT_COLORS = {"Gold": "#f5b301", "Fed/Macro": "#38bdf8", "Iran/Gulf": "#fb923c",
              "Russia/Ukraine": "#a78bfa", "USA Politics": "#2dd4bf"}
HEALTH_LABELS = [("gold", "Gold feed"), ("td", "TwelveData"), ("fh", "Finnhub"), ("market", "Market data"),
                 ("news", "News"), ("fred", "Fed"), ("flow", "Order flow"), ("ai", "AI analysts")]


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
    return html.Div([
        html.Div(["◆ GOLD PULSE", html.Small(f"XAUUSD LIVE MONITOR · {VERSION}")], className="brand"),
        html.Div([html.Span(className="dot" if live else "dot wait"),
                  html.Span(f"Updated {updated.strftime('%H:%M:%S')} PKT · har 15s check" if live else "Connecting...")],
                 className="live"),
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


def hero(res, g, verif, ev):
    if not res or res["decision"] == "NO DATA":
        msg = "Data load ho raha hai..." if not res else "Abhi data nahi mil raha"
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
            html.Div("Gold market abhi band hai. Khulte hi signal khud shuru ho jayega.", className="hero-sub"),
            html.Div(f"Aakhri signal: {last} ({res['confidence']:.0f}%)", className="hold"),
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
    if res.get("verif_note"):
        sub = res["verif_note"]
    kids = []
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
        mv = price - res["entry"]
        good = (mv > 0) == (dec == "BUY") and abs(mv) > 0.01
        kids.append(html.Div(
            f"Signal {datetime.fromtimestamp(res['since'], PKT).strftime('%H:%M')} se ({dur(time.time() - res['since'])}) · "
            f"entry {res['entry']:,.2f} · ab {mv:+.2f}$ " + ("(signal sahi chal raha ✔)" if good else "(abhi signal ke khilaf ✖)" if abs(mv) > 0.01 else ""),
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
    if res.get("votes"):
        kids.append(html.Div([html.Span(f"🤖 {v['role']}: {v['decision']} {v['confidence']}%", className="chip") for v in res["votes"]], className="chips"))
    kids.append(html.Div(verif_chips(verif), className="chips"))
    kids.append(html.Div(res.get("ai_note", ""), className="ainote"))
    return html.Div(kids, className=f"hero {cls}")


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


# --------------------------------------------------------------------- build
def news_items(res, expanded):
    now = time.time()
    items = [n for n in (res["news"] if res else []) if n.get("ts") and now - n["ts"] <= data.NEWS_MAX_AGE]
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
    with LOCK:
        st = dict(STATE)
    res, mk, fr, fl, verif = st["result"], st["market"], st["fred"], st["flow"], st["verif"]
    ev = st["event"] if st["event"] and time.time() - st["event"]["ts"] < 600 else None
    top = topbar(st["updated"])
    foot = html.Div("Sirf information/educational maqsad ke liye, financial advice nahi. Signal 100% sahi nahi hota. "
                    "Hamesha stop-loss use karein.", className="foot")
    if not res or res["decision"] == "NO DATA":
        return [top, hero(res, None, verif, None)], [], "See more", "btn hide", [health_strip(), foot]

    g = mk.get("gold")
    pos = max(3, min(97, (res["score"] + 1) / 2 * 100))
    meter = html.Div([html.H3("Market bias (engine score)"),
                      html.Div(html.I(style={"left": f"{pos}%"}), className="meter"),
                      html.Div([html.Span("STRONG SELL"), html.Span("NEUTRAL"), html.Span("STRONG BUY")], className="mlab")],
                     className="card")
    if fl:
        b = fl["buy_ratio"] * 100
        flow = html.Div([
            html.H3("Order flow (PROXY)"),
            html.Div([html.Div(f"BUY {b:.0f}%", className="b", style={"width": f"{max(b, 12)}%"}),
                      html.Div(f"SELL {100 - b:.0f}%", className="s", style={"width": f"{max(100 - b, 12)}%"})], className="split"),
            html.Div(f"Source: {fl['source']}. Yeh gold-backed token ka flow hai, asli XAUUSD OTC flow free nahi milta. "
                     "Signal mein iska weight sirf 6% hai.", className="small"),
        ], className="card")
    else:
        flow = html.Div([html.H3("Order flow (PROXY)"), html.Div("Abhi available nahi.", className="small")], className="card")

    tiles = []
    if g:
        gp = res.get("price") or g["last"]
        gname = "Gold (PAXG)" if g.get("src") == "Kraken PAXG" else "Gold futures" if g.get("sym") == "GC=F" else "Gold spot"
        tiles.append(tile(gname, f"{gp:,.2f}", f"{g['pct_1d']:+.2f}% 24h", g["pct_1d"], src=srcline(g)))
    d = mk.get("dxy")
    if d:
        tiles.append(tile("Dollar DXY" if d["src"] != "FRED" else "USD index*", f"{d['last']:.2f}", f"{d['pct_1d']:+.2f}%", d["pct_1d"],
                          0 if abs(d["pct_1d"]) < 0.05 else -d["pct_1d"], srcline(d)))
    for k, label in (("ndx", "US100 · Nasdaq-100"), ("dji", "US30 · Dow Jones")):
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

    left = [hero(res, g, verif, ev), meter, flow]
    right = [c for c in (chart, factors, record_card()) if c is not None]
    root = [top, html.Div([html.Div(left, className="col"), html.Div(right, className="col")], className="cols"),
            html.H3("Market data (original sources)", style={"margin": "18px 4px 10px", "fontSize": "12px", "letterSpacing": "1.4px",
                                                           "color": "#94a3b8", "textTransform": "uppercase"}),
            html.Div(tiles, className="tiles")]
    news, extra = news_items(res, expanded)
    label = "See less" if expanded else f"See more ({extra})"
    return root, news or html.Div("Abhi koi news nahi (48h).", className="small"), label, "btn" if extra else "btn hide", [health_strip(), foot]


@server.route("/status")
def status():
    """Open  https://<your-app>.onrender.com/status  to see what works and the last errors (no secrets shown)."""
    from flask import jsonify
    with LOCK:
        res, upd, ev, verif = STATE["result"], STATE["updated"], STATE["event"], STATE["verif"]
    return jsonify(version=VERSION, updated=str(upd), decision=res["decision"] if res else None,
                   confidence=round(res["confidence"], 1) if res else None,
                   raw_decision=res.get("raw_decision") if res else None,
                   agreement=res.get("agreement") if res else None, price_check=verif, last_event=ev,
                   keys_set={"gemini": ai.enabled(), "twelvedata": bool(data.key("TWELVEDATA_API_KEY")),
                             "finnhub": bool(data.key("FINNHUB_API_KEY"))},
                   health=data.HEALTH, last_errors=data.LAST_ERR)


@app.callback(Output("root", "children"), Output("news-list", "children"), Output("news-toggle", "children"),
              Output("news-toggle", "className"), Output("root2", "children"),
              Input("tick", "n_intervals"), Input("boot", "n_intervals"), Input("news-toggle", "n_clicks"))
def update(_t, _b, clicks):
    try:
        return build(bool((clicks or 0) % 2))
    except Exception as e:  # never show a blank page
        print("build error:", repr(e))
        return [topbar(None), html.Div(f"Display error: {e}", className="card")], [], "See more", "btn hide", [health_strip()]


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 8050)), debug=False)
