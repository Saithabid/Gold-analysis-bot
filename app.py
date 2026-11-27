"""Gold Pulse - single-screen XAUUSD monitor (Dash). Mobile-first, auto-refresh every 60s.
Run:    python app.py
Deploy: gunicorn app:server --workers 1 --threads 4 --timeout 120"""
import os
import threading
import time
from datetime import datetime, timedelta, timezone

import plotly.graph_objects as go
from dash import Dash, Input, Output, dcc, html

import ai
import data
import signal_engine
import tracker

VERSION = "v3"
PKT = timezone(timedelta(hours=5))
STATE = {"market": {}, "fred": {}, "news": [], "flow": None, "ai": None, "result": None, "updated": None}
LOCK = threading.Lock()


# ------------------------------------------------------------ background worker
def _publish():
    try:
        with LOCK:
            res = signal_engine.compute(STATE["market"], STATE["fred"], STATE["news"], STATE["flow"])
            res = ai.combine(res, STATE["ai"])
            STATE["result"] = res
            STATE["updated"] = datetime.now(PKT)
            gold = STATE["market"].get("gold")
        tracker.update(res, gold)  # file IO outside the lock
    except Exception as e:
        print("publish error:", e)


def _safe(fn):
    try:
        return fn()
    except Exception as e:
        print(fn.__name__, "error:", e)
        return None


def refresh_loop():
    nxt = {"fred": 0.0, "news": 0.0, "ai": 0.0}
    while True:
        t0 = time.time()

        m = _safe(data.fetch_market)
        if m and any(m.values()):
            with LOCK:
                for k, v in m.items():
                    if v:
                        STATE["market"][k] = v
            _publish()                      # show prices + signal as soon as they exist

        fl = _safe(data.fetch_orderflow)
        with LOCK:
            STATE["flow"] = fl
        _publish()

        if time.time() >= nxt["news"]:
            n = _safe(data.fetch_news)
            if n:
                with LOCK:
                    STATE["news"] = n
                nxt["news"] = time.time() + 300
            else:
                nxt["news"] = time.time() + 90
            _publish()

        if time.time() >= nxt["fred"]:
            fr = _safe(data.fetch_fred)
            if fr and any(fr.values()):
                with LOCK:
                    STATE["fred"] = fr
                nxt["fred"] = time.time() + 6 * 3600
            else:
                nxt["fred"] = time.time() + 300
            _publish()

        if ai.enabled() and time.time() >= nxt["ai"] and STATE["news"]:
            with LOCK:
                snap = (dict(STATE["market"]), dict(STATE["fred"]), list(STATE["news"]), STATE["flow"])
            a = _safe(lambda: ai.ask(*snap))
            if a:
                with LOCK:
                    STATE["ai"] = a
                nxt["ai"] = time.time() + 300
            else:
                nxt["ai"] = time.time() + 120
            _publish()

        time.sleep(max(10, 60 - (time.time() - t0)))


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
.card{background:var(--card);border:1px solid var(--bd);border-radius:18px;padding:16px;min-width:0}
.card h3{margin:0 0 12px;font-size:12px;letter-spacing:1.4px;text-transform:uppercase;color:var(--mut);font-weight:700}
.hero{border-radius:22px;padding:22px 20px;color:#fff;position:relative;overflow:hidden;min-width:0}
.hero.buy{background:linear-gradient(135deg,#047857 0%,#16a34a 55%,#4ade80 135%);box-shadow:0 14px 44px rgba(34,197,94,.35)}
.hero.sell{background:linear-gradient(135deg,#991b1b 0%,#dc2626 55%,#f87171 135%);box-shadow:0 14px 44px rgba(239,68,68,.35)}
.hero.neutral{background:linear-gradient(135deg,#b45309 0%,#f59e0b 70%,#fcd34d 140%);box-shadow:0 14px 44px rgba(245,158,11,.30)}
.hero.nodata{background:linear-gradient(135deg,#1e293b,#334155)}
.hero-tag{font-size:12px;font-weight:700;letter-spacing:2px;opacity:.9}
.hero-big{font-size:clamp(52px,17vw,96px);font-weight:800;line-height:1.02;margin:6px 0 2px;letter-spacing:1px}
.hero-sub{font-size:15px;opacity:.95;margin-bottom:16px}
.hero-row{display:flex;gap:10px}
.hero-box{flex:1;background:rgba(255,255,255,.16);border-radius:14px;padding:10px 8px;text-align:center;min-width:0}
.hero-num{font-size:clamp(22px,7vw,34px);font-weight:800}
.hero-lbl{font-size:10px;letter-spacing:1.2px;opacity:.9;font-weight:700}
.hero-bar{height:10px;background:rgba(255,255,255,.25);border-radius:99px;margin:14px 0 4px;overflow:hidden}
.hero-bar>div{height:100%;background:#fff;border-radius:99px}
.chips{display:flex;flex-wrap:wrap;gap:6px;margin-top:10px}
.chip{font-size:12px;font-weight:600;padding:4px 10px;border-radius:99px;background:rgba(255,255,255,.18)}
.price{display:flex;align-items:baseline;gap:10px;flex-wrap:wrap}
.price .v{font-size:34px;font-weight:800}
.meter{position:relative;height:14px;border-radius:99px;background:linear-gradient(90deg,#ef4444,#f59e0b 50%,#22c55e);margin:10px 4px 6px}
.meter>i{position:absolute;top:-5px;width:6px;height:24px;border-radius:4px;background:#fff;box-shadow:0 0 0 3px rgba(0,0,0,.35);transform:translateX(-50%)}
.mlab{display:flex;justify-content:space-between;font-size:11px;font-weight:700;color:var(--mut)}
.split{display:flex;height:38px;border-radius:12px;overflow:hidden;font-weight:800;font-size:14px;color:#fff}
.split>div{display:flex;align-items:center;padding:0 10px;white-space:nowrap;overflow:hidden}
.split .b{background:linear-gradient(90deg,#16a34a,#22c55e)}
.split .s{background:linear-gradient(90deg,#ef4444,#dc2626);justify-content:flex-end}
.small{font-size:11px;color:var(--mut);margin-top:8px}
.tiles{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:10px}
@media(min-width:560px){.tiles{grid-template-columns:repeat(3,minmax(0,1fr))}}
.tile{background:var(--card);border:1px solid var(--bd);border-radius:16px;padding:12px;min-width:0}
.t-name{font-size:11px;font-weight:700;letter-spacing:1px;color:var(--mut);text-transform:uppercase}
.t-val{font-size:22px;font-weight:800;margin:2px 0 6px}
.pill{display:inline-block;font-size:12px;font-weight:700;padding:2px 8px;border-radius:99px}
.up{background:rgba(34,197,94,.16);color:#4ade80}
.down{background:rgba(239,68,68,.16);color:#f87171}
.flat{background:rgba(148,163,184,.16);color:#cbd5e1}
.imp{font-size:11px;font-weight:700;margin-top:6px}
.imp.up{background:none}.imp.down{background:none}.imp.flat{background:none}
.frow{margin-bottom:12px}
.fhead{display:flex;justify-content:space-between;gap:8px;font-size:14px;font-weight:700}
.fhead span:last-child{font-size:12px}
.ftrack{position:relative;height:9px;border-radius:99px;background:rgba(255,255,255,.08);margin:6px 0 3px}
.ftrack>div{position:absolute;top:0;height:9px;border-radius:99px}
.ftrack:after{content:"";position:absolute;left:50%;top:-2px;width:1px;height:13px;background:rgba(255,255,255,.35)}
.fnote{font-size:11px;color:var(--mut)}
.nitem{padding:11px 0;border-bottom:1px solid rgba(255,255,255,.07)}
.nitem:last-child{border-bottom:none}
.nmeta{display:flex;flex-wrap:wrap;gap:6px;align-items:center;margin-bottom:5px;font-size:11px;color:var(--mut)}
.ncat{font-weight:700;padding:2px 8px;border-radius:99px;border:1px solid}
.nitem a{color:#e8ecf8;text-decoration:none;font-size:14px;line-height:1.35;font-weight:500}
.news-box{max-height:520px;overflow-y:auto}
.health{display:flex;flex-wrap:wrap;gap:8px;margin-top:14px}
.hchip{font-size:11px;font-weight:600;padding:5px 10px;border-radius:99px;background:var(--card);border:1px solid var(--bd);color:var(--mut)}
.hchip b{display:inline-block;width:8px;height:8px;border-radius:50%;margin-right:6px;background:var(--am)}
.hchip.ok b{background:var(--up)}.hchip.fail b{background:var(--dn)}
.ainote{margin-top:12px;font-size:12px;font-weight:600;line-height:1.4;background:rgba(0,0,0,.22);border-radius:12px;padding:9px 12px}
.rec{display:flex;flex-wrap:wrap;gap:8px;margin-bottom:10px}
.rbox{flex:1;min-width:84px;background:rgba(255,255,255,.06);border-radius:12px;padding:8px;text-align:center}
.rbox b{display:block;font-size:20px}.rbox span{font-size:10px;color:var(--mut);font-weight:700;letter-spacing:1px}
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
    dcc.Interval(id="tick", interval=60_000, n_intervals=0),
    dcc.Interval(id="boot", interval=3_000, n_intervals=0, max_intervals=25),  # fast refresh while first data arrives
    html.Div(id="root", className="wrap"),
])

# ------------------------------------------------------------------- helpers
CAT_COLORS = {"Gold": "#f5b301", "Fed/Macro": "#38bdf8", "Iran/Gulf": "#fb923c",
              "Russia/Ukraine": "#a78bfa", "USA Politics": "#2dd4bf"}
HEALTH_LABELS = [("market", "Prices"), ("fred", "Fed/Yields"), ("news", "News"), ("flow", "Order flow"), ("ai", "AI")]


def _cls(v, eps=0.005):
    return "up" if v > eps else "down" if v < -eps else "flat"


def _arrow(v, eps=0.005):
    return "▲" if v > eps else "▼" if v < -eps else "■"


def tile(name, value, chg_text=None, chg=0.0, impact=None):
    kids = [html.Div(name, className="t-name"), html.Div(value, className="t-val")]
    if chg_text is not None:
        kids.append(html.Span(f"{_arrow(chg)} {chg_text}", className=f"pill {_cls(chg)}"))
    if impact is not None:
        label = "Gold ▲ bullish" if impact > 0 else "Gold ▼ bearish" if impact < 0 else "Gold ■ neutral"
        kids.append(html.Div(label, className=f"imp {_cls(impact, 0)}"))
    return html.Div(kids, className="tile")


def health_strip():
    chips = []
    for key, label in HEALTH_LABELS:
        h = data.HEALTH.get(key, {"ok": None, "detail": "waiting"})
        cls = "ok" if h["ok"] else "fail" if h["ok"] is False else ""
        chips.append(html.Span([html.B(), f"{label}: {h['detail']}"], className=f"hchip {cls}"))
    return html.Div(chips, className="health")


def topbar(updated):
    live = updated is not None
    return html.Div([
        html.Div(["◆ GOLD PULSE", html.Small(f"XAUUSD LIVE MONITOR · {VERSION}")], className="brand"),
        html.Div([html.Span(className="dot" if live else "dot wait"),
                  html.Span(f"Updated {updated.strftime('%H:%M:%S')} PKT" if live else "Connecting...")],
                 className="live"),
    ], className="top")


def ago(ts):
    if not ts:
        return ""
    m = int((time.time() - ts) / 60)
    return f"{m}m ago" if m < 60 else f"{m // 60}h ago" if m < 1440 else f"{m // 1440}d ago"


def gold_chart(g):
    s = g["series"]
    try:
        x = s.index.tz_convert("Asia/Karachi")
    except Exception:
        x = s.index
    lo, hi = float(s.min()), float(s.max())
    pad = (hi - lo) * 0.08 or 1
    fig = go.Figure(go.Scatter(x=x, y=s.values, mode="lines", line=dict(color="#f5b301", width=2.2),
                               fill="tozeroy", fillcolor="rgba(245,179,1,0.12)"))
    fig.update_layout(
        template="plotly_dark", paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)",
        margin=dict(l=44, r=8, t=8, b=28), hovermode="x unified", showlegend=False,
        yaxis=dict(range=[lo - pad, hi + pad], gridcolor="rgba(255,255,255,.06)"),
        xaxis=dict(gridcolor="rgba(255,255,255,.04)"), font=dict(color="#94a3b8", size=11))
    return fig


# --------------------------------------------------------------------- build
def hero(res):
    if not res or res["decision"] == "NO DATA":
        msg = "Data load ho raha hai..." if not res else "Abhi data nahi mil raha"
        return html.Div([
            html.Div("GOLD (XAUUSD) SIGNAL", className="hero-tag"),
            html.Div("WAIT", className="hero-big"),
            html.Div(msg + " Neeche status dekhein.", className="hero-sub"),
        ], className="hero nodata")
    dec, conf, up = res["decision"], res["confidence"], res["prob_up"]
    cfg = {
        "BUY": ("buy", "▲ BUY", "PUMP signal: gold upar jane ke chances zyada"),
        "SELL": ("sell", "▼ SELL", "DUMP signal: gold neeche jane ke chances zyada"),
        "NEUTRAL": ("neutral", "● WAIT", "Direction saaf nahi, abhi wait karein"),
    }[dec]
    if res.get("agreement") == "conflict":
        cfg = (cfg[0], cfg[1], "AI aur engine mein ikhtilaf hai, abhi wait karein")
    chips = [html.Span(f"{'▲' if r['bull'] else '▼'} {r['text']}", className="chip") for r in res["reasons"]]
    return html.Div([
        html.Div("GOLD (XAUUSD) SIGNAL", className="hero-tag"),
        html.Div(cfg[1], className="hero-big"),
        html.Div(cfg[2], className="hero-sub"),
        html.Div([
            html.Div([html.Div(f"{conf:.0f}%", className="hero-num"), html.Div("CONFIDENCE", className="hero-lbl")], className="hero-box"),
            html.Div([html.Div(f"{up:.0f}%", className="hero-num"), html.Div("UP CHANCE", className="hero-lbl")], className="hero-box"),
            html.Div([html.Div(f"{100 - up:.0f}%", className="hero-num"), html.Div("DOWN CHANCE", className="hero-lbl")], className="hero-box"),
        ], className="hero-row"),
        html.Div(html.Div(style={"width": f"{max(2, min(100, conf))}%"}), className="hero-bar"),
        html.Div(chips, className="chips"),
        html.Div(res.get("ai_note", ""), className="ainote"),
    ], className=f"hero {cfg[0]}")


def record_card():
    s = tracker.stats()
    boxes = []
    for h, (hit, n) in s["hz"].items():
        boxes.append(html.Div([html.B(f"{hit / n * 100:.0f}%" if n else "-"), html.Span(f"{h} sahi ({hit}/{n})")], className="rbox"))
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


def build():
    with LOCK:
        st = dict(STATE)
    res, mk, fr, fl = st["result"], st["market"], st["fred"], st["flow"]
    top = topbar(st["updated"])

    if not res or res["decision"] == "NO DATA":
        return [top, hero(res), health_strip()]

    # sentiment meter + gold price
    pos = max(3, min(97, (res["score"] + 1) / 2 * 100))
    g = mk.get("gold")
    price = html.Div([html.Span(f"{g['last']:,.2f}", className="v"),
                      html.Span(f"{_arrow(g['pct_1d'])} {g['pct_1d']:+.2f}% (24h)", className=f"pill {_cls(g['pct_1d'])}")],
                     className="price") if g else html.Div("Gold price n/a", className="small")
    meter = html.Div([
        html.H3("Gold price & market bias"), price,
        html.Div(html.I(style={"left": f"{pos}%"}), className="meter"),
        html.Div([html.Span("STRONG SELL"), html.Span("NEUTRAL"), html.Span("STRONG BUY")], className="mlab"),
    ], className="card")

    # order flow
    if fl:
        b = fl["buy_ratio"] * 100
        flow = html.Div([
            html.H3("Order flow (buy vs sell)"),
            html.Div([html.Div(f"BUY {b:.0f}%", className="b", style={"width": f"{max(b, 12)}%"}),
                      html.Div(f"SELL {100 - b:.0f}%", className="s", style={"width": f"{max(100 - b, 12)}%"})], className="split"),
            html.Div(f"Source: {fl['source']} (gold-backed token = proxy; asli XAUUSD OTC flow free nahi milta)", className="small"),
        ], className="card")
    else:
        flow = html.Div([html.H3("Order flow (buy vs sell)"),
                         html.Div("Abhi available nahi (API unreachable).", className="small")], className="card")

    # tiles
    tiles = []
    if g:
        tiles.append(tile("Gold" if g.get("src") != "Kraken PAXG" else "Gold (PAXG)", f"{g['last']:,.1f}",
                          f"{g['pct_1d']:+.2f}%", g["pct_1d"]))
    d = mk.get("dxy")
    if d:
        tiles.append(tile("Dollar DXY" if d.get("src") != "FRED" else "USD index*", f"{d['last']:.2f}", f"{d['pct_1d']:+.2f}%", d["pct_1d"],
                          0 if abs(d["pct_1d"]) < 0.05 else -d["pct_1d"]))
    for key, label in (("us10y", "US 10Y"), ("us5y", "US 5Y"), ("us3m", "US 3M")):
        y = mk.get(key)
        if y:
            tiles.append(tile(label + " yield", f"{y['last']:.3f}%", f"{y['chg_1d'] * 100:+.1f} bp", y["chg_1d"],
                              0 if abs(y["chg_1d"]) < 0.01 else -y["chg_1d"]))
    if fr.get("real10"):
        r = fr["real10"]
        tiles.append(tile("10Y real yield", f"{r['last']:.2f}%", f"{r['chg5'] * 100:+.0f} bp 5d", r["chg5"],
                          0 if abs(r["chg5"]) < 0.02 else -r["chg5"]))
    if fr.get("fedfunds"):
        tiles.append(tile("Fed funds rate", f"{fr['fedfunds']['last']:.2f}%"))
    for key, label in (("wti", "WTI crude"), ("brent", "Brent crude")):
        o = mk.get(key)
        if o:
            tiles.append(tile(label, f"{o['last']:.2f}", f"{o['pct_1d']:+.2f}%", o["pct_1d"]))

    # chart
    chart = html.Div([
        html.H3("Gold trend"),
        dcc.Graph(figure=gold_chart(g), config={"displayModeBar": False, "responsive": True},
                  style={"height": "260px"}),
    ], className="card") if g else None

    # factors
    rows = []
    for x in res["factors"]:
        v = x["value"]
        c = "#22c55e" if v > 0.05 else "#ef4444" if v < -0.05 else "#64748b"
        w = abs(v) * 50
        rows.append(html.Div([
            html.Div([html.Span(x["name"]),
                      html.Span(f"{'BULLISH' if v > 0.05 else 'BEARISH' if v < -0.05 else 'NEUTRAL'}  {v:+.2f}",
                                style={"color": c})], className="fhead"),
            html.Div(html.Div(style={"background": c, "left": f"{50 if v >= 0 else 50 - w}%", "width": f"{w}%"}),
                     className="ftrack"),
            html.Div(f"{x['note']}  (weight {x['weight']:.0%})", className="fnote"),
        ], className="frow"))
    factors = html.Div([html.H3("Why this signal"), *rows], className="card")

    # news
    items = []
    for n in res["news"][:50]:
        s = n["score"]
        lab, cls = ("Bullish", "up") if s > 0.1 else ("Bearish", "down") if s < -0.1 else ("Neutral", "flat")
        col = CAT_COLORS.get(n["cat"], "#94a3b8")
        items.append(html.Div([
            html.Div([html.Span(n["cat"], className="ncat",
                                style={"color": col, "borderColor": col + "66", "background": col + "1a"}),
                      html.Span(f"{lab} {s:+.1f}", className=f"pill {cls}"),
                      html.Span(ago(n.get("ts")))], className="nmeta"),
            html.A(n["title"], href=n["link"], target="_blank", rel="noopener"),
        ], className="nitem"))
    news = html.Div([html.H3("Live news: US / Gulf-Iran / Russia-Ukraine / Fed"),
                     html.Div(items or html.Div("News abhi load nahi hui.", className="small"), className="news-box")],
                    className="card")

    left = [hero(res), meter, flow, html.Div(tiles, className="tiles")]
    right = [c for c in (chart, factors, record_card()) if c is not None]
    foot = html.Div("Sirf information/educational maqsad ke liye, financial advice nahi. Signal 100% sahi nahi hota. "
                    "Hamesha stop-loss use karein.", className="foot")
    return [top, html.Div([html.Div(left, className="col"), html.Div(right, className="col")], className="cols"),
            html.Div(news, style={"marginTop": "14px"}), health_strip(), foot]


@server.route("/status")
def status():
    """Open  https://<your-app>.onrender.com/status  to see what works and the last errors."""
    from flask import jsonify
    with LOCK:
        res, upd = STATE["result"], STATE["updated"]
    return jsonify(version=VERSION, updated=str(upd), decision=res["decision"] if res else None,
                   confidence=round(res["confidence"], 1) if res else None,
                   agreement=res.get("agreement") if res else None,
                   gemini_key_set=ai.enabled(), health=data.HEALTH, last_errors=data.LAST_ERR)


@app.callback(Output("root", "children"), Input("tick", "n_intervals"), Input("boot", "n_intervals"))
def update(_tick, _boot):
    try:
        return build()
    except Exception as e:  # never show a blank page
        print("build error:", repr(e))
        return [topbar(None), html.Div(f"Display error: {e}", className="card"), health_strip()]


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 8050)), debug=False)
