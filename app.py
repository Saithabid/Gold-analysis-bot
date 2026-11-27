"""Gold Monitor - single-screen Dash dashboard, auto-refresh every 60s.
Run:  python app.py        (local)
Deploy: gunicorn app:server --workers 1 --threads 4"""
import os
import threading
import time
from datetime import datetime, timedelta, timezone

import plotly.graph_objects as go
from dash import Dash, Input, Output, dcc, html

import data
import signal_engine

PKT = timezone(timedelta(hours=5))
GREEN, RED, GRAY = "#16a34a", "#dc2626", "#6b7280"

STATE = {"market": {}, "fred": {}, "news": [], "flow": None, "result": None, "updated": None}
LOCK = threading.Lock()


def refresh_loop():
    last_news = last_fred = 0.0
    while True:
        try:
            m = data.fetch_market()
            with LOCK:
                STATE["market"] = m
            if time.time() - last_fred > 6 * 3600:
                fr = data.fetch_fred()
                with LOCK:
                    STATE["fred"] = fr
                last_fred = time.time()
            if time.time() - last_news > 300:
                n = data.fetch_news()
                if n:
                    with LOCK:
                        STATE["news"] = n
                last_news = time.time()
            fl = data.fetch_orderflow()
            with LOCK:
                STATE["flow"] = fl
                STATE["result"] = signal_engine.compute(
                    STATE["market"], STATE["fred"], STATE["news"], STATE["flow"])
                STATE["updated"] = datetime.now(PKT)
        except Exception as e:  # never let the loop die
            print("refresh error:", e)
        time.sleep(60)


threading.Thread(target=refresh_loop, daemon=True).start()

app = Dash(__name__, title="Gold Monitor")
server = app.server

CARD = {"background": "#111827", "borderRadius": "12px", "padding": "14px", "border": "1px solid #1f2937"}

app.layout = html.Div(
    style={"background": "#030712", "minHeight": "100vh", "color": "#e5e7eb",
           "fontFamily": "system-ui, Segoe UI, Roboto, sans-serif", "padding": "16px"},
    children=[
        dcc.Interval(id="tick", interval=60_000, n_intervals=0),
        html.Div([html.H2("GOLD MONITOR (XAUUSD)", style={"margin": 0}),
                  html.Div(id="status", style={"color": "#9ca3af", "fontSize": "13px"})],
                 style={"marginBottom": "12px"}),
        html.Div(style={"display": "grid", "gridTemplateColumns": "repeat(auto-fit,minmax(320px,1fr))", "gap": "12px"},
                 children=[
                     html.Div(id="signal", style=CARD),
                     html.Div(dcc.Graph(id="gauge", config={"displayModeBar": False}, style={"height": "230px"}), style=CARD),
                     html.Div(id="flow", style=CARD),
                 ]),
        html.Div(id="cards", style={"display": "grid", "gridTemplateColumns": "repeat(auto-fit,minmax(150px,1fr))",
                                     "gap": "12px", "marginTop": "12px"}),
        html.Div(style={"display": "grid", "gridTemplateColumns": "repeat(auto-fit,minmax(380px,1fr))",
                        "gap": "12px", "marginTop": "12px"},
                 children=[
                     html.Div([html.H4("Gold - last 5 days (15m)", style={"marginTop": 0}),
                               dcc.Graph(id="chart", config={"displayModeBar": False}, style={"height": "280px"})], style=CARD),
                     html.Div([html.H4("Signal factors", style={"marginTop": 0}), html.Div(id="factors")], style=CARD),
                 ]),
        html.Div([html.H4("Live news (US / Gulf-Iran / Russia-Ukraine / Fed)", style={"marginTop": 0}),
                  html.Div(id="news", style={"maxHeight": "420px", "overflowY": "auto"})],
                 style={**CARD, "marginTop": "12px"}),
        html.Div("Yeh tool sirf information/educational maqsad ke liye hai - financial advice nahi. "
                 "Signal 100% sahi nahi hota; hamesha stop-loss use karein.",
                 style={"color": "#6b7280", "fontSize": "12px", "marginTop": "12px", "textAlign": "center"}),
    ],
)


def _card(title, value, sub, color=None):
    return html.Div([
        html.Div(title, style={"color": "#9ca3af", "fontSize": "12px"}),
        html.Div(value, style={"fontSize": "22px", "fontWeight": "700"}),
        html.Div(sub, style={"fontSize": "12px", "color": color or "#9ca3af"}),
    ], style=CARD)


def _pct_color(p):
    return GREEN if p > 0 else RED if p < 0 else GRAY


@app.callback(
    Output("signal", "children"), Output("gauge", "figure"), Output("flow", "children"),
    Output("cards", "children"), Output("chart", "figure"), Output("factors", "children"),
    Output("news", "children"), Output("status", "children"),
    Input("tick", "n_intervals"),
)
def update(_):
    with LOCK:
        st = dict(STATE)
    res = st["result"]
    empty = go.Figure().update_layout(template="plotly_dark", paper_bgcolor="rgba(0,0,0,0)")
    if not res:
        return ("Loading data...", empty, "", [], empty, "", "", "Pehli dafa data load ho raha hai (30-60 sec)...")

    dec = res["decision"]
    color = GREEN if dec == "BUY" else RED if dec == "SELL" else GRAY
    label = {"BUY": "PUMP / BUY", "SELL": "DUMP / SELL"}.get(dec, dec)
    signal = html.Div([
        html.Div("SIGNAL", style={"color": "#9ca3af", "fontSize": "12px"}),
        html.Div(label, style={"fontSize": "40px", "fontWeight": "800", "color": color, "lineHeight": "1.1"}),
        html.Div(f"Confidence: {res['confidence']:.0f}%", style={"fontSize": "22px", "marginTop": "6px"}),
        html.Div(f"Up chance {res['prob_up']:.0f}% / Down chance {100 - res['prob_up']:.0f}%",
                 style={"color": "#9ca3af", "fontSize": "13px"}),
    ], style={"borderLeft": f"8px solid {color}", "paddingLeft": "12px"})

    gauge = go.Figure(go.Indicator(
        mode="gauge+number", value=res["score"] * 100,
        number={"suffix": "", "font": {"size": 34}},
        gauge={"axis": {"range": [-100, 100]}, "bar": {"color": color},
               "steps": [{"range": [-100, -12], "color": "#450a0a"},
                         {"range": [-12, 12], "color": "#1f2937"},
                         {"range": [12, 100], "color": "#052e16"}]},
    )).update_layout(template="plotly_dark", paper_bgcolor="rgba(0,0,0,0)",
                     margin=dict(l=20, r=20, t=20, b=10))

    fl = st["flow"]
    if fl:
        b = fl["buy_ratio"] * 100
        flow = html.Div([
            html.Div("ORDER FLOW (proxy)", style={"color": "#9ca3af", "fontSize": "12px"}),
            html.Div(style={"display": "flex", "height": "26px", "borderRadius": "6px", "overflow": "hidden", "margin": "8px 0"},
                     children=[html.Div(f"Buy {b:.0f}%", style={"width": f"{b}%", "background": GREEN, "paddingLeft": "6px"}),
                               html.Div(f"Sell {100 - b:.0f}%", style={"width": f"{100 - b}%", "background": RED, "paddingLeft": "6px"})]),
            html.Div(f"Source: {fl['source']} (gold-backed token; real XAUUSD OTC flow free mein available nahi)",
                     style={"color": "#6b7280", "fontSize": "11px"}),
        ])
    else:
        flow = html.Div("Order flow abhi available nahi (API blocked/unreachable).", style={"color": "#9ca3af"})

    mk, fr = st["market"], st["fred"]
    cards = []
    for key, title, fmt in [("gold", "GOLD", "{:.1f}"), ("dxy", "DXY", "{:.2f}"), ("us10y", "US 10Y %", "{:.3f}"),
                            ("us5y", "US 5Y %", "{:.3f}"), ("us3m", "US 3M %", "{:.3f}"),
                            ("wti", "WTI Oil", "{:.2f}"), ("brent", "Brent Oil", "{:.2f}")]:
        d = mk.get(key)
        cards.append(_card(title, fmt.format(d["last"]), f"{d['pct_1d']:+.2f}% 24h", _pct_color(d["pct_1d"])) if d
                     else _card(title, "n/a", ""))
    if fr.get("fedfunds"):
        cards.append(_card("Fed Funds Rate", f"{fr['fedfunds']['last']:.2f}%", "FRED (daily)"))
    if fr.get("real10"):
        cards.append(_card("10Y Real Yield", f"{fr['real10']['last']:.2f}%", f"{fr['real10']['chg5']*100:+.0f} bp 5d",
                           _pct_color(-fr['real10']['chg5'])))

    chart = empty
    g = mk.get("gold")
    if g:
        chart = go.Figure(go.Scatter(x=g["series"].index, y=g["series"].values, mode="lines",
                                     line=dict(color="#facc15", width=2))).update_layout(
            template="plotly_dark", paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)",
            margin=dict(l=40, r=10, t=10, b=30))

    rows = []
    for x in res["factors"]:
        v = x["value"]
        c = GREEN if v > 0.05 else RED if v < -0.05 else GRAY
        w = abs(v) * 50
        bar = html.Div(style={"position": "relative", "height": "8px", "background": "#1f2937", "borderRadius": "4px"},
                       children=[html.Div(style={"position": "absolute", "height": "8px", "background": c, "borderRadius": "4px",
                                                 "left": f"{50 if v >= 0 else 50 - w}%", "width": f"{w}%"})])
        rows.append(html.Div([
            html.Div([html.Span(x["name"], style={"fontWeight": "600"}),
                      html.Span(f"  w={x['weight']:.2f}  {v:+.2f}", style={"color": c, "fontSize": "12px"})]),
            bar, html.Div(x["note"], style={"color": "#9ca3af", "fontSize": "11px", "marginBottom": "8px"}),
        ]))

    news = []
    for n in res["news"][:60]:
        s = n["score"]
        dot = GREEN if s > 0.1 else RED if s < -0.1 else GRAY
        ts = datetime.fromtimestamp(n["ts"], PKT).strftime("%d %b %H:%M") if n.get("ts") else ""
        news.append(html.Div([
            html.Span("● ", style={"color": dot}),
            html.Span(f"[{n['cat']}] ", style={"color": "#9ca3af", "fontSize": "12px"}),
            html.A(n["title"], href=n["link"], target="_blank", style={"color": "#e5e7eb", "textDecoration": "none"}),
            html.Span(f"  {ts}  {s:+.2f}", style={"color": "#6b7280", "fontSize": "11px"}),
        ], style={"padding": "5px 0", "borderBottom": "1px solid #1f2937"}))

    updated = st["updated"].strftime("%d %b %Y %H:%M:%S PKT") if st["updated"] else "-"
    return signal, gauge, flow, cards, chart, rows, news, f"Last update: {updated} (har 60 sec auto-refresh)"


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 8050)), debug=False)
