"""Trade monitor: watches every ACTIVE signal (main dashboard signal + open planet trades) and says whether the price is only
pulling back (hold) or the idea is breaking (reversal: exit / cut). Rules are simple and visible, not a prediction:

adverse = how far price is against the entry, in units of the trade's risk (R).
  adverse <= 0.25R           -> OK        hold
  0.25R < adverse < 1R       -> count the evidence that this is more than a pullback:
        1. setup broken     (planet trades) price closed beyond the planetary line that created the signal
        2. momentum         last 10 min against the trade (>= 0.2R) AND last 30 min against it (>= 0.5R)
        3. engine flipped   the dashboard's main signal now points the other way
        4. price action     gold's own multi-horizon move is strongly against the trade (>= 0.45)
     0 evidence  -> PULLBACK  hold,  1 -> CAUTION  hold but no adding / tighten,  2+ -> REVERSAL  exit or cut
  adverse >= 1R              -> SL zone   exit
  profit >= TP1              -> TARGET    book profit (half), stop to entry
  after TP1, price back at entry -> BREAKEVEN exit at entry
Pips: 1 pip of gold = $0.10."""
import pandas as pd

PIP = 0.10


def ref_risk(series, price):
    """Reference 'risk' for the main signal (it has no stop): 1.5 x the typical 15-minute move of the last 6 hours, at least $4."""
    try:
        s = series.iloc[-360:]
        d = s.resample("15min").last().dropna().diff().abs().dropna()
        v = 1.5 * float(d.median()) if len(d) >= 6 else 0.0
    except Exception:
        v = 0.0
    return max(v, 4.0, price * 0.0008)


def assess(trade, price, closes=None, pa=0.0, engine_dec=None):
    """trade: {name, side 'BUY'|'SELL', entry, risk, tp1 (optional), level (optional, planet line), atr (optional), tp1_hit (bool)}.
    closes: recent 1-minute closes (pandas Series) or None. pa: gold price-action score -1..+1. engine_dec: current main signal."""
    sgn = 1 if trade["side"] == "BUY" else -1
    risk = max(float(trade["risk"]), 0.01)
    move = (price - trade["entry"]) * sgn                  # > 0 in profit
    adverse = max(0.0, -move) / risk
    out = {"name": trade["name"], "side": trade["side"], "entry": trade["entry"], "price": price, "move": move,
           "pips": move / PIP, "adverse_r": adverse, "evidence": [], "state": "OK", "advice": "HOLD", "text": ""}
    tp1 = trade.get("tp1")
    if tp1 is not None and (price - tp1) * sgn >= 0:
        out.update(state="TARGET", advice="BOOK", text="TP1 tak pohanch gaya: aadha profit book karein aur SL entry par le aayen.")
        return out
    if trade.get("tp1_hit") and move <= 0:
        out.update(state="BREAKEVEN", advice="EXIT", text="TP1 ke baad price entry par wapas aa gaya: entry par band karein (naqsan nahi).")
        return out
    if adverse <= 0.25:
        out["text"] = "Theek chal raha hai." if move >= 0 else "Chhota sa pullback, normal hai. Hold."
        return out
    if adverse >= 1.0:
        out.update(state="SLZONE", advice="EXIT", text="Price SL tak aa gaya hai: plan ke mutabiq band karein, wait/average mat karein.")
        return out
    ev = []
    lvl, atr = trade.get("level"), trade.get("atr")
    if lvl is not None and atr and (price - lvl) * sgn < -0.3 * atr:
        ev.append("Jis planet line se signal bana tha, price uske doosri taraf band ho gaya (setup toot gaya)")
    if closes is not None and len(closes) >= 31:
        m10 = (float(closes.iloc[-1]) - float(closes.iloc[-11])) * sgn
        m30 = (float(closes.iloc[-1]) - float(closes.iloc[-31])) * sgn
        if m10 <= -0.2 * risk and m30 <= -0.5 * risk:
            ev.append("Pichle 10 aur 30 min dono signal ke khilaf (momentum tez ho raha hai)")
    if engine_dec in ("BUY", "SELL") and engine_dec != trade["side"]:
        ev.append(f"Dashboard ka main signal ab {engine_dec} hai")
    if pa * sgn <= -0.45:
        ev.append("Gold ki apni chaal (5 min se 24 ghante) mazbooti se khilaf hai")
    out["evidence"] = ev
    if len(ev) >= 2:
        out.update(state="REVERSAL", advice="EXIT", text="Sirf pullback nahi lag raha, ulat-palat (reversal) ke asaar: nuqsan barhne se pehle nikalne ya aadha kam karne par ghaur karein.")
    elif len(ev) == 1:
        out.update(state="CAUTION", advice="HOLD", text="Pullback hai magar ek khatre ka nishan: hold, lekin average/lot barhana mat, SL par nazar rakhein.")
    else:
        out.update(state="PULLBACK", advice="HOLD", text="Temporary pullback lag raha hai (koi ulat-palat ka saboot nahi): hold, SL par bharosa.")
    return out
