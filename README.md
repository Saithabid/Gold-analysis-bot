# Gold Monitor (XAUUSD) - free dashboard

## Local chalane ka tareeqa
```
cd gold-dashboard
pip install -r requirements.txt
python app.py
```
Browser mein kholein: http://localhost:8050

## Free deploy (Render)
1. Folder GitHub repo mein push karein.
2. Render -> New Web Service -> repo select karein (render.yaml khud settings utha lega).
3. Render free plan 15 min inactivity ke baad sleep ho jata hai. 24/7 rakhne ke liye
   free UptimeRobot se har 5 min URL ping karwa dein.

## Data sources (sab free, koi API key nahi)
| Cheez | Source |
|---|---|
| Gold, DXY, US yields, Oil | Yahoo Finance (yfinance) |
| Fed funds rate, real yield | FRED CSV |
| Geopolitical + macro news | Google News RSS |
| Order flow (proxy) | Binance PAXG/USDT (fallback OKX XAUT/USDT) |

## Signal kaise banta hai
Har factor -1..+1 score deta hai, weights ke saath mil kar final score banta hai:
DXY 20%, News 25%, US10Y 15%, Gold momentum 13%, Order flow 12%, Real yield 10%, Oil 5%.
Score >= +0.12 = BUY (green), <= -0.12 = SELL (red), warna NEUTRAL.
Confidence agreement-adjusted hota hai: factors aapas mein ikhtilaf karein to confidence kam.

## Limitations
- Yahoo data ~15 min delayed ho sakta hai; yeh scalping ke liye nahi, bias/trend ke liye hai.
- Order flow asal XAUUSD ka nahi, gold-backed token ka proxy hai (OTC market ka free real flow nahi milta).
- Confidence statistical guarantee nahi, weighted-score ka estimate hai. Backtest ke baghair real paisa na lagayein.
