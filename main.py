import httpx
import numpy as np
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

app = FastAPI()

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

TWELVEDATA_API_KEY = "695f4449d0f74166ac41339c13898e42".strip()

class SignalRequest(BaseModel):
    ssid: str = ""
    pair: str = "EUR/USD"

def normalize_pair(raw: str) -> str:
    clean = raw.upper().replace("_OTC", "").replace(" OTC", "").strip()
    if "/" not in clean and len(clean) == 6:
        return f"{clean[:3]}/{clean[3:]}"
    return clean

def compute_rsi(closes: np.ndarray, period: int = 14) -> float:
    deltas = np.diff(closes)
    gains = np.where(deltas > 0, deltas, 0.0)
    losses = np.where(deltas < 0, -deltas, 0.0)
    avg_gain = np.mean(gains[-period:])
    avg_loss = np.mean(losses[-period:]) + 1e-9
    rs = avg_gain / avg_loss
    return float(100.0 - (100.0 / (1.0 + rs)))

@app.get("/")
def health():
    return {"status": "online"}

@app.post("/signal")
async def get_signal(req: SignalRequest):
    if not TWELVEDATA_API_KEY or "PASTE_" in TWELVEDATA_API_KEY:
        return {"status": "error", "message": "API key missing in main.py"}

    symbol = normalize_pair(req.pair)
    url = "https://twelvedata.com"
    params = {
        "symbol": symbol,
        "interval": "1min",
        "outputsize": 30,
        "apikey": TWELVEDATA_API_KEY,
    }
    headers = {
        "User-Agent": "Mozilla/5.0",
        "Accept": "application/json",
    }

    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.get(url, params=params, headers=headers)
            if not resp.text.strip():
                return {"status": "error", "message": f"Empty response (HTTP {resp.status_code})"}
            data = resp.json()
    except Exception as e:
        return {"status": "error", "message": f"Feed error: {str(e)}"}

    if "values" not in data:
        msg = data.get("message", str(data)[:120])
        return {"status": "error", "message": msg}

    candles = list(reversed(data["values"]))
    closes = np.array([float(c["close"]) for c in candles])

    ema_fast = float(np.mean(closes[-5:]))
    ema_slow = float(np.mean(closes[-20:]))
    rsi = compute_rsi(closes, 14)

    bullish_points = (1 if ema_fast > ema_slow else 0) + (1 if 45 < rsi < 68 else 0)
    direction = "BUY (CALL)" if bullish_points >= 1 and ema_fast >= ema_slow else "SELL (PUT)"

    spread = abs(ema_fast - ema_slow) / (np.std(closes) + 1e-7)
    confidence = min(92, max(73, int(75 + spread * 12)))

    return {
        "status": "success",
        "pair": symbol,
        "signal": direction,
        "confidence": f"{confidence}%",
        "last_price": float(closes[-1]),
        "rsi": round(rsi, 1),
    }
