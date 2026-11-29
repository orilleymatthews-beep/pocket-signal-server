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
    pair: str = "EUR/GBP"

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

async def fetch_from_twelvedata(symbol: str):
    if not TWELVEDATA_API_KEY or "PASTE_" in TWELVEDATA_API_KEY:
        return None
    url = "https://twelvedata.com"
    params = {
        "symbol": symbol,
        "interval": "1min",
        "outputsize": 30,
        "apikey": TWELVEDATA_API_KEY,
    }
    async with httpx.AsyncClient(timeout=8.0) as client:
        resp = await client.get(url, params=params, headers={"User-Agent": "Mozilla/5.0"})
        if resp.status_code == 200 and resp.text.strip().startswith("{"):
            data = resp.json()
            if "values" in data:
                candles = list(reversed(data["values"]))
                return np.array([float(c["close"]) for c in candles])
    return None

async def fetch_from_yahoo(symbol: str):
    yahoo_sym = symbol.replace("/", "") + "=X"
    url = f"https://yahoo.com{yahoo_sym}"
    params = {"interval": "1m", "range": "1d"}
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
        "Accept": "application/json",
    }
    async with httpx.AsyncClient(timeout=8.0) as client:
        resp = await client.get(url, params=params, headers=headers)
        data = resp.json()
        result = data["chart"]["result"]
        raw_closes = result["indicators"]["quote"]["close"]
        closes = [float(c) for c in raw_closes if c is not None]
        if len(closes) >= 20:
            return np.array(closes[-30:])
    return None

@app.get("/")
def health():
    return {"status": "online"}

@app.post("/signal")
async def get_signal(req: SignalRequest):
    symbol = normalize_pair(req.pair)
    closes = None
    source = "TwelveData"

    try:
        closes = await fetch_from_twelvedata(symbol)
    except Exception:
        closes = None

    if closes is None or len(closes) < 20:
        try:
            closes = await fetch_from_yahoo(symbol)
            source = "LiveForex"
        except Exception as e:
            return {"status": "error", "message": f"Both feeds failed: {str(e)}"}

    if closes is None or len(closes) < 20:
        return {"status": "error", "message": f"Not enough live candles for {symbol} right now."}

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
        "last_price": round(float(closes[-1]), 5),
        "rsi": round(rsi, 1),
        "source": source,
    }
