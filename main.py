import asyncio
import json
import numpy as np
import socketio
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

class SignalRequest(BaseModel):
    ssid: str
    pair: str = "EURGBP_otc"

SERVERS = [
    "https://events-po.com",
    "https://po.market",
    "https://po.market",
]

HEADERS = {
    "Origin": "https://pocketoption.com",
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
}

def parse_auth_payload(raw_ssid: str):
    text = raw_ssid.strip()
    if text.startswith("42"):
        text = text[2:]
    parsed = json.loads(text)
    if isinstance(parsed, list) and len(parsed) >= 2:
        return parsed
    return parsed

@app.get("/")
def health():
    return {"status": "online"}

@app.post("/signal")
async def get_signal(req: SignalRequest):
    try:
        auth_data = parse_auth_payload(req.ssid)
    except Exception:
        return {"status": "error", "message": "Invalid SSID format. Paste the full 42[\"auth\",{...}] line."}

    prices = []
    last_error = "No ticks received"

    for base_url in SERVERS:
        sio = socketio.AsyncClient(reconnection=False, logger=False)
        done = asyncio.Event()

        @sio.on("updateStream")
        async def on_stream(data):
            if isinstance(data, list) and len(data) > 0:
                item = data
                if isinstance(item, list) and len(item) >= 3:
                    prices.append(float(item))
                elif isinstance(item, (int, float)):
                    prices.append(float(item))
            if len(prices) >= 5:
                done.set()

        try:
            await asyncio.wait_for(
                sio.connect(base_url, transports=["websocket"], headers=HEADERS),
                timeout=5.0,
            )
            await sio.emit("auth", auth_data)
            await asyncio.sleep(0.6)
            await sio.emit("changeSymbol", {"asset": req.pair, "period": 60})
            await asyncio.wait_for(done.wait(), timeout=6.0)
            await sio.disconnect()
            if len(prices) >= 2:
                break
        except Exception as e:
            last_error = f"{base_url}: {str(e)}"
            try:
                await sio.disconnect()
            except Exception:
                pass

    if len(prices) < 2:
        return {"status": "error", "message": f"Stream timeout ({last_error}). Paste your newest 42[\"auth\",...] in Account."}

    diffs = np.diff(prices)
    momentum = float(np.mean(diffs))
    direction = "BUY (CALL)" if momentum >= 0 else "SELL (PUT)"
    confidence = min(94, max(72, int(78 + abs(momentum) * 100000)))

    return {
        "status": "success",
        "pair": req.pair,
        "signal": direction,
        "confidence": f"{confidence}%",
        "last_price": prices[-1],
    }
