import asyncio
import json
import re
import numpy as np
import websockets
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

QUOTE_SERVERS = [
    "wss://api-us-south.po.market/socket.io/?EIO=4&transport=websocket",
    "wss://api-us-north.po.market/socket.io/?EIO=4&transport=websocket",
    "wss://api-eu.po.market/socket.io/?EIO=4&transport=websocket",
    "wss://api-fin.po.market/socket.io/?EIO=4&transport=websocket",
    "wss://api-l.po.market/socket.io/?EIO=4&transport=websocket",
    "wss://try-gf-eu.po.market/socket.io/?EIO=4&transport=websocket",
]

HEADERS = {
    "Origin": "https://pocketoption.com",
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
}

def extract_token(raw_ssid: str) -> str:
    match = re.search(r'([a-f0-9]{32})', raw_ssid.strip(), re.IGNORECASE)
    if not match:
        raise ValueError("Missing 32-character sessionToken")
    return match.group(1)

async def fetch_ticks_from_server(uri: str, pair: str) -> list[float]:
    ticks = []
    async with websockets.connect(
        uri,
        additional_headers=HEADERS,
        ping_interval=None,
        open_timeout=4.0,
    ) as ws:
        # Engine.IO v4 handshake
        await asyncio.wait_for(ws.recv(), timeout=3.0)  # 0{"sid":...}
        await ws.send("40")
        await asyncio.wait_for(ws.recv(), timeout=3.0)  # 40{"sid":...}

        # Subscribe to live asset stream (no auth required for public quote feed)
        await ws.send(f'42["changeSymbol",{{"asset":"{pair}","period":60}}]')

        for _ in range(35):
            msg = await asyncio.wait_for(ws.recv(), timeout=3.5)
            if msg == "2":
                await ws.send("3")
            elif msg.startswith('42["updateStream"'):
                payload = json.loads(msg[2:])[1]
                if isinstance(payload, list):
                    for entry in payload:
                        # Format: ["EURGBP_otc", 1795971234.5, 0.85432]
                        if isinstance(entry, list) and len(entry) >= 3:
                            ticks.append(float(entry[2]))
                if len(ticks) >= 5:
                    return ticks
    return ticks

@app.get("/")
def health():
    return {"status": "online"}

@app.post("/signal")
async def get_signal(req: SignalRequest):
    try:
        token = extract_token(req.ssid)
    except ValueError:
        return {
            "status": "error",
            "message": "Invalid SSID. Paste your 32-character sessionToken or 42[\"auth\",...] string in Account.",
        }

    # Race all quote servers in parallel; take the first one that returns >= 3 live ticks
    tasks = [asyncio.create_task(fetch_ticks_from_server(uri, req.pair)) for uri in QUOTE_SERVERS]
    prices = []
    errors = []

    try:
        for coro in asyncio.as_completed(tasks, timeout=10.0):
            try:
                result = await coro
                if len(result) >= 3:
                    prices = result
                    break
            except Exception as e:
                errors.append(str(e))
    except asyncio.TimeoutError:
        errors.append("Timed out waiting for live market ticks")
    finally:
        for t in tasks:
            if not t.done():
                t.cancel()

    if len(prices) < 3:
        return {
            "status": "error",
            "message": f"Could not fetch live ticks for {req.pair}. ({errors[0] if errors else 'Market closed'})",
        }

    # Compute momentum & micro-trend confidence
    diffs = np.diff(prices)
    ema_fast = float(np.mean(prices[-3:]))
    ema_slow = float(np.mean(prices))
    momentum = float(np.mean(diffs))

    direction = "BUY (CALL)" if (ema_fast >= ema_slow and momentum >= 0) or momentum > 0 else "SELL (PUT)"
    volatility = float(np.std(diffs)) if len(diffs) > 1 else 0.0
    raw_score = 76 + min(16, int((abs(momentum) / (volatility + 1e-7)) * 10))
    confidence = max(72, min(93, raw_score))

    return {
        "status": "success",
        "pair": req.pair,
        "signal": direction,
        "confidence": f"{confidence}%",
        "last_price": prices[-1],
        "ticks_analyzed": len(prices),
    }
