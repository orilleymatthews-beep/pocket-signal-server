import asyncio
import json
import re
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
    text = raw_ssid.strip().splitlines()[0]
    if text.startswith("42"):
        text = text[2:]
    try:
        parsed = json.loads(text)
        if isinstance(parsed, list) and len(parsed) >= 2:
            return parsed[1]
        return parsed
    except Exception:
        # Fallback if copied from Chrome preview with unquoted keys
        token_match = re.search(r'sessionToken["\']?\s*:\s*["\']([^"\']+)["\']', raw_ssid)
        uid_match = re.search(r'uid["\']?\s*:\s*["\']?(\d+)["\']?', raw_ssid)
        if token_match and uid_match:
            return {
                "sessionToken": token_match.group(1),
                "uid": uid_match.group(1),
                "lang": "en",
                "isChart": 1,
            }
        raise ValueError("Could not find sessionToken and uid")

@app.get("/")
def health():
    return {"status": "online"}

@app.post("/signal")
async def get_signal(req: SignalRequest):
    try:
        auth_data = parse_auth_payload(req.ssid)
    except Exception:
        return {"status": "error", "message": "Invalid SSID. Right-click the 42[\"auth\",...] row in Chrome and click Copy message."}

    prices = []
    last_error = "No ticks received"

    for base_url in SERVERS:
        sio = socketio.AsyncClient(reconnection=False, logger=False)
        done = asyncio.Event()

        @sio.on("updateStream")
        async def on_stream(data):
            if isinstance(data, list) and len(data) > 0:
                item = data[0]
                if isinstance(item, list) and len(item) >= 3:
                    prices.append(float(item[2]))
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
        return {"status": "error", "message": f"Stream timeout ({last_error}). Paste a fresh SSID in Account."}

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
