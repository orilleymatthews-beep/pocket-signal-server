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

HEADERS = {
    "Origin": "https://pocketoption.com",
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
}

def parse_auth_payload(raw_ssid: str):
    text = raw_ssid.strip().splitlines()
    if text.startswith("42"):
        text = text[2:]
    try:
        parsed = json.loads(text)
        if isinstance(parsed, list) and len(parsed) >= 2:
            return parsed
        return parsed
    except Exception:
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

def extract_numbers(obj):
    nums = []
    if isinstance(obj, (int, float)) and not isinstance(obj, bool):
        if 0.0001 < float(obj) < 1000000:
            nums.append(float(obj))
    elif isinstance(obj, list):
        for item in obj:
            nums.extend(extract_numbers(item))
    elif isinstance(obj, dict):
        for v in obj.values():
            nums.extend(extract_numbers(v))
    return nums

@app.get("/")
def health():
    return {"status": "online"}

@app.post("/signal")
async def get_signal(req: SignalRequest):
    try:
        auth_data = parse_auth_payload(req.ssid)
    except Exception:
        return {"status": "error", "message": "Invalid SSID format."}

    prices = []
    seen_events = []
    sio = socketio.AsyncClient(reconnection=False, logger=False)
    done = asyncio.Event()

    @sio.on("*")
    async def catch_all(event, data):
        seen_events.append(event)
        if event in ("updateStream", "updateCharts", "loadHistoryPeriod", "candles"):
            # Extract price values (skip timestamps > 1000000)
            vals = [x for x in extract_numbers(data) if x < 500000]
            prices.extend(vals)
            if len(prices) >= 4:
                done.set()

    try:
        await asyncio.wait_for(
            sio.connect("https://events-po.com", transports=["websocket"], headers=HEADERS),
            timeout=6.0,
        )
        await sio.emit("auth", auth_data)
        await asyncio.sleep(0.8)
        await sio.emit("changeSymbol", {"asset": req.pair, "period": 60})
        await asyncio.wait_for(done.wait(), timeout=6.0)
        await sio.disconnect()
    except Exception as e:
        try:
            await sio.disconnect()
        except Exception:
            pass
        return {
            "status": "error",
            "message": f"events-po error: {type(e)._name_} {str(e)} | Events seen: {seen_events[:6]}",
        }

    if len(prices) < 2:
        return {
            "status": "error",
            "message": f"Connected to events-po.com, but got {len(prices)} ticks. Events seen: {seen_events[:8]}",
        }

    recent = prices[-6:]
    diffs = np.diff(recent)
    momentum = float(np.mean(diffs))
    direction = "BUY (CALL)" if momentum >= 0 else "SELL (PUT)"
    confidence = min(94, max(72, int(78 + abs(momentum) * 100000)))

    return {
        "status": "success",
        "pair": req.pair,
        "signal": direction,
        "confidence": f"{confidence}%",
        "last_price": recent[-1],
    }
