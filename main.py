import asyncio
import json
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

SERVERS = [
    "wss://api-eu.po.market/socket.io/?EIO=4&transport=websocket",
    "wss://api-us-north.po.market/socket.io/?EIO=4&transport=websocket",
    "wss://api-l.po.market/socket.io/?EIO=4&transport=websocket",
    "wss://demo-api-eu.po.market/socket.io/?EIO=4&transport=websocket",
]

HEADERS = {
    "Origin": "https://pocketoption.com",
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
}

@app.get("/")
def health():
    return {"status": "online"}

@app.post("/signal")
async def get_signal(req: SignalRequest):
    prices = []
    last_error = "Could not connect to Pocket Option stream."

    for uri in SERVERS:
        try:
            async with websockets.connect(uri, additional_headers=HEADERS, ping_interval=None) as ws:
                await asyncio.wait_for(ws.recv(), timeout=5.0)  # 0{...}
                await ws.send("40")
                await asyncio.wait_for(ws.recv(), timeout=5.0)  # 40{...}

                # Send auth string and wait briefly for confirmation
                await ws.send(req.ssid.strip())
                await asyncio.sleep(0.8)

                # Subscribe to asset ticks
                await ws.send(f'42["changeSymbol",{{"asset":"{req.pair}","period":60}}]')

                for _ in range(30):
                    msg = await asyncio.wait_for(ws.recv(), timeout=4.0)
                    if msg == "2":
                        await ws.send("3")
                    elif msg.startswith('42["updateStream"'):
                        raw = json.loads(msg[2:])
                        # Pocket Option sends either [price] or [[asset, timestamp, price]]
                        if isinstance(raw, list) and len(raw) > 0:
                            item = raw
                            if isinstance(item, list) and len(item) >= 3:
                                prices.append(float(item[2]))
                            elif isinstance(item, (int, float)):
                                prices.append(float(item))
                        if len(prices) >= 6:
                            break
                if len(prices) >= 2:
                    break
        except Exception as e:
            last_error = f"{uri.split('/')[2]}: {str(e)}"
            continue

    if len(prices) < 2:
        return {"status": "error", "message": f"Stream closed ({last_error}). Refresh Pocket Option & copy a fresh SSID."}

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
