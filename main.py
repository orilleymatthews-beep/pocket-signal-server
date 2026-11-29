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

@app.get("/")
def health():
    return {"status": "online"}

@app.post("/signal")
async def get_signal(req: SignalRequest):
    prices = []
    uri = "wss://api-eu.po.market/socket.io/?EIO=4&transport=websocket"
    try:
        async with websockets.connect(uri, origin="https://pocketoption.com") as ws:
            await ws.recv()
            await ws.send("40")
            await ws.recv()
            await ws.send(req.ssid.strip())

            await ws.send(f'42["changeSymbol",{{"asset":"{req.pair}","period":60}}]')

            for _ in range(25):
                msg = await asyncio.wait_for(ws.recv(), timeout=4.0)
                if msg == "2":
                    await ws.send("3")
                elif msg.startswith('42["updateStream"'):
                    data = json.loads(msg[2:])
                    if isinstance(data, list) and len(data) > 0:
                        prices.append(float(data))
                    if len(prices) >= 6:
                        break
    except Exception as e:
        return {"status": "error", "message": str(e)}

    if len(prices) < 2:
        return {"status": "error", "message": "Could not read live ticks. Check SSID or try again."}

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
