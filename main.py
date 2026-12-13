"""Kotak Neo SFeed -> divergence scanner -> browser WebSocket.
Alert-only: this service never places orders.
"""
import asyncio, json, os, time
from collections import deque
from contextlib import asynccontextmanager
from typing import Any
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from dotenv import load_dotenv

load_dotenv()

# Tick history used to compare the latest quote with the quote ~60 seconds ago.
HISTORY = {"spot": deque(maxlen=300), "ce": deque(maxlen=300), "pe": deque(maxlen=300)}
CLIENTS: set[WebSocket] = set()
LATEST: dict[str, Any] = {"status": "WAITING", "signal": "NONE"}
LAST_SIGNAL_AT = 0.0


def _value(obj, *names):
    if isinstance(obj, dict):
        for n in names:
            if n in obj and obj[n] is not None:
                return obj[n]
    for n in names:
        v = getattr(obj, n, None)
        if v is not None:
            return v
    return None


def add_tick(key: str, price: float, now: float | None = None):
    now = now or time.time()
    if price and price > 0:
        HISTORY[key].append((now, float(price)))


def move_over_window(key: str, now: float, seconds: int = 60):
    q = HISTORY[key]
    if len(q) < 3:
        return None
    old = next((p for t, p in q if now - t >= seconds), None)
    if old is None or old == 0:
        return None
    return (q[-1][1] / old - 1.0) * 100.0


def evaluate(now: float | None = None):
    """Conservative divergence heuristic; not a prediction/guaranteed lead signal."""
    global LAST_SIGNAL_AT
    now = now or time.time()
    spot = move_over_window("spot", now)
    ce = move_over_window("ce", now)
    pe = move_over_window("pe", now)
    latest = {k: (HISTORY[k][-1][1] if HISTORY[k] else None) for k in HISTORY}
    out = {"spot": latest["spot"], "ce": latest["ce"], "pe": latest["pe"],
           "spotChange": f"{spot:+.2f}% / 1m" if spot is not None else "Collecting 1m data",
           "ceMove": f"{ce:+.2f}% / 1m" if ce is not None else "Collecting 1m data",
           "peMove": f"{pe:+.2f}% / 1m" if pe is not None else "Collecting 1m data",
           "signal": "NONE", "reason": "No confirmed divergence", "status": "LIVE"}
    # Thresholds deliberately filter tiny price noise. Require opposing/confirming relationships.
    if None not in (spot, ce, pe):
        if spot <= -0.08 and ce >= 0.50 and pe <= 0.15:
            out["signal"] = "BULLISH"
            out["reason"] = "Nifty softened while 1-ITM CE strengthened and PE did not confirm. Watch for reversal; confirmation required."
        elif spot >= 0.08 and pe >= 0.50 and ce <= 0.15:
            out["signal"] = "BEARISH"
            out["reason"] = "Nifty rose while 1-ITM PE strengthened and CE did not confirm. Watch for reversal; confirmation required."
    # Prevent repeated alert spam; allow same signal again after 3 minutes.
    if out["signal"] != "NONE":
        if now - LAST_SIGNAL_AT < 180:
            out["signal"] = "NONE"
            out["reason"] = "Signal cooldown active"
        else:
            LAST_SIGNAL_AT = now
    return out


async def broadcast(payload):
    dead = []
    raw = json.dumps(payload)
    for ws in list(CLIENTS):
        try:
            await ws.send_text(raw)
        except Exception:
            dead.append(ws)
    for ws in dead:
        CLIENTS.discard(ws)


async def kotak_feed_loop():
    """Connects to the official Kotak Neo SDK SFeed stream.

    Configure NEO_CONSUMER_KEY, NEO_MOBILE_NUMBER, NEO_UCC, NEO_MPIN,
    NEO_TOTP (fresh 6-digit code at startup), and the three instrument tokens.
    The index is subscribed by name; option tokens are read from env.
    """
    required = ["NEO_CONSUMER_KEY", "NEO_MOBILE_NUMBER", "NEO_UCC", "NEO_MPIN", "NEO_TOTP",
                "NIFTY_CE_TOKEN", "NIFTY_PE_TOKEN"]
    missing = [x for x in required if not os.getenv(x)]
    if missing:
        LATEST.update(status="NOT_CONFIGURED", message="Missing backend environment settings: " + ", ".join(missing))
        return
    try:
        from neo_api_client import NeoAPI
        from neo_api_client.websocket.feed import WsToken, SFeedScrip, SFeedIndex
        client = NeoAPI(consumer_key=os.environ["NEO_CONSUMER_KEY"], environment="prod")
        client.totp_login(mobile_number=os.environ["NEO_MOBILE_NUMBER"], ucc=os.environ["NEO_UCC"], totp=os.environ["NEO_TOTP"])
        client.totp_validate(mpin=os.environ["NEO_MPIN"])
        async with client.create_websocket() as ws:
            await ws.subscribe_index([WsToken("nse_cm", "Nifty 50")])
            await ws.subscribe_scrips([
                WsToken("nse_fo", os.environ["NIFTY_CE_TOKEN"]),
                WsToken("nse_fo", os.environ["NIFTY_PE_TOKEN"]),
            ])
            async for msg in ws:
                now = time.time()
                # SDK v3 message objects are typed; normalize common field names.
                token = str(_value(msg, "instrument_token", "token", "tk") or "")
                sym = str(_value(msg, "trading_symbol", "symbol", "name") or "").upper()
                ltp = _value(msg, "last_traded_price", "ltp", "last_price", "price")
                is_index = isinstance(msg, SFeedIndex) or "NIFTY" in sym and "CE" not in sym and "PE" not in sym
                if ltp is None:
                    continue
                if is_index:
                    add_tick("spot", float(ltp), now)
                elif token == os.environ["NIFTY_CE_TOKEN"] or "CE" in sym:
                    add_tick("ce", float(ltp), now)
                elif token == os.environ["NIFTY_PE_TOKEN"] or "PE" in sym:
                    add_tick("pe", float(ltp), now)
                data = evaluate(now)
                LATEST.update(data)
                await broadcast(data)
    except Exception as exc:
        # Do not expose credentials or raw headers in the client-facing message.
        LATEST.update(status="FEED_ERROR", message=f"Kotak feed stopped: {type(exc).__name__}. Check backend logs and SDK setup.")
        await broadcast(LATEST)


@asynccontextmanager
async def lifespan(app: FastAPI):
    task = asyncio.create_task(kotak_feed_loop())
    yield
    task.cancel()

app = FastAPI(title="Nifty Divergence Alert Backend", lifespan=lifespan)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

@app.get("/health")
def health():
    return {"ok": True, "status": LATEST.get("status", "WAITING"), "message": LATEST.get("message", "")}

@app.websocket("/stream")
async def stream(ws: WebSocket):
    await ws.accept(); CLIENTS.add(ws)
    try:
        await ws.send_text(json.dumps(LATEST))
        while True:
            await ws.receive_text()  # keepalive from client
    except WebSocketDisconnect:
        CLIENTS.discard(ws)
    except Exception:
        CLIENTS.discard(ws)
