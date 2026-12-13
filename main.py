

"""
Nifty Divergence Scanner
Kotak Neo SDK v3
Automatic expiry and 1-ITM CE/PE selection.
Alert only: never places orders.
"""

import asyncio
import json
import os
import time
from datetime import date
from collections import deque
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from dotenv import load_dotenv

load_dotenv()

HISTORY = {
    "spot": deque(maxlen=500),
    "ce": deque(maxlen=500),
    "pe": deque(maxlen=500),
}

CLIENTS = set()
LAST_SIGNAL_AT = 0.0
LAST_SELECTION_AT = 0.0

CE_TOKEN = None
PE_TOKEN = None
CE_SYMBOL = None
PE_SYMBOL = None
CURRENT_EXPIRY = None

LATEST = {
    "status": "WAITING",
    "signal": "NONE",
    "message": "Waiting for Kotak Neo connection",
}


def value(obj, *names):
    if isinstance(obj, dict):
        for name in names:
            if obj.get(name) is not None:
                return obj[name]

    for name in names:
        v = getattr(obj, name, None)
        if v is not None:
            return v

    return None


def add_tick(key, price, now=None):
    now = now or time.time()
    if price is not None and float(price) > 0:
        HISTORY[key].append((now, float(price)))


def move_over_window(key, now, seconds=60):
    q = HISTORY[key]

    if len(q) < 3:
        return None

    old = next(
        (p for t, p in q if now - t >= seconds),
        None
    )

    if old is None or old == 0:
        return None

    return (q[-1][1] / old - 1) * 100


def evaluate(now=None):
    global LAST_SIGNAL_AT

    now = now or time.time()

    spot = move_over_window("spot", now)
    ce = move_over_window("ce", now)
    pe = move_over_window("pe", now)

    latest = {
        k: HISTORY[k][-1][1] if HISTORY[k] else None
        for k in HISTORY
    }

    out = {
        **latest,
        "expiry": CURRENT_EXPIRY,
        "ceSymbol": CE_SYMBOL,
        "peSymbol": PE_SYMBOL,
        "spotChange": f"{spot:+.2f}% / 1m" if spot is not None else "Collecting",
        "ceMove": f"{ce:+.2f}% / 1m" if ce is not None else "Collecting",
        "peMove": f"{pe:+.2f}% / 1m" if pe is not None else "Collecting",
        "signal": "NONE",
        "reason": "No confirmed divergence",
        "status": "LIVE",
    }

    if None not in (spot, ce, pe):

        if spot <= -0.08 and ce >= 0.50 and pe <= 0.15:
            out["signal"] = "BULLISH"
            out["reason"] = "Spot falling while CE strengthens"

        elif spot >= 0.08 and pe >= 0.50 and ce <= 0.15:
            out["signal"] = "BEARISH"
            out["reason"] = "Spot rising while PE strengthens"

    if out["signal"] != "NONE":
        if now - LAST_SIGNAL_AT < 180:
            out["signal"] = "NONE"
            out["reason"] = "Alert cooldown active"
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


def get_expiry(client):
    response = client.expiries(
        exchange="nse_fo",
        underlying="NIFTY",
        instrument_type="option",
    )

    expiries = value(response, "expiries")

    if expiries is None and isinstance(response, dict):
        data = response.get("data", {})
        expiries = value(data, "expiries")

    if not expiries:
        raise RuntimeError("No Nifty expiries returned by Kotak")

    today = date.today()

    valid = sorted(
        str(x) for x in expiries
        if date.fromisoformat(str(x)) >= today
    )

    if not valid:
        raise RuntimeError("No upcoming expiry found")

    return valid[0]


def select_itm_contracts(client, spot):
    expiry = get_expiry(client)

    response = client.option_chain(
        exchange="nse_fo",
        underlying="NIFTY",
        expiry=expiry,
        instrument_type="option",
        count=40,
    )

    data = value(response, "data") or response

    calls = value(data, "call") or []
    puts = value(data, "put") or []

    call_candidates = []
    put_candidates = []

    for item in calls:
        inst = value(item, "instrument") or {}
        strike = float(value(inst, "strikePrice") or 0)
        symbol = value(inst, "symbol")
        neo = value(inst, "neoSymbol")

        if strike > 0 and strike < spot and neo:
            call_candidates.append(
                (strike, symbol, neo)
            )

    for item in puts:
        inst = value(item, "instrument") or {}
        strike = float(value(inst, "strikePrice") or 0)
        symbol = value(inst, "symbol")
        neo = value(inst, "neoSymbol")

        if strike > spot and neo:
            put_candidates.append(
                (strike, symbol, neo)
            )

    if not call_candidates or not put_candidates:
        raise RuntimeError(
            "1-ITM contracts not found near current spot"
        )

    ce = max(call_candidates, key=lambda x: x[0])
    pe = min(put_candidates, key=lambda x: x[0])

    return {
        "expiry": expiry,
        "ce_token": ce[2].split("|")[-1],
        "pe_token": pe[2].split("|")[-1],
        "ce_symbol": ce[1],
        "pe_symbol": pe[1],
    }


async def kotak_feed_loop():
    global CE_TOKEN, PE_TOKEN
    global CE_SYMBOL, PE_SYMBOL
    global CURRENT_EXPIRY, LAST_SELECTION_AT

    required = [
        "NEO_CONSUMER_KEY",
        "NEO_MOBILE_NUMBER",
        "NEO_UCC",
        "NEO_MPIN",
        "NEO_TOTP",
    ]

    missing = [x for x in required if not os.getenv(x)]

    if missing:
        LATEST.update(
            status="NOT_CONFIGURED",
            message="Missing: " + ", ".join(missing)
        )
        return

    try:
        from neo_api_client import NeoAPI
        from neo_api_client.websocket.feed import (
            WsToken,
            SFeedIndex,
        )

        client = NeoAPI(
            consumer_key=os.environ["NEO_CONSUMER_KEY"],
            environment="prod",
        )

        client.totp_login(
            mobile_number=os.environ["NEO_MOBILE_NUMBER"],
            ucc=os.environ["NEO_UCC"],
            totp=os.environ["NEO_TOTP"],
        )

        client.totp_validate(
            mpin=os.environ["NEO_MPIN"]
        )

        async with client.create_websocket() as ws:

            await ws.subscribe_index([
                WsToken("nse_cm", "Nifty 50")
            ])

            LATEST.update(
                status="CONNECTED",
                message="Waiting for Nifty spot price"
            )
            await broadcast(LATEST)

            async for msg in ws:

                now = time.time()

                token = str(
                    value(msg, "instrument_token", "token", "tk") or ""
                )

                symbol = str(
                    value(msg, "trading_symbol", "symbol", "name") or ""
                ).upper()

                ltp = value(
                    msg,
                    "last_traded_price",
                    "ltp",
                    "last_price",
                    "price",
                )

                if ltp is None:
                    continue

                ltp = float(ltp)

                is_index = (
                    isinstance(msg, SFeedIndex)
                    or ("NIFTY" in symbol and "CE" not in symbol and "PE" not in symbol)
                )

                if is_index:
                    add_tick("spot", ltp, now)

                    # Refresh selected contracts once per minute.
                    if now - LAST_SELECTION_AT >= 60:

                        selected = await asyncio.to_thread(
                            select_itm_contracts,
                            client,
                            ltp,
                        )

                        new_ce = selected["ce_token"]
                        new_pe = selected["pe_token"]

                        old_tokens = []

                        if CE_TOKEN:
                            old_tokens.append(WsToken("nse_fo", CE_TOKEN))

                        if PE_TOKEN:
                            old_tokens.append(WsToken("nse_fo", PE_TOKEN))

                        if old_tokens:
                            await ws.unsubscribe_scrips(old_tokens)

                        await ws.subscribe_scrips([
                            WsToken("nse_fo", new_ce),
                            WsToken("nse_fo", new_pe),
                        ])

                        CE_TOKEN = new_ce
                        PE_TOKEN = new_pe
                        CE_SYMBOL = selected["ce_symbol"]
                        PE_SYMBOL = selected["pe_symbol"]
                        CURRENT_EXPIRY = selected["expiry"]

                        HISTORY["ce"].clear()
                        HISTORY["pe"].clear()

                        LAST_SELECTION_AT = now

                        LATEST.update(
                            status="LIVE",
                            message="Automatic CE/PE selection complete",
                            expiry=CURRENT_EXPIRY,
                            ceSymbol=CE_SYMBOL,
                            peSymbol=PE_SYMBOL,
                        )

                        await broadcast(LATEST)

                elif CE_TOKEN and token == CE_TOKEN:
                    add_tick("ce", ltp, now)

                elif PE_TOKEN and token == PE_TOKEN:
                    add_tick("pe", ltp, now)

                data = evaluate(now)
                LATEST.update(data)

                await broadcast(data)

    except Exception as exc:
        LATEST.update(
            status="FEED_ERROR",
            message=f"{type(exc).__name__}: Check Render logs and Kotak SDK connection"
        )
        await broadcast(LATEST)


@asynccontextmanager
async def lifespan(app: FastAPI):
    task = asyncio.create_task(kotak_feed_loop())
    yield
    task.cancel()


app = FastAPI(
    title="Nifty Divergence Alert Backend",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/health")
def health():
    return {
        "ok": True,
        **LATEST,
    }


@app.websocket("/stream")
async def stream(ws: WebSocket):
    await ws.accept()
    CLIENTS.add(ws)

    try:
        await ws.send_text(json.dumps(LATEST))

        while True:
            await ws.receive_text()

    except WebSocketDisconnect:
        CLIENTS.discard(ws)

    except Exception:
        CLIENTS.discard(ws)
