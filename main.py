
"""
NIFTY DIVERGENCE SCANNER
Kotak Neo SDK v3
Automatic expiry + nearest 1-ITM CE/PE
Live premium monitoring
Alert only - NEVER places orders
"""

import asyncio
import json
import os
import time
import logging
from datetime import date
from collections import deque
from contextlib import asynccontextmanager

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("nifty-scanner")

# ---------------- CONFIGURATION ----------------

WINDOW_SECONDS = 60
SELECTION_INTERVAL = 300
ALERT_COOLDOWN = 180

HISTORY = {
    "spot": deque(maxlen=2000),
    "ce": deque(maxlen=2000),
    "pe": deque(maxlen=2000),
}

CLIENTS = set()

LAST_SIGNAL_AT = 0.0
LAST_SELECTION_AT = 0.0

CE_TOKEN = None
PE_TOKEN = None
CE_SYMBOL = None
PE_SYMBOL = None
CE_STRIKE = None
PE_STRIKE = None
CURRENT_EXPIRY = None

LATEST = {
    "status": "WAITING",
    "signal": "NONE",
    "message": "Waiting for Kotak Neo connection",
}


# ---------------- HELPERS ----------------

def value(obj, *names):
    if isinstance(obj, dict):
        for name in names:
            if obj.get(name) is not None:
                return obj[name]

    for name in names:
        try:
            result = getattr(obj, name, None)
            if result is not None:
                return result
        except Exception:
            pass

    return None


def add_tick(key, price, now=None):
    now = now or time.time()

    try:
        price = float(price)
        if price > 0:
            HISTORY[key].append((now, price))
    except (TypeError, ValueError):
        pass


def move_over_window(key, now):
    q = HISTORY[key]

    if len(q) < 3:
        return None

    old = next(
        (price for timestamp, price in q
         if now - timestamp >= WINDOW_SECONDS),
        None
    )

    if old is None or old <= 0:
        return None

    current = q[-1][1]

    return ((current / old) - 1) * 100


# ---------------- SIGNAL ENGINE ----------------

def evaluate(now=None):
    global LAST_SIGNAL_AT

    now = now or time.time()

    spot_move = move_over_window("spot", now)
    ce_move = move_over_window("ce", now)
    pe_move = move_over_window("pe", now)

    latest_prices = {
        key: HISTORY[key][-1][1] if HISTORY[key] else None
        for key in HISTORY
    }

    result = {
        **latest_prices,

        "expiry": CURRENT_EXPIRY,
        "ceSymbol": CE_SYMBOL,
        "peSymbol": PE_SYMBOL,

        "spotChange": (
            f"{spot_move:+.2f}% / 1m"
            if spot_move is not None else "Collecting"
        ),

        "ceMove": (
            f"{ce_move:+.2f}% / 1m"
            if ce_move is not None else "Collecting"
        ),

        "peMove": (
            f"{pe_move:+.2f}% / 1m"
            if pe_move is not None else "Collecting"
        ),

        "signal": "NONE",
        "reason": "No confirmed divergence",
        "status": "LIVE",
    }

    if None in (spot_move, ce_move, pe_move):
        return result

    # Bullish: spot falling, CE premium rising.
    if (
        spot_move <= -0.08
        and ce_move >= 0.50
        and pe_move <= 0.15
    ):
        result["signal"] = "BULLISH"
        result["reason"] = (
            "Spot falling while 1-ITM CE premium strengthens"
        )

    # Bearish: spot rising, PE premium rising.
    elif (
        spot_move >= 0.08
        and pe_move >= 0.50
        and ce_move <= 0.15
    ):
        result["signal"] = "BEARISH"
        result["reason"] = (
            "Spot rising while 1-ITM PE premium strengthens"
        )

    if result["signal"] != "NONE":

        if now - LAST_SIGNAL_AT < ALERT_COOLDOWN:
            result["signal"] = "NONE"
            result["reason"] = "Alert cooldown active"

        else:
            LAST_SIGNAL_AT = now

    return result


# ---------------- WEBSOCKET BROADCAST ----------------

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


# ---------------- AUTOMATIC EXPIRY ----------------

def get_expiry(client):

    response = client.expiries(
        exchange="nse_fo",
        underlying="NIFTY",
        instrument_type="option",
    )

    expiries = value(response, "expiries")

    if expiries is None:
        data = value(response, "data")
        expiries = value(data, "expiries")

    if not expiries:
        raise RuntimeError("Kotak returned no Nifty expiries")

    today = date.today()

    valid = []

    for item in expiries:
        try:
            expiry = str(item)[:10]
            parsed = date.fromisoformat(expiry)

            if parsed >= today:
                valid.append(expiry)

        except (ValueError, TypeError):
            continue

    if not valid:
        raise RuntimeError("No upcoming Nifty expiry found")

    return sorted(valid)[0]


# ---------------- AUTOMATIC 1 ITM SELECTION ----------------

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

        instrument = value(item, "instrument") or {}

        strike = value(
            instrument,
            "strikePrice",
            "strike_price",
            "strike"
        )

        symbol = value(instrument, "symbol")
        neo_symbol = value(instrument, "neoSymbol", "neo_symbol")

        try:
            strike = float(strike)

            if strike > 0 and strike < spot and neo_symbol:
                call_candidates.append(
                    (strike, symbol, neo_symbol)
                )

        except (TypeError, ValueError):
            continue

    for item in puts:

        instrument = value(item, "instrument") or {}

        strike = value(
            instrument,
            "strikePrice",
            "strike_price",
            "strike"
        )

        symbol = value(instrument, "symbol")
        neo_symbol = value(instrument, "neoSymbol", "neo_symbol")

        try:
            strike = float(strike)

            if strike > spot and neo_symbol:
                put_candidates.append(
                    (strike, symbol, neo_symbol)
                )

        except (TypeError, ValueError):
            continue

    if not call_candidates or not put_candidates:
        raise RuntimeError("1-ITM CE/PE contracts not found")

    ce = max(call_candidates, key=lambda x: x[0])
    pe = min(put_candidates, key=lambda x: x[0])

    return {
        "expiry": expiry,

        "ce_token": str(ce[2]).split("|")[-1],
        "pe_token": str(pe[2]).split("|")[-1],

        "ce_symbol": ce[1],
        "pe_symbol": pe[1],

        "ce_strike": ce[0],
        "pe_strike": pe[0],
    }


# ---------------- KOTAK LIVE FEED ----------------

async def kotak_feed_loop():

    global CE_TOKEN, PE_TOKEN
    global CE_SYMBOL, PE_SYMBOL
    global CE_STRIKE, PE_STRIKE
    global CURRENT_EXPIRY
    global LAST_SELECTION_AT

    required = [
        "NEO_CONSUMER_KEY",
        "NEO_MOBILE_NUMBER",
        "NEO_UCC",
        "NEO_MPIN",
        "NEO_TOTP",
    ]

    missing = [
        key for key in required
        if not os.getenv(key)
    ]

    if missing:
        LATEST.update(
            status="NOT_CONFIGURED",
            message="Missing environment variables: " + ", ".join(missing)
        )
        await broadcast(LATEST)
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
                message="Connected. Waiting for Nifty spot ticks"
            )

            await broadcast(LATEST)

            async for msg in ws:

                now = time.time()

                token = str(
                    value(
                        msg,
                        "instrument_token",
                        "token",
                        "tk"
                    ) or ""
                )

                symbol = str(
                    value(
                        msg,
                        "trading_symbol",
                        "symbol",
                        "name"
                    ) or ""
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

                try:
                    ltp = float(ltp)
                except (ValueError, TypeError):
                    continue

                if ltp <= 0:
                    continue

                is_index = (
                    isinstance(msg, SFeedIndex)
                    or (
                        "NIFTY" in symbol
                        and "CE" not in symbol
                        and "PE" not in symbol
                    )
                )

                # -------- SPOT PRICE --------

                if is_index:

                    add_tick("spot", ltp, now)

                    needs_selection = (
                        LAST_SELECTION_AT == 0
                        or now - LAST_SELECTION_AT >= SELECTION_INTERVAL
                        or (
                            CE_STRIKE is not None
                            and ltp <= CE_STRIKE
                        )
                        or (
                            PE_STRIKE is not None
                            and ltp >= PE_STRIKE
                        )
                    )

                    if needs_selection:

                        selected = await asyncio.to_thread(
                            select_itm_contracts,
                            client,
                            ltp,
                        )

                        new_ce = selected["ce_token"]
                        new_pe = selected["pe_token"]

                        changed = (
                            new_ce != CE_TOKEN
                            or new_pe != PE_TOKEN
                            or selected["expiry"] != CURRENT_EXPIRY
                        )

                        if changed:

                            old_tokens = []

                            if CE_TOKEN:
                                old_tokens.append(
                                    WsToken("nse_fo", CE_TOKEN)
                                )

                            if PE_TOKEN:
                                old_tokens.append(
                                    WsToken("nse_fo", PE_TOKEN)
                                )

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

                            CE_STRIKE = selected["ce_strike"]
                            PE_STRIKE = selected["pe_strike"]

                            CURRENT_EXPIRY = selected["expiry"]

                            # New contracts need fresh premium history.
                            HISTORY["ce"].clear()
                            HISTORY["pe"].clear()

                        LAST_SELECTION_AT = now

                        LATEST.update(
                            status="LIVE",
                            message=(
                                "CE/PE contracts updated"
                                if changed
                                else "CE/PE selection verified; unchanged"
                            ),
                            expiry=CURRENT_EXPIRY,
                            ceSymbol=CE_SYMBOL,
                            peSymbol=PE_SYMBOL,
                        )

                        await broadcast(LATEST)

                # -------- CE PREMIUM --------

                elif CE_TOKEN and token == CE_TOKEN:

                    add_tick("ce", ltp, now)

                # -------- PE PREMIUM --------

                elif PE_TOKEN and token == PE_TOKEN:

                    add_tick("pe", ltp, now)

                # -------- SIGNAL EVALUATION --------

                data = evaluate(now)

                LATEST.update(data)

                await broadcast(data)

    except Exception as exc:

        logger.exception("Kotak feed failed")

        LATEST.update(
            status="FEED_ERROR",
            signal="NONE",
            message=f"{type(exc).__name__}: {str(exc)[:250]}"
        )

        await broadcast(LATEST)


# ---------------- FASTAPI ----------------

@asynccontextmanager
async def lifespan(app: FastAPI):

    task = asyncio.create_task(kotak_feed_loop())

    yield

    task.cancel()

    try:
        await task
    except asyncio.CancelledError:
        pass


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


@app.get("/")
def home():
    return {
        "app": "Nifty Divergence Scanner",
        "status": LATEST["status"],
        "message": LATEST["message"],
    }


@app.get("/health")
def health():
    return {
        "ok": LATEST["status"] == "LIVE",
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
        pass

    except Exception:
        pass

    finally:
        CLIENTS.discard(ws)
