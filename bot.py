#!/usr/bin/env python3
"""
SyntheticPulse — Step Index 300 Tick Scalper — CLOUD PAPER TRADER (v1.1)
========================================================================
Runs 24/7 on Render. Streams live Step Index 300 ticks from Deriv WS,
paper-trades Mode A (Deriv Rise/Fall style) vs Mode B (MT5 CFD style)
on the SAME tick stream, logs every closed trade to Supabase and sends
Telegram summaries. NO REAL MONEY.

Verified market facts baked in (from MT5 mobile evidence, 14 Dec 2026):
  - step size = 0.3 (fixed)
  - spread    = 0.3 = exactly 1 step  -> every Mode B round trip costs 1 tick
  - Mode A settles on the index quote -> no spread cost, only payout margin

Deploy (Render Web Service):
  build:  pip install -r requirements.txt
  start:  python bot.py
  env:    see Config below. Health check: GET /health
"""

import asyncio
import json
import os
import statistics
import time
from collections import Counter, deque
from dataclasses import dataclass, field
from typing import Optional

import aiohttp
from aiohttp import web


# ============================================================
# CONFIG (env-overridable)
# ============================================================
def _env(name, default):
    return os.environ.get(name, default)

def _envf(name, default):
    try: return float(os.environ.get(name, default))
    except (TypeError, ValueError): return float(default)

def _envi(name, default):
    try: return int(os.environ.get(name, default))
    except (TypeError, ValueError): return int(default)

def _envb(name, default="0"):
    return str(os.environ.get(name, default)).strip().lower() in ("1", "true", "yes")


class Config:
    # Deriv
    APP_ID      = _env("DERIV_APP_ID", "1089")          # get your own at api.deriv.com
    DERIV_TOKEN = _env("DERIV_API_TOKEN", "")           # optional; not needed for ticks
    WS_URL      = f"wss://ws.derivws.com/websockets/v3?app_id={APP_ID}"

    # Symbol
    SYMBOL_HINT     = _env("SYMBOL_HINT", "step index 300")
    FALLBACK_SYMBOL = "stpRNG300"

    # Signal
    STREAK_THRESHOLD   = _envi("STREAK_THRESHOLD", 4)
    MIN_SPREAD_RATIO   = _envf("MIN_SPREAD_RATIO", 1.0)   # allow spread <= 1.0 * step
    COST_TICKS_ROUND_TRIP = 1.0                           # measured: spread == 1 step

    # Mode A: fixed tick-duration Rise/Fall (no spread, payout margin only)
    MODE_A_DURATION_TICKS = _envi("MODE_A_DURATION", 5)
    MODE_A_STAKE          = _envf("MODE_A_STAKE", 1.0)
    MODE_A_PAYOUT_NET     = _envf("MODE_A_PAYOUT_NET", 0.95)  # updated live via proposal

    # Mode B: CFD style (pays 1-tick spread every round trip)
    MODE_B_STAKE_RISK     = _envf("MODE_B_RISK", 1.0)
    MODE_B_SL_TICKS       = _envi("MODE_B_SL", 6)
    MODE_B_TP_TICKS       = _envi("MODE_B_TP", 6)
    MODE_B_MAX_HOLD_TICKS = _envi("MODE_B_MAXHOLD", 20)

    # Data window
    TICK_WINDOW = 500

    # Supabase (optional)
    SUPABASE_URL = _env("SUPABASE_URL", "")
    SUPABASE_KEY = _env("SUPABASE_KEY", "")

    # Telegram (optional)
    TG_TOKEN          = _env("TELEGRAM_BOT_TOKEN", "")
    TG_CHAT_ID        = _env("TELEGRAM_CHAT_ID", "")
    TG_SUMMARY_MINUTES = _envi("TG_SUMMARY_MINUTES", 30)
    TG_PER_TRADE      = _envb("TG_PER_TRADE", "0")   # keep 0: trades are frequent

    # Server
    PORT = _envi("PORT", 10000)


CFG = Config()
START_TS = time.time()

_req_id = 0
def next_req_id() -> int:
    """Always int — avoids the old 'req_id must be integer' Deriv bug."""
    global _req_id
    _req_id += 1
    return _req_id


def dir_str(d: int) -> str:
    return "UP" if d > 0 else ("DOWN" if d < 0 else "FLAT")


# ============================================================
# MODELS
# ============================================================
@dataclass
class Tick:
    quote: float
    bid: Optional[float] = None
    ask: Optional[float] = None
    epoch: int = 0


@dataclass
class TradeA:
    """Deriv API style: fixed tick-duration Rise/Fall on the index quote."""
    direction: int
    stake: float
    payout_net: float
    duration: int
    streak_len: int
    spread_ratio: float
    entry_quote: Optional[float] = None
    exit_quote: Optional[float] = None
    remaining: int = 0
    pending: bool = True
    result: Optional[float] = None

    def update(self, tick: Tick) -> str:
        if self.pending:
            self.entry_quote = tick.quote     # enter on tick AFTER signal (real latency)
            self.pending = False
            self.remaining = self.duration
            return "open"
        self.remaining -= 1
        if self.remaining <= 0:
            self.exit_quote = tick.quote
            diff = (self.exit_quote - self.entry_quote) * self.direction
            self.result = self.stake * self.payout_net if diff > 0 else -self.stake
            return "closed"
        return "open"

    def to_row(self) -> dict:
        return {"mode": "A", "direction": self.direction, "streak_len": self.streak_len,
                "spread_ratio": round(self.spread_ratio, 4),
                "entry_price": self.entry_quote, "exit_price": self.exit_quote,
                "ticks_held": self.duration, "pnl": round(self.result, 4)}


@dataclass
class TradeB:
    """MT5 style: CFD position, buy at ask / sell at bid, tick-based SL/TP."""
    direction: int
    stake_risk: float
    sl_ticks: int
    tp_ticks: int
    max_hold: int
    step: float
    streak_len: int
    spread_ratio: float
    entry_price: Optional[float] = None
    exit_price: Optional[float] = None
    pending: bool = True
    ticks_held: int = 0
    result: Optional[float] = None
    value_per_tick: float = field(default=0.0)

    def update(self, tick: Tick) -> str:
        if self.pending:
            self.entry_price = (tick.ask if self.direction > 0 else tick.bid)
            if self.entry_price is None:
                self.entry_price = tick.quote
            self.pending = False
            self.value_per_tick = self.stake_risk / self.sl_ticks
            return "open"
        self.ticks_held += 1
        exit_price = (tick.bid if self.direction > 0 else tick.ask)
        if exit_price is None:
            exit_price = tick.quote
        self.exit_price = exit_price
        net_ticks = round((exit_price - self.entry_price) / self.step) if self.step else 0
        if net_ticks >= self.tp_ticks:
            self.result = self.tp_ticks * self.value_per_tick
            return "closed"
        if net_ticks <= -self.sl_ticks:
            self.result = -self.sl_ticks * self.value_per_tick
            return "closed"
        if self.ticks_held >= self.max_hold:
            self.result = net_ticks * self.value_per_tick
            return "closed"
        return "open"

    def to_row(self) -> dict:
        return {"mode": "B", "direction": self.direction, "streak_len": self.streak_len,
                "spread_ratio": round(self.spread_ratio, 4),
                "entry_price": self.entry_price, "exit_price": self.exit_price,
                "ticks_held": self.ticks_held, "pnl": round(self.result, 4)}


# ============================================================
# STATS
# ============================================================
class StatsTracker:
    def __init__(self, name: str):
        self.name = name
        self.results = []
        self.spread_ratios = []
        self.holds = []
        self.opened = 0

    def record(self, result: float, spread_ratio: float, hold: int):
        self.results.append(result)
        self.spread_ratios.append(spread_ratio)
        self.holds.append(hold)

    def settled(self) -> int:
        return len(self.results)

    def wins(self) -> int:
        return sum(1 for r in self.results if r > 0)

    def net(self) -> float:
        return sum(self.results)

    def dict(self) -> dict:
        n = self.settled()
        if n == 0:
            return {"opened": self.opened, "settled": 0}
        return {"opened": self.opened, "settled": n, "wins": self.wins(),
                "win_rate": round(self.wins() / n, 4),
                "net_pnl": round(self.net(), 4),
                "avg_hold_ticks": round(sum(self.holds) / n, 2),
                "avg_spread_ratio": round(sum(self.spread_ratios) / n, 4)}

    def line(self) -> str:
        n = self.settled()
        if n == 0:
            return f"{self.name}: opened={self.opened} settled=0"
        return (f"{self.name}: n={n} W={self.wins()}({self.wins()/n:.1%}) "
                f"net=${self.net():+.2f} hold={sum(self.holds)/n:.1f}t")


# ============================================================
# ENGINE
# ============================================================
class ScalperEngine:
    def __init__(self, queue: asyncio.Queue):
        self.q = queue
        self.diffs = deque(maxlen=CFG.TICK_WINDOW)
        self.intervals = deque(maxlen=CFG.TICK_WINDOW)
        self.streaks = Counter()
        self.prev_quote: Optional[float] = None
        self.prev_epoch: Optional[int] = None
        self.step: Optional[float] = None
        self.cur_dir = 0
        self.cur_count = 0
        self.tradeA: Optional[TradeA] = None
        self.tradeB: Optional[TradeB] = None
        self.statsA = StatsTracker("A")
        self.statsB = StatsTracker("B")
        self.tick_count = 0
        self.last_spread_ratio: Optional[float] = None

    # ---------- measurement ----------
    def _measure_step(self):
        if self.step is None and len(self.diffs) >= 20:
            self.step = round(statistics.median(self.diffs), 8)

    def tick_interval_median(self):
        if not self.intervals:
            return None
        return statistics.median(self.intervals)

    # ---------- core ----------
    def on_tick(self, tick: Tick):
        self.tick_count += 1

        if self.prev_epoch is not None and tick.epoch >= self.prev_epoch:
            self.intervals.append(tick.epoch - self.prev_epoch)
        self.prev_epoch = tick.epoch

        self._update_trades(tick)

        if self.prev_quote is not None:
            diff = tick.quote - self.prev_quote
            d = 1 if diff > 0 else (-1 if diff < 0 else 0)
            if d != 0:
                self.diffs.append(abs(diff))
                self._measure_step()
                if d == self.cur_dir:
                    self.cur_count += 1
                else:
                    if self.cur_count > 0:
                        self.streaks[self.cur_count] += 1
                    self.cur_dir = d
                    self.cur_count = 1
                if self.cur_count == CFG.STREAK_THRESHOLD and self.step and self.step > 0:
                    self._maybe_signal(tick)
        self.prev_quote = tick.quote

    def _maybe_signal(self, tick: Tick):
        spread = 0.0
        if tick.bid is not None and tick.ask is not None:
            spread = tick.ask - tick.bid
        ratio = spread / self.step
        self.last_spread_ratio = ratio
        if ratio > CFG.MIN_SPREAD_RATIO:
            return  # honest gate: never trade when spread exceeds one step

        direction = self.cur_dir
        if self.tradeA is None:
            self.tradeA = TradeA(direction, CFG.MODE_A_STAKE, CFG.MODE_A_PAYOUT_NET,
                                 CFG.MODE_A_DURATION_TICKS, self.cur_count, ratio)
            self.statsA.opened += 1
        if self.tradeB is None:
            self.tradeB = TradeB(direction, CFG.MODE_B_STAKE_RISK, CFG.MODE_B_SL_TICKS,
                                 CFG.MODE_B_TP_TICKS, CFG.MODE_B_MAX_HOLD_TICKS,
                                 self.step, self.cur_count, ratio)
            self.statsB.opened += 1

    def _update_trades(self, tick: Tick):
        if self.tradeA is not None and self.tradeA.update(tick) == "closed":
            self.statsA.record(self.tradeA.result, self.tradeA.spread_ratio,
                               CFG.MODE_A_DURATION_TICKS)
            self.q.put_nowait(("trade", self.tradeA.to_row()))
            self.tradeA = None
        if self.tradeB is not None and self.tradeB.update(tick) == "closed":
            self.statsB.record(self.tradeB.result, self.tradeB.spread_ratio,
                               self.tradeB.ticks_held)
            self.q.put_nowait(("trade", self.tradeB.to_row()))
            self.tradeB = None

    # ---------- reporting ----------
    def stats_dict(self) -> dict:
        return {
            "status": "ok",
            "uptime_sec": int(time.time() - START_TS),
            "symbol_hint": CFG.SYMBOL_HINT,
            "ticks": self.tick_count,
            "step": self.step,
            "tick_interval_median_sec": self.tick_interval_median(),
            "last_spread_ratio": self.last_spread_ratio,
            "cost_ticks_per_round_trip": CFG.COST_TICKS_ROUND_TRIP,
            "modeA": self.statsA.dict(),
            "modeB": self.statsB.dict(),
            "streak_hist_top": dict(self.streaks.most_common(8)),
        }

    def summary_text(self) -> str:
        return ("\n".join([
            "SyntheticPulse • Step300 paper summary",
            f"ticks={self.tick_count} step={self.step} "
            f"tick_int_med={self.tick_interval_median()}s spread/step={self.last_spread_ratio}",
            self.statsA.line(),
            self.statsB.line(),
            f"streaks: " + " ".join(f"{k}:{v}" for k, v in self.streaks.most_common(6)),
        ]))


ENGINE: Optional[ScalperEngine] = None


# ============================================================
# OUTBOUND: SUPABASE + TELEGRAM
# ============================================================
async def post_supabase(session: aiohttp.ClientSession, row: dict):
    if not (CFG.SUPABASE_URL and CFG.SUPABASE_KEY):
        return
    url = CFG.SUPABASE_URL.rstrip("/") + "/rest/v1/step300_paper_trades"
    headers = {"apikey": CFG.SUPABASE_KEY,
               "Authorization": f"Bearer {CFG.SUPABASE_KEY}",
               "Content-Type": "application/json",
               "Prefer": "return=minimal"}
    async with session.post(url, json=[row], headers=headers) as r:
        if r.status >= 300:
            print("supabase insert failed:", r.status, (await r.text())[:200])


async def tg_send(session: aiohttp.ClientSession, text: str):
    if not (CFG.TG_TOKEN and CFG.TG_CHAT_ID):
        return
    url = f"https://api.telegram.org/bot{CFG.TG_TOKEN}/sendMessage"
    async with session.post(url, json={"chat_id": CFG.TG_CHAT_ID, "text": text}) as r:
        if r.status != 200:
            print("telegram send failed:", r.status, (await r.text())[:200])


def trade_text(row: dict) -> str:
    return (f"paper {row['mode']} {dir_str(row['direction'])} "
            f"pnl={row['pnl']:+.2f} hold={row['ticks_held']}t "
            f"streak={row['streak_len']} spr/step={row['spread_ratio']}")


async def reporter_loop(q: asyncio.Queue):
    async with aiohttp.ClientSession() as session:
        while True:
            kind, payload = await q.get()
            try:
                if kind == "trade":
                    await post_supabase(session, payload)
                    if CFG.TG_PER_TRADE:
                        await tg_send(session, trade_text(payload))
                elif kind == "summary":
                    await tg_send(session, payload)
            except Exception as e:
                print("reporter error:", repr(e))


async def summarizer_loop(q: asyncio.Queue):
    await asyncio.sleep(120)
    while True:
        await asyncio.sleep(max(5, CFG.TG_SUMMARY_MINUTES) * 60)
        if ENGINE is not None:
            text = ENGINE.summary_text()
            print(text, flush=True)
            await q.put(("summary", text))


# ============================================================
# DERIV WEBSOCKET
# ============================================================
async def ws_recv_json(ws, timeout: float = 20):
    msg = await asyncio.wait_for(ws.receive(), timeout=timeout)
    if msg.type == aiohttp.WSMsgType.TEXT:
        return json.loads(msg.data)
    if msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.CLOSE,
                    aiohttp.WSMsgType.CLOSING, aiohttp.WSMsgType.ERROR):
        raise ConnectionError(f"ws closed: {msg.type}")
    return None


async def recv_until(ws, types: set, timeout: float = 20):
    end = time.time() + timeout
    while True:
        rem = end - time.time()
        if rem <= 0:
            return None
        try:
            data = await ws_recv_json(ws, timeout=rem)
        except asyncio.TimeoutError:
            return None
        if data is None:
            continue
        if data.get("msg_type") in types:
            return data


async def discover_symbol(ws) -> str:
    await ws.send_str(json.dumps({"active_symbols": "brief", "product_type": "basic",
                                  "req_id": next_req_id()}))
    resp = await recv_until(ws, {"active_symbols", "error"})
    if not resp or "error" in resp:
        print("active_symbols failed -> fallback", CFG.FALLBACK_SYMBOL)
        return CFG.FALLBACK_SYMBOL
    words = CFG.SYMBOL_HINT.lower().split()
    for s in resp.get("active_symbols", []):
        name = s.get("display_name", "").lower()
        if all(w in name for w in words):
            print("symbol:", s.get("display_name"), "->", s.get("symbol"))
            return s.get("symbol")
    print("no exact match -> fallback", CFG.FALLBACK_SYMBOL)
    return CFG.FALLBACK_SYMBOL


async def fetch_payout(ws, symbol: str):
    await ws.send_str(json.dumps({
        "proposal": 1, "amount": CFG.MODE_A_STAKE, "basis": "stake",
        "contract_type": "CALL", "currency": "USD",
        "duration": CFG.MODE_A_DURATION_TICKS, "duration_unit": "t",
        "symbol": symbol, "req_id": next_req_id()}))
    resp = await recv_until(ws, {"proposal", "error"})
    if resp and "proposal" in resp:
        try:
            payout = float(resp["proposal"].get("payout", 0))
            if payout > CFG.MODE_A_STAKE:
                CFG.MODE_A_PAYOUT_NET = (payout - CFG.MODE_A_STAKE) / CFG.MODE_A_STAKE
                print(f"live payout net = {CFG.MODE_A_PAYOUT_NET:.4f}")
                return
        except (TypeError, ValueError):
            pass
    print(f"payout fetch failed -> assumed {CFG.MODE_A_PAYOUT_NET:.4f}")


async def pinger(ws):
    try:
        while True:
            await asyncio.sleep(30)
            await ws.send_str(json.dumps({"ping": next_req_id()}))
    except asyncio.CancelledError:
        pass
    except Exception:
        pass


async def stream_session(session: aiohttp.ClientSession):
    async with session.ws_connect(CFG.WS_URL, heartbeat=30) as ws:
        if CFG.DERIV_TOKEN:
            await ws.send_str(json.dumps({"authorize": CFG.DERIV_TOKEN,
                                          "req_id": next_req_id()}))
            await recv_until(ws, {"authorize", "error"})

        symbol = await discover_symbol(ws)
        await fetch_payout(ws, symbol)
        await ws.send_str(json.dumps({"ticks": symbol, "subscribe": 1,
                                      "req_id": next_req_id()}))
        print("streaming", symbol, flush=True)

        ping_task = asyncio.create_task(pinger(ws))
        try:
            while True:
                data = await ws_recv_json(ws, timeout=60)
                if data is None or data.get("msg_type") != "tick":
                    continue
                t = data.get("tick", {})
                tick = Tick(
                    quote=float(t.get("quote", 0)),
                    bid=float(t["bid"]) if t.get("bid") is not None else None,
                    ask=float(t["ask"]) if t.get("ask") is not None else None,
                    epoch=int(t.get("epoch", 0)),
                )
                ENGINE.on_tick(tick)
        finally:
            ping_task.cancel()


async def bot_loop():
    while True:
        try:
            async with aiohttp.ClientSession() as session:
                await stream_session(session)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            print("stream error:", repr(e), flush=True)
        print("reconnecting in 5s...", flush=True)
        await asyncio.sleep(5)


# ============================================================
# WEB SERVER (Render keep-alive + phone dashboard)
# ============================================================
async def health_handler(request):
    if ENGINE is None:
        return web.json_response({"status": "starting"})
    return web.json_response(ENGINE.stats_dict())


async def main():
    global ENGINE
    q = asyncio.Queue()
    ENGINE = ScalperEngine(q)

    app = web.Application()
    app.router.add_get("/health", health_handler)
    app.router.add_get("/", health_handler)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", CFG.PORT)
    await site.start()
    print(f"[boot] health on :{CFG.PORT} | hint='{CFG.SYMBOL_HINT}' "
          f"streak>={CFG.STREAK_THRESHOLD}", flush=True)

    q.put_nowait(("summary", "SyntheticPulse • Step300 paper bot ONLINE (cloud)"))
    await asyncio.gather(bot_loop(), reporter_loop(q), summarizer_loop(q))


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
