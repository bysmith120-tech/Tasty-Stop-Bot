"""
Daily loss limit enforcer for tastytrade (works with sync and async SDK versions).

- P&L = current net liq - start-of-day net liq (realized + unrealized).
- On breach: lock out, cancel working orders, flatten positions, then cancel any
  new opening order until the next trading day.
- Exits on its own at END_ET so a GitHub Actions job finishes cleanly.

Credentials come from env vars TT_SECRET and TT_REFRESH.
Sandbox/live is chosen by env var TT_SANDBOX ("1" = sandbox). Default = LIVE.
"""
import os
import json
import time
import asyncio
import inspect
import datetime as dt
from decimal import Decimal
from pathlib import Path
from zoneinfo import ZoneInfo

from tastytrade import Session, Account
from tastytrade.instruments import Equity, Option, Future
from tastytrade.order import NewOrder, OrderAction, OrderTimeInForce, OrderType

# ---------------- CONFIG ----------------
LIMIT_USD = Decimal("100")       # hard daily loss limit in dollars
LIMIT_PCT = None                 # or e.g. Decimal("0.05") for 5% of start-of-day NLV
AUTO_FLATTEN = True              # close all positions on breach
POLL_SECONDS = 3
END_ET = dt.time(15, 55)         # script exits at this ET time
HEARTBEAT_SECONDS = 300          # status line every 5 minutes

IS_TEST = os.environ.get("TT_SANDBOX", "0") == "1"
PROVIDER_SECRET = os.environ["TT_SECRET"]
REFRESH_TOKEN = os.environ["TT_REFRESH"]
# ----------------------------------------

ET = ZoneInfo("America/New_York")
STATE_FILE = Path("daily_state.json")
WORKING = {"RECEIVED", "ROUTED", "IN_FLIGHT", "LIVE", "CONTINGENT", "PARTIALLY_REMOVED"}


def log(msg):
    print(f"{dt.datetime.now(ET):%H:%M:%S} ET | {msg}", flush=True)


async def maybe(x):
    """Await x if it is awaitable (async SDK), else return it (sync SDK)."""
    return await x if inspect.isawaitable(x) else x


def today_et() -> str:
    return dt.datetime.now(ET).date().isoformat()


async def login():
    session = await maybe(Session(PROVIDER_SECRET, REFRESH_TOKEN, is_test=IS_TEST))
    accounts = await maybe(Account.get(session))
    return session, accounts[0]


async def get_nlv(session, account) -> Decimal:
    bal = await maybe(account.get_balances(session))
    return Decimal(str(bal.net_liquidating_value))


def save_state(s: dict):
    STATE_FILE.write_text(json.dumps(s))


async def load_state(session, account) -> dict:
    if STATE_FILE.exists():
        s = json.loads(STATE_FILE.read_text())
        if s.get("date") == today_et():
            return s
    s = {
        "date": today_et(),
        "start_nlv": str(await get_nlv(session, account)),
        "locked": False,
        "flattened": False,
    }
    save_state(s)
    return s


async def working_orders(session, account):
    """The live-orders endpoint returns the whole day in any status; keep working ones."""
    orders = await maybe(account.get_live_orders(session))
    return [o for o in orders if o.status.name in WORKING]


async def cancel_opening_orders(session, account):
    for o in await working_orders(session, account):
        if any("OPEN" in leg.action.name for leg in o.legs):
            try:
                await maybe(account.delete_order(session, o.id))
                log("[lockout] cancelled an opening order")
            except Exception as e:
                log(f"[lockout] cancel failed: {type(e).__name__}")


async def cancel_all_orders(session, account):
    for o in await working_orders(session, account):
        try:
            await maybe(account.delete_order(session, o.id))
        except Exception as e:
            log(f"[flatten] cancel failed: {type(e).__name__}")


async def build_close_order(session, p):
    qty = abs(p.quantity)
    is_long = str(p.quantity_direction).lower() == "long"
    itype = str(p.instrument_type)

    if "Option" in itype:
        inst = await maybe(Option.get(session, p.symbol))
        action = OrderAction.SELL_TO_CLOSE if is_long else OrderAction.BUY_TO_CLOSE
    elif "Future" in itype:
        inst = await maybe(Future.get(session, p.symbol))
        action = OrderAction.SELL if is_long else OrderAction.BUY
    else:
        inst = await maybe(Equity.get(session, p.symbol))
        action = OrderAction.SELL if is_long else OrderAction.BUY

    return NewOrder(
        time_in_force=OrderTimeInForce.DAY,
        order_type=OrderType.MARKET,
        legs=[inst.build_leg(qty, action)],
    )


async def flatten(session, account):
    """Cancel working orders, close shorts first (keeps spreads defined-risk), then longs."""
    await cancel_all_orders(session, account)
    positions = await maybe(account.get_positions(session))
    shorts = [p for p in positions if str(p.quantity_direction).lower() == "short"]
    longs = [p for p in positions if str(p.quantity_direction).lower() != "short"]

    for batch in (shorts, longs):
        for p in batch:
            try:
                order = await build_close_order(session, p)
                resp = await maybe(account.place_order(session, order, dry_run=False))
                log("[flatten] close order sent")
            except Exception as e:
                log(f"[flatten] a close FAILED ({type(e).__name__}) -> close manually")
        await asyncio.sleep(2)  # let shorts fill before longs


async def main():
    log(f"Starting | env={'SANDBOX' if IS_TEST else 'LIVE'}")
    session, account = await login()
    last_login = time.time()
    state = await load_state(session, account)
    start = Decimal(state["start_nlv"])
    limit = LIMIT_USD if LIMIT_PCT is None else start * LIMIT_PCT
    log("Started | baseline recorded | limit armed")
    last_beat = 0.0

    while dt.datetime.now(ET).time() < END_ET:
        try:
            if state["date"] != today_et():
                state = await load_state(session, account)
                start = Decimal(state["start_nlv"])
                limit = LIMIT_USD if LIMIT_PCT is None else start * LIMIT_PCT
                log("New day | baseline recorded")

            if time.time() - last_login > 600:   # fresh session every 10 min
                session, account = await login()
                last_login = time.time()

            pnl = await get_nlv(session, account) - start

            if time.time() - last_beat > HEARTBEAT_SECONDS:
                used = max(Decimal(0), -pnl) / limit * 100
                log(f"OK | limit used {used:.0f}% | locked={state['locked']}")
                last_beat = time.time()

            if pnl <= -limit and not state["locked"]:
                state["locked"] = True
                save_state(state)
                log("!!! DAILY LOSS LIMIT HIT")

            if state["locked"]:
                if AUTO_FLATTEN and not state["flattened"]:
                    await flatten(session, account)
                    state["flattened"] = True
                    save_state(state)
                await cancel_opening_orders(session, account)

        except Exception as e:
            log(f"[loop error] {type(e).__name__}")
            try:
                session, account = await login()
                last_login = time.time()
            except Exception as e2:
                log(f"[relogin failed] {type(e2).__name__}")

        await asyncio.sleep(POLL_SECONDS)

    log("Reached end of session time. Exiting.")


if __name__ == "__main__":
    asyncio.run(main())
