"""
Daily loss limit enforcer for tastytrade. Built for a PUBLIC repo.

Nothing sensitive is hard-coded or printed:
- credentials and the dollar limit come from GitHub Secrets (env vars)
- logs show only that the process is alive, never balances, P&L, symbols,
  the limit, live/sandbox mode, or whether the limit was hit
- optional private alerts go to your own Telegram bot (TG_TOKEN, TG_CHAT)

Required env vars: TT_SECRET, TT_REFRESH, LOSS_LIMIT_USD
Optional: TT_SANDBOX=1 (sandbox), TG_TOKEN + TG_CHAT (private alerts)
"""
import os
import sys
import json
import time
import asyncio
import urllib.parse
import urllib.request
import datetime as dt
from decimal import Decimal
from pathlib import Path
from zoneinfo import ZoneInfo

from tastytrade import Session, Account
from tastytrade.instruments import Equity, Option, Future, FutureOption
from tastytrade.order import NewOrder, OrderAction, OrderTimeInForce, OrderType

# ---------------- CONFIG ----------------
LIMIT_USD = Decimal(os.environ["LOSS_LIMIT_USD"])   # secret, not in code
AUTO_FLATTEN = True
POLL_SECONDS = 3
END_ET = dt.time(15, 55)          # exit time (ET)
HEARTBEAT_SECONDS = 1800          # "alive" line every 30 min

IS_TEST = os.environ.get("TT_SANDBOX", "0") == "1"
PROVIDER_SECRET = os.environ["TT_SECRET"]
REFRESH_TOKEN = os.environ["TT_REFRESH"]
TG_TOKEN = os.environ.get("TG_TOKEN")
TG_CHAT = os.environ.get("TG_CHAT")
# ----------------------------------------

ET = ZoneInfo("America/New_York")
STATE_FILE = Path("daily_state.json")
WORKING = {"RECEIVED", "ROUTED", "IN_FLIGHT", "LIVE", "CONTINGENT", "PARTIALLY_REMOVED"}


def log(msg):
    """Public-safe logging only."""
    print(f"{dt.datetime.now(ET):%H:%M:%S} ET | {msg}", flush=True)


def notify(msg):
    """Private alert to your own Telegram. Never raises, never logs content."""
    if not (TG_TOKEN and TG_CHAT):
        return
    try:
        data = urllib.parse.urlencode({"chat_id": TG_CHAT, "text": msg}).encode()
        urllib.request.urlopen(
            f"https://api.telegram.org/bot{TG_TOKEN}/sendMessage", data=data, timeout=10
        )
    except Exception:
        pass


def today_et() -> str:
    return dt.datetime.now(ET).date().isoformat()


async def login():
    session = Session(PROVIDER_SECRET, REFRESH_TOKEN, is_test=IS_TEST)
    accounts = await Account.get(session)
    return session, accounts[0]


async def get_nlv(session, account) -> Decimal:
    bal = await account.get_balances(session)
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
    orders = await account.get_live_orders(session)   # returns whole day, any status
    return [o for o in orders if o.status.name in WORKING]


async def cancel_opening_orders(session, account):
    n = 0
    for o in await working_orders(session, account):
        if any("OPEN" in leg.action.name for leg in o.legs):
            try:
                await account.delete_order(session, o.id)
                n += 1
            except Exception:
                pass
    if n:
        notify(f"Lockout: cancelled {n} new opening order(s).")


async def cancel_all_orders(session, account):
    for o in await working_orders(session, account):
        try:
            await account.delete_order(session, o.id)
        except Exception:
            pass


async def build_close_order(session, p):
    qty = abs(p.quantity)
    is_long = str(p.quantity_direction).lower() == "long"
    itype = str(p.instrument_type)

    if itype == "Future Option":
        inst = await FutureOption.get(session, p.symbol)
        action = OrderAction.SELL_TO_CLOSE if is_long else OrderAction.BUY_TO_CLOSE
    elif "Option" in itype:
        inst = await Option.get(session, p.symbol)
        action = OrderAction.SELL_TO_CLOSE if is_long else OrderAction.BUY_TO_CLOSE
    elif "Future" in itype:
        inst = await Future.get(session, p.symbol)
        action = OrderAction.SELL if is_long else OrderAction.BUY
    else:
        inst = await Equity.get(session, p.symbol)
        action = OrderAction.SELL if is_long else OrderAction.BUY

    return NewOrder(
        time_in_force=OrderTimeInForce.DAY,
        order_type=OrderType.MARKET,
        legs=[inst.build_leg(qty, action)],
    )


async def flatten(session, account):
    """Cancel working orders, close shorts first (keeps spreads defined-risk), then longs."""
    await cancel_all_orders(session, account)
    positions = [p for p in await account.get_positions(session) if p.quantity]
    shorts = [p for p in positions if str(p.quantity_direction).lower() == "short"]
    longs = [p for p in positions if str(p.quantity_direction).lower() != "short"]

    sent, failed = 0, 0
    for batch in (shorts, longs):
        for p in batch:
            try:
                order = await build_close_order(session, p)
                await account.place_order(session, order, dry_run=False)
                sent += 1
            except Exception as e:
                failed += 1
                notify(f"FLATTEN FAILED on {p.symbol}: {type(e).__name__}. Close it manually.")
        await asyncio.sleep(2)   # let shorts fill before longs
    notify(f"Flatten finished: {sent} close order(s) sent, {failed} failed.")


async def main():
    log("started")
    session, account = await login()
    last_login = time.time()
    state = await load_state(session, account)
    start = Decimal(state["start_nlv"])
    last_beat = time.time()

    while dt.datetime.now(ET).time() < END_ET:
        try:
            if state["date"] != today_et():
                state = await load_state(session, account)
                start = Decimal(state["start_nlv"])

            if time.time() - last_login > 600:   # fresh session every 10 min
                session, account = await login()
                last_login = time.time()

            pnl = await get_nlv(session, account) - start

            if time.time() - last_beat > HEARTBEAT_SECONDS:
                log("alive")
                last_beat = time.time()

            if pnl <= -LIMIT_USD and not state["locked"]:
                state["locked"] = True
                save_state(state)
                notify("DAILY LOSS LIMIT HIT. Lockout active; flattening.")

            if state["locked"]:
                if AUTO_FLATTEN and not state["flattened"]:
                    await flatten(session, account)
                    state["flattened"] = True
                    save_state(state)
                await cancel_opening_orders(session, account)

        except Exception as e:
            log(f"retrying ({type(e).__name__})")
            try:
                session, account = await login()
                last_login = time.time()
            except Exception:
                pass

        await asyncio.sleep(POLL_SECONDS)

    log("finished")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except Exception as e:
        log(f"stopped ({type(e).__name__})")   # no traceback, no details
        notify(f"Loss-limit script STOPPED: {type(e).__name__}. You are unprotected.")
        sys.exit(1)
