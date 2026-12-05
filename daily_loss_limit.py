"""
Daily loss limit enforcer for tastytrade.

- Tracks P&L as (current net liq - start-of-day net liq), so realized + unrealized.
- On breach: locks out, flattens all positions, then cancels any new opening
  order for the rest of the day.
- Resets automatically at the start of the next ET trading day.

pip install tastytrade
Run it somewhere always-on (VPS / Raspberry Pi). Test with IS_TEST = False first.
"""
import json
import time
import datetime as dt
from decimal import Decimal
from pathlib import Path
from zoneinfo import ZoneInfo

from tastytrade import Session, Account
from tastytrade.instruments import Equity, Option, Future
from tastytrade.order import NewOrder, OrderAction, OrderTimeInForce, OrderType

# ---------------- CONFIG ----------------
import os
PROVIDER_SECRET = os.environ["TT_SECRET"]    # GitHub secret / env var
REFRESH_TOKEN = os.environ["TT_REFRESH"]     # GitHub secret / env var
IS_TEST = True                     # True = sandbox. Flip to False for live.

LIMIT_USD = Decimal("100")          # hard $ limit, or set LIMIT_PCT instead
LIMIT_PCT = None                   # e.g. Decimal("0.025") for 2.5% of start-of-day NLV
AUTO_FLATTEN = True                # close all positions on breach
POLL_SECONDS = 3

ET = ZoneInfo("America/New_York")
STATE_FILE = Path("daily_state.json")
# ----------------------------------------


def today_et() -> str:
    return dt.datetime.now(ET).date().isoformat()


def login():
    session = Session(PROVIDER_SECRET, REFRESH_TOKEN, is_test=IS_TEST)
    account = Account.get(session)[0]
    return session, account


def get_nlv(session, account) -> Decimal:
    return account.get_balances(session).net_liquidating_value


def load_state(session, account) -> dict:
    """Load today's state, or create it (start-of-day NLV, lockout cleared)."""
    if STATE_FILE.exists():
        s = json.loads(STATE_FILE.read_text())
        if s.get("date") == today_et():
            return s
    s = {
        "date": today_et(),
        "start_nlv": str(get_nlv(session, account)),
        "locked": False,
        "flattened": False,
    }
    save_state(s)
    return s


def save_state(s: dict):
    STATE_FILE.write_text(json.dumps(s))


WORKING = {"RECEIVED", "ROUTED", "IN_FLIGHT", "LIVE", "CONTINGENT", "PARTIALLY_REMOVED"}


def working_orders(session, account):
    """Live-orders endpoint now returns the whole day in any status; keep only working ones."""
    return [o for o in account.get_live_orders(session) if o.status.name in WORKING]


def cancel_opening_orders(session, account):
    for o in working_orders(session, account):
        if any("OPEN" in leg.action.name for leg in o.legs):
            try:
                account.delete_order(session, o.id)
                print(f"[lockout] cancelled opening order {o.id}")
            except Exception as e:
                print(f"[lockout] cancel failed {o.id}: {e}")


def cancel_all_orders(session, account):
    for o in working_orders(session, account):
        try:
            account.delete_order(session, o.id)
        except Exception as e:
            print(f"[flatten] cancel failed {o.id}: {e}")


def build_close_order(session, p):
    """Single-leg market order closing one position."""
    qty = abs(p.quantity)
    is_long = str(p.quantity_direction).lower() == "long"
    itype = str(p.instrument_type)

    if "Option" in itype:
        inst = Option.get(session, p.symbol)
        action = OrderAction.SELL_TO_CLOSE if is_long else OrderAction.BUY_TO_CLOSE
    elif "Future" in itype:
        inst = Future.get(session, p.symbol)
        action = OrderAction.SELL if is_long else OrderAction.BUY
    else:
        inst = Equity.get(session, p.symbol)
        action = OrderAction.SELL if is_long else OrderAction.BUY

    leg = inst.build_leg(qty, action)
    return NewOrder(
        time_in_force=OrderTimeInForce.DAY,
        order_type=OrderType.MARKET,
        legs=[leg],
    )


def flatten(session, account):
    """Cancel working orders, then close shorts first (frees margin, keeps
    spreads defined-risk), then longs."""
    cancel_all_orders(session, account)
    positions = account.get_positions(session)
    shorts = [p for p in positions if str(p.quantity_direction).lower() == "short"]
    longs = [p for p in positions if str(p.quantity_direction).lower() != "short"]

    for batch in (shorts, longs):
        for p in batch:
            try:
                order = build_close_order(session, p)
                resp = account.place_order(session, order, dry_run=False)
                print(f"[flatten] closing {p.symbol} x{abs(p.quantity)}: {resp.order.status}")
            except Exception as e:
                print(f"[flatten] FAILED {p.symbol}: {e}  -> close manually")
        time.sleep(2)  # let shorts fill before sending longs


def main():
    session, account = login()
    state = load_state(session, account)
    start = Decimal(state["start_nlv"])
    limit = LIMIT_USD if LIMIT_PCT is None else start * LIMIT_PCT
    print(f"Start NLV {start}  |  daily loss limit ${limit}")

    last_login = time.time()
    while True:
        try:
            # new ET day -> reset state
            if state["date"] != today_et():
                state = load_state(session, account)
                start = Decimal(state["start_nlv"])
                limit = LIMIT_USD if LIMIT_PCT is None else start * LIMIT_PCT
                print(f"New day. Start NLV {start}  |  limit ${limit}")

            # refresh session periodically
            if time.time() - last_login > 12 * 3600:
                session, account = login()
                last_login = time.time()

            pnl = get_nlv(session, account) - start

            if pnl <= -limit and not state["locked"]:
                state["locked"] = True
                save_state(state)
                print(f"!!! DAILY LOSS LIMIT HIT: P&L {pnl}  at {dt.datetime.now(ET)}")

            if state["locked"]:
                if AUTO_FLATTEN and not state["flattened"]:
                    flatten(session, account)
                    state["flattened"] = True
                    save_state(state)
                cancel_opening_orders(session, account)

        except Exception as e:
            print(f"[loop error] {e}")
            try:
                session, account = login()
                last_login = time.time()
            except Exception as e2:
                print(f"[relogin failed] {e2}")

        time.sleep(POLL_SECONDS)


if __name__ == "__main__":
    main()
