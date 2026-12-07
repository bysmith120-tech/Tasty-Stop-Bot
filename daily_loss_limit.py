"""
Daily loss limit enforcer for tastytrade. Built for a PUBLIC repo.

Nothing sensitive is hard-coded or printed:
- credentials and the dollar limit come from GitHub Secrets (env vars)
- logs show only that the process is alive, never balances, P&L, symbols,
  the limit, live/sandbox mode, or whether the limit was hit
- optional private alerts go to your own Telegram bot (TG_TOKEN, TG_CHAT)

Required env vars: TT_SECRET, TT_REFRESH, LOSS_LIMIT_USD, TT_ACCOUNT
  TT_ACCOUNT = the ONE account number this script may monitor and trade.
  Every other account (e.g. your IRA) is never read or touched.
Optional: DTE_CLOSE (default 21; 0 = off): options opened with MORE than this many days to expiry
          are closed (market orders) once they reach it. Runs once a day at DTE_CLOSE_TIME ET.
          EXCLUDE_DTE (default 2): UNREALIZED P&L of options with MORE than this many days to
          expiry does not count toward the daily loss limit. Realized losses always count.
          EXCLUDE_UNDERLYINGS (comma list, e.g. NVDA,XLF,GOOGL): unrealized P&L on these
          tickers (any expiry) is excluded the same way,
          FLATTEN_SKIP_DTE (default 21): with AUTO_FLATTEN on, options expiring more than this
          many days out are never closed,
          AUTO_FLATTEN=1 (also close positions on breach; default is lockout only),
          FLATTEN_SKIP (comma list of underlyings never closed, e.g. NVDA,XLF,GOOGL),
          TT_SANDBOX=1 (sandbox), TG_TOKEN + TG_CHAT (private alerts)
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
LIMIT_USD = Decimal(os.environ["LOSS_LIMIT_USD"].strip())   # secret, not in code
AUTO_FLATTEN = os.environ.get("AUTO_FLATTEN", "0") == "1"   # default OFF: lock out new opens only
POLL_SECONDS = 3
END_ET = dt.time(15, 55)          # exit time (ET)
MAX_RUN_SECONDS = 5 * 3600 + 45 * 60   # stay under the 6-hour GitHub job limit; a 2nd run takes over
HEARTBEAT_SECONDS = 1800          # "alive" line every 30 min

IS_TEST = os.environ.get("TT_SANDBOX", "0") == "1"
PROVIDER_SECRET = os.environ["TT_SECRET"]
REFRESH_TOKEN = os.environ["TT_REFRESH"]
ACCOUNT_NUMBER = os.environ["TT_ACCOUNT"].strip()
EXCLUDE_DTE = int(os.environ.get("EXCLUDE_DTE", "").strip() or 2)
EXCLUDE = {x.strip().upper() for x in os.environ.get("EXCLUDE_UNDERLYINGS", "").split(",") if x.strip()}
DTE_CLOSE = int(os.environ.get("DTE_CLOSE", "").strip() or 21)
DTE_CLOSE_TIME = dt.time(15, 0)   # ET, once per day
FLATTEN_SKIP_DTE = int(os.environ.get("FLATTEN_SKIP_DTE", "").strip() or 21)
FLATTEN_SKIP = {x.strip().upper() for x in os.environ.get("FLATTEN_SKIP", "").split(",") if x.strip()}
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
    match = [a for a in accounts if a.account_number == ACCOUNT_NUMBER]
    if not match:
        raise RuntimeError("account not found")   # never fall back to another account
    return session, match[0]


async def get_nlv(session, account) -> Decimal:
    bal = await account.get_balances(session)
    return Decimal(str(bal.net_liquidating_value))


async def baseline_nlv(session, account) -> Decimal:
    """Start-of-day net liq = previous end-of-day snapshot. Stateless, so a restart or a
    late start does not reset the baseline. Falls back to the current value."""
    try:
        today = dt.datetime.now(ET).date()
        snaps = await account.get_balance_snapshots(
            session, start_date=today - dt.timedelta(days=10), time_of_day="EOD"
        )
        prior = [x for x in snaps if x.snapshot_date < today]
        if prior:
            latest = max(prior, key=lambda x: x.snapshot_date)
            return Decimal(str(latest.net_liquidating_value))
    except Exception:
        pass
    return await get_nlv(session, account)


def _signed_qty(p) -> Decimal:
    q = Decimal(str(abs(p.quantity)))
    return -q if str(p.quantity_direction).lower() == "short" else q


def _mark(p):
    m = p.mark_price if p.mark_price is not None else p.close_price
    return None if m is None else Decimal(str(m))


_DTE_CACHE = {}


async def is_excluded(session, p) -> bool:
    """True if this position's UNREALIZED P&L should not count toward the daily limit."""
    if (p.underlying_symbol or p.symbol).upper() in EXCLUDE:
        return True
    if "Option" not in str(p.instrument_type):
        return False
    key = (p.symbol, today_et())
    if key not in _DTE_CACHE:
        _DTE_CACHE[key] = await days_to_expiry(session, p)
    d = _DTE_CACHE[key]
    return d is not None and d > EXCLUDE_DTE


async def excluded_unrealized(session, account) -> Decimal:
    """Unrealized P&L today of excluded positions: qty * (mark - starting price) * multiplier.
    Starting price = entry price if opened today, else the previous close. Positions that
    have been closed drop out automatically, so their realized result counts."""
    today = dt.datetime.now(ET).date()
    total = Decimal(0)
    for p in await account.get_positions(session, include_marks=True):
        if not p.quantity or not await is_excluded(session, p):
            continue
        mark = _mark(p)
        opened_today = bool(p.created_at) and p.created_at.astimezone(ET).date() == today
        start = p.average_open_price if opened_today else p.close_price
        if mark is None or start is None:
            continue
        total += _signed_qty(p) * (mark - Decimal(str(start))) * Decimal(str(p.multiplier or 1))
    return total


def save_state(s: dict):
    STATE_FILE.write_text(json.dumps(s))


async def load_state(session, account) -> dict:
    if STATE_FILE.exists():
        s = json.loads(STATE_FILE.read_text())
        if s.get("date") == today_et():
            return s
    s = {
        "date": today_et(),
        "start_nlv": str(await baseline_nlv(session, account)),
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


async def days_to_expiry(session, p):
    """Calendar days until expiration for an option position, else None."""
    exp = p.expires_at
    if exp is None and "Option" in str(p.instrument_type):
        try:
            if str(p.instrument_type) == "Future Option":
                exp = (await FutureOption.get(session, p.symbol)).expiration_date
            else:
                exp = (await Option.get(session, p.symbol)).expiration_date
        except Exception:
            return None
    if exp is None:
        return None
    d = exp.date() if hasattr(exp, "date") else exp
    return (d - dt.datetime.now(ET).date()).days


async def keep_open(session, p) -> bool:
    """True if this position must NOT be closed by flatten."""
    if (p.underlying_symbol or p.symbol).upper() in FLATTEN_SKIP:
        return True
    d = await days_to_expiry(session, p)
    return d is not None and d > FLATTEN_SKIP_DTE


async def close_positions(session, account, positions, label):
    """Market-close the given positions: shorts first (keeps spreads defined-risk), then longs."""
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
                notify(f"{label} FAILED on {p.symbol}: {type(e).__name__}. Close it manually.")
        await asyncio.sleep(2)   # let shorts fill before longs
    notify(f"{label} finished: {sent} close order(s) sent, {failed} failed.")


async def flatten(session, account):
    """Cancel working orders, then close everything except protected positions."""
    await cancel_all_orders(session, account)
    positions = []
    for p in await account.get_positions(session):
        if p.quantity and not await keep_open(session, p):
            positions.append(p)
    await close_positions(session, account, positions, "Flatten")


async def close_at_dte(session, account):
    """Close options that were opened with more than DTE_CLOSE days to expiry and have
    now reached DTE_CLOSE. Short-dated trades (e.g. 1DTE) are never touched by this rule."""
    today = dt.datetime.now(ET).date()
    due = []
    for p in await account.get_positions(session):
        if not p.quantity or "Option" not in str(p.instrument_type):
            continue
        d = await days_to_expiry(session, p)
        if d is None or d > DTE_CLOSE or d < 0:
            continue
        opened = p.created_at.astimezone(ET).date() if p.created_at else today
        opened_dte = d + (today - opened).days
        if opened_dte > DTE_CLOSE:
            due.append(p)
    if due:
        await close_positions(session, account, due, f"{DTE_CLOSE}-DTE close")


async def main():
    log("started")
    session, account = await login()
    last_login = time.time()
    state = await load_state(session, account)
    start = Decimal(state["start_nlv"])
    last_beat = time.time()
    t0 = time.time()

    while dt.datetime.now(ET).time() < END_ET and time.time() - t0 < MAX_RUN_SECONDS:
        try:
            if state["date"] != today_et():
                state = await load_state(session, account)
                start = Decimal(state["start_nlv"])

            if time.time() - last_login > 600:   # fresh session every 10 min
                session, account = await login()
                last_login = time.time()

            pnl = await get_nlv(session, account) - start
            pnl -= await excluded_unrealized(session, account)

            if time.time() - last_beat > HEARTBEAT_SECONDS:
                log("alive")
                last_beat = time.time()

            if (DTE_CLOSE > 0 and not state.get("dte_done")
                    and dt.datetime.now(ET).time() >= DTE_CLOSE_TIME):
                state["dte_done"] = True
                save_state(state)
                await close_at_dte(session, account)

            if pnl <= -LIMIT_USD and not state["locked"]:
                state["locked"] = True
                save_state(state)
                notify("DAILY LOSS LIMIT HIT. New opening orders will be cancelled for the rest of the day."
                       + (" Flattening." if AUTO_FLATTEN else " Open positions left alone."))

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
