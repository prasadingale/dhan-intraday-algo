# ─────────────────────────────────────────────────────────────────────────────
#  main.py  —  The 24/7 loop controller that connects everything
#
#  Two modes:
#    python main.py              → Single run (Phase 1 + Phase 2, then exit)
#    python main.py --scheduler  → Daily auto-run (Mon–Fri, skip holidays)
#
#  Flow per trading day:
#    1. Auto-login → get fresh Dhan access token
#    2. Wait until ALGO_START_TIME
#    3. Run screener → get top mover(s)
#    4. Check signal (VWT + Supertrend)
#    5. If signal → place MARKET entry order
#    6. Get actual fill price → recalculate SL/TP
#    7. Start WebSocket monitor → live tick SL/TP management
#    8. At MARKET_EXIT_TIME → force exit anything still open
#    9. Phase 2 (afternoon) if enabled
#   10. Daily summary → Telegram
# ─────────────────────────────────────────────────────────────────────────────

import sys
import os
import time
import subprocess
import builtins
import functools
from dataclasses import dataclass
from datetime import datetime, date, timedelta

# ── Fix Windows terminal — force UTF-8 and unbuffered output ─────────────────
if sys.platform == "win32":
    try:
        sys.stdout.reconfigure(encoding='utf-8', errors='replace')
        sys.stderr.reconfigure(encoding='utf-8', errors='replace')
    except AttributeError:
        pass

# Make sure we run from the correct directory
os.chdir(os.path.dirname(os.path.abspath(__file__)))

# ── File logging: mirror stdout/stderr to logs/YYYY-MM-DD.log ────────────────
import broker_client
broker_client.setup_file_logging()

# ── Auto-login: load token ───────────────────────────────────────────────────
token = broker_client.load_token(check_expiry=True)
if not token:
    print("  No valid saved token found (or token expired) — generating now...")
    token = broker_client.generate_token()
    if not token:
        raise RuntimeError("❌ Could not get access token. Check TOTP secret and PIN.")

import config
import strategy


# ─── STARTUP CHECKS ──────────────────────────────────────────────────────────

print(f"\n{'─'*64}")
print(f"  STARTUP CHECKS")
print(f"{'─'*64}")

broker_client.merge_pending_files()

if broker_client.is_trades_csv_writable():
    print(f"[OK] trades.csv is writable — ready to log new trades.")
else:
    print(f"\n  ⚠️  ⚠️  ⚠️   WARNING: trades.csv IS LOCKED   ⚠️  ⚠️  ⚠️")
    print(f"  Something else has the file open (most likely Excel).")
    print(f"  CLOSE IT NOW — otherwise every trade today will end up in a")
    print(f"  trades_pending_*.csv fallback file and you'll have to merge")
    print(f"  them manually (or wait for the next startup auto-merge).")
    print(f"  ⚠️  ⚠️  ⚠️                                  ⚠️  ⚠️  ⚠️\n")

print(f"{'─'*64}\n")


# ─── POSITION TRACKER ─────────────────────────────────────────────────────────

active_positions: list[dict] = []


# ─── PHASE CONFIG ─────────────────────────────────────────────────────────────

@dataclass(frozen=True)
class PhaseConfig:
    start_time: str
    max_entry_time: str
    paper_trading: bool
    is_phase2: bool = False


# ─── HELPERS ──────────────────────────────────────────────────────────────────

def _now_str() -> str:
    return datetime.now().strftime("%H:%M:%S")

def _current_time() -> datetime:
    return datetime.now()

def _parse_time(t_str: str) -> datetime:
    t = datetime.strptime(t_str, "%H:%M")
    return _current_time().replace(hour=t.hour, minute=t.minute, second=0, microsecond=0)


# ─── WAIT FOR START TIME ──────────────────────────────────────────────────────

def wait_for_start(phase_cfg: PhaseConfig):
    target = _parse_time(phase_cfg.start_time)
    now    = _current_time()

    if now >= target:
        print(f"  ⏰ Already past {phase_cfg.start_time} — starting immediately.")
        return

    wait_secs = (target - now).total_seconds()
    print(f"\n  ⏳ Waiting until {phase_cfg.start_time}...")
    print(f"     Now     : {now.strftime('%H:%M:%S')}")
    print(f"     Waiting : {int(wait_secs // 60)}m {int(wait_secs % 60)}s\n")

    while _current_time() < target:
        time.sleep(5)

    print(f"  🟢 [{_now_str()}] Start time reached.\n")


# ─── ENTRY PHASE ──────────────────────────────────────────────────────────────

def run_entries(phase_cfg: PhaseConfig):
    print(f"\n{'═'*64}")
    print(f"  ENTRY PHASE  [{_now_str()}]")
    print(f"  Entry window : {phase_cfg.start_time} → {phase_cfg.max_entry_time}")
    print(f"{'═'*64}")

    max_entry_dt = _parse_time(phase_cfg.max_entry_time)

    while _current_time() < max_entry_dt:
        print(f"\n  📡 [{_now_str()}] Scanning for qualified movers...")
        stocks = broker_client.get_top_movers()

        tradeable = []
        if stocks:
            print("\n  🔍 Pass 1: checking signals for all qualifying stocks...")
            for stock in stocks:
                symbol      = stock["symbol"]
                security_id = stock["security_id"]

                signal, signal_ltp = strategy.get_signal(security_id)
                if signal == "NO SIGNAL":
                    print(f"  ⏭️  [{symbol}] No signal — skipping.")
                    continue

                stock["signal"] = signal
                stock["signal_ltp"] = signal_ltp
                tradeable.append(stock)

        if not tradeable:
            remaining_secs = (max_entry_dt - _current_time()).total_seconds()
            if remaining_secs > 60:
                print(f"  ⏳ No tradeable signals yet. Rescanning in 60s (window open for another {int(remaining_secs // 60)}m {int(remaining_secs % 60)}s)...")
                time.sleep(60)
                continue
            else:
                print(f"\n  ⏰ [{_now_str()}] Entry window closed ({phase_cfg.max_entry_time}). No positions entered.")
                return None

        # ── PASS 2: Capital allocation & entry order placement ──────────────
        num_stocks = len(tradeable)

        if num_stocks == 1:
            per_stock_loss   = config.SINGLE_STOCK_LOSS_LIMIT
            per_stock_target = config.SINGLE_STOCK_TARGET
        else:
            per_stock_loss   = config.DAILY_LOSS_LIMIT / num_stocks
            per_stock_target = config.DAILY_TARGET      / num_stocks

        print(f"\n  📊 Pass 2: {num_stocks} stock(s) will be traded")
        print(f"  ├─ Capital per stock    : ₹{config.DEPLOYED_CAPITAL / num_stocks:,.0f}")
        print(f"  ├─ Buying power / stock : ₹{(config.DEPLOYED_CAPITAL / num_stocks) * config.LEVERAGE:,.0f}")
        print(f"  ├─ Per-stock loss limit : ₹{per_stock_loss:.0f}  {'(single stock mode)' if num_stocks == 1 else '(split mode)'}")
        print(f"  └─ Per-stock target     : ₹{per_stock_target:.0f}\n")

        for stock in tradeable:
            symbol      = stock["symbol"]
            security_id = stock["security_id"]
            signal      = stock["signal"]

            if _current_time() >= max_entry_dt:
                print(f"  ⚠️  [{symbol}] MAX_ENTRY_TIME reached — no more entries.")
                break

            ltp = broker_client.get_ltp(security_id)
            if ltp is None:
                fallback_ltp = stock.get("signal_ltp") or stock.get("ltp")
                if fallback_ltp:
                    ltp = float(fallback_ltp)
                    print(f"  ⚠️  [{symbol}] Marketfeed LTP unavailable — using fallback LTP ₹{ltp}")
                else:
                    print(f"  ❌ [{symbol}] Could not fetch LTP — skipping.\n")
                    continue

            qty = broker_client.calculate_quantity(ltp, num_stocks)

            sl_price, tgt_price = broker_client.calculate_sl_target(
                signal, ltp, qty, per_stock_loss, per_stock_target
            )

            buying_power = qty * ltp
            sl_pct       = (abs(ltp - sl_price)  / ltp) * 100
            tgt_pct      = (abs(tgt_price - ltp) / ltp) * 100

            print(f"  📌 [{symbol}] Signal: {signal} | LTP: ₹{ltp} | Qty: {qty}")
            print(f"     Buying power : ₹{buying_power:,.0f}")
            print(f"     SL           : ₹{sl_price}  ({sl_pct:.2f}%  = ₹{per_stock_loss:.0f} risk)")
            print(f"     Target       : ₹{tgt_price}  ({tgt_pct:.2f}% = ₹{per_stock_target:.0f} reward)")
            print(f"     Risk:Reward  : 1:{per_stock_target/per_stock_loss:.1f}")

            order_id = broker_client.place_market_order(security_id, signal, qty)

            if not order_id:
                print(f"  ❌ [{symbol}] Entry order failed.\n")
                continue

            broker_client.notify_entry(
                symbol       = symbol,
                signal       = signal,
                entry_price  = ltp,
                qty          = qty,
                sl           = sl_price,
                target       = tgt_price,
            )

            position = {
                "symbol"       : symbol,
                "security_id"  : security_id,
                "order_id"     : order_id,
                "signal"       : signal,
                "entry_price"  : ltp,
                "quantity"     : qty,
                "sl_price"     : sl_price,
                "target_price" : tgt_price,
                "last_ltp"     : ltp,
                "pnl"          : 0.0,
                "status"       : "FILLED",
                "paper"        : phase_cfg.paper_trading,
                "phase2"       : phase_cfg.is_phase2,
            }
            active_positions.append(position)
            print()

        if not active_positions:
            print("  ⚠️  No positions entered. Retrying next scan...")
            time.sleep(60)
            continue

        print(f"  ✅ {len(active_positions)} position(s) entered.")
        print(f"  🔄 Fetching actual fill prices...\n")

        time.sleep(2)

        monitor = broker_client.TickMonitor(active_positions)

        for p in active_positions:
            fill_price = broker_client.get_order_fill_price(p["order_id"], ltp_fallback=p["entry_price"])
            if fill_price:
                monitor.update_position_entry(p["security_id"], fill_price)
            else:
                print(f"  ⚠️  [{p['symbol']}] Could not confirm fill — using LTP estimate ₹{p['entry_price']}")

        return monitor

    print(f"\n  ⏰ [{_now_str()}] Entry window closed ({phase_cfg.max_entry_time}). No positions entered.")
    return None


# ─── MONITOR PHASE ────────────────────────────────────────────────────────────

def run_monitor(monitor: broker_client.TickMonitor):
    print(f"\n{'═'*64}")
    print(f"  MONITOR PHASE  [{_now_str()}]")
    print(f"  WebSocket live tick monitoring — SL/TP managed by us")
    print(f"{'═'*64}\n")

    monitor.start()

    exit_time = _parse_time(config.MARKET_EXIT_TIME)

    while not monitor._done_event.is_set():
        if _current_time() >= exit_time:
            print(f"\n  ⏰ [{_now_str()}] {config.MARKET_EXIT_TIME} reached — force exiting all.")
            monitor.force_exit_all()
            break
        time.sleep(5)

    monitor.wait()
    print(f"\n  ✅ [{_now_str()}] Algo complete.\n")


# ─── SINGLE PHASE RUNNER ─────────────────────────────────────────────────────

def _run_single_phase(phase_label: str, phase_cfg: PhaseConfig):
    print(f"\n{'█'*64}")
    print(f"  ◆ {phase_label}")
    print(f"  Entry window : {phase_cfg.start_time} → {phase_cfg.max_entry_time}")
    print(f"  Mode         : {'📋 PAPER' if phase_cfg.paper_trading else '🚀 LIVE'}")
    print(f"{'█'*64}")

    original_paper = config.PAPER_TRADING
    config.PAPER_TRADING = phase_cfg.paper_trading

    try:
        active_positions.clear()
        wait_for_start(phase_cfg)
        monitor = run_entries(phase_cfg)

        if not active_positions:
            print(f"  ℹ️  [{phase_label}] No positions entered. Skipping monitor.\n")
            return

        run_monitor(monitor)
    finally:
        config.PAPER_TRADING = original_paper


# ─── MAIN (single run) ───────────────────────────────────────────────────────

def main():
    print("\n" + "═"*64)
    mode_tag = "  📋 [PAPER TRADING MODE — NO REAL ORDERS]" if config.PAPER_TRADING else "  🚀  LIVE TRADING MODE"
    print(f"  DHAN INTRADAY ALGO  —  MARKET ORDER + WEBSOCKET MODE")
    print(mode_tag)
    print("═"*64)
    print(f"  Capital         : ₹{config.DEPLOYED_CAPITAL:,}")
    print(f"  Leverage        : {config.LEVERAGE}x")
    print(f"  Buying power    : ₹{config.DEPLOYED_CAPITAL * config.LEVERAGE:,}")

    mode = config.SCREENER_MODE.upper()
    if mode == "GAINERS":
        stocks_label = f"{config.NUM_GAINERS} gainer(s) — LONG trades"
    elif mode == "LOSERS":
        stocks_label = f"{config.NUM_LOSERS} loser(s) — SHORT trades"
    else:
        stocks_label = f"{config.NUM_GAINERS} gainer(s) + {config.NUM_LOSERS} loser(s)"

    print(f"  Stocks          : {stocks_label}")
    print(f"  Daily Loss Limit: ₹{config.DAILY_LOSS_LIMIT:,}")
    print(f"  Daily Target    : ₹{config.DAILY_TARGET:,}")
    print(f"  Phase 1 window  : {config.ALGO_START_TIME} → {config.MAX_ENTRY_TIME}")
    if config.SECOND_PHASE_ENABLED:
        p2_mode = "PAPER" if config.SECOND_PHASE_PAPER_TRADING else "LIVE"
        print(f"  Phase 2 window  : {config.SECOND_PHASE_START_TIME} → {config.SECOND_PHASE_MAX_ENTRY_TIME}  ({p2_mode}) — runs after phase 1, regardless of P&L")
    else:
        print(f"  Phase 2         : DISABLED")
    print(f"  Force exit at   : {config.MARKET_EXIT_TIME}")
    print(f"  Order type      : MARKET (SL/TP via WebSocket — we control it)")
    print("═"*64 + "\n")

    # ── Phase configs ────────────────────────────────────────────────────────
    phase1_cfg = PhaseConfig(
        start_time     = config.ALGO_START_TIME,
        max_entry_time = config.MAX_ENTRY_TIME,
        paper_trading  = config.PAPER_TRADING,
        is_phase2      = False,
    )
    phase2_cfg = PhaseConfig(
        start_time     = config.SECOND_PHASE_START_TIME,
        max_entry_time = config.SECOND_PHASE_MAX_ENTRY_TIME,
        paper_trading  = config.SECOND_PHASE_PAPER_TRADING,
        is_phase2      = True,
    )

    # ── PHASE 1 ──────────────────────────────────────────────────────────────
    _run_single_phase("PHASE 1 (morning)", phase1_cfg)

    # ── PHASE 2 DECISION ─────────────────────────────────────────────────────
    phase1_pnl = broker_client.today_gross_pnl()

    print(f"\n{'─'*64}")
    print(f"  PHASE 1 DONE  —  Net P&L today: ₹{phase1_pnl:+.2f}")
    print(f"{'─'*64}")

    if not config.SECOND_PHASE_ENABLED:
        print("  ℹ️  Phase 2 disabled in config.SECOND_PHASE_ENABLED.")
    elif _current_time() >= _parse_time(config.SECOND_PHASE_MAX_ENTRY_TIME):
        print(f"  ⚠️  Phase 1 ran past phase 2 entry window "
              f"({config.SECOND_PHASE_MAX_ENTRY_TIME}) — skipping phase 2.")
    else:
        print(f"  🔁 Starting PHASE 2 (afternoon session).")
        _run_single_phase("PHASE 2 (afternoon)", phase2_cfg)

    # ── Daily Summary ────────────────────────────────────────────────────────
    try:
        today_trades = broker_client.get_today_trades()
        broker_client.notify_daily_summary(today_trades)
    except Exception as e:
        print(f"  ⚠️  Daily summary failed: {e}")


# ─── SCHEDULER (24/7 loop) ───────────────────────────────────────────────────

def scheduler():
    """Runs the algo daily Mon–Fri, skips NSE holidays. Run once on VPS."""
    # Force unbuffered output for PowerShell
    _print = builtins.print
    builtins.print = functools.partial(_print, flush=True)

    print("-"*60)
    print("  [CAL] DHAN ALGO SCHEDULER — Running forever")
    print("  Runs Mon-Fri, skips NSE holidays")
    print("  Press Ctrl+C to stop")
    print("-"*60)

    while True:
        today = date.today()
        now   = datetime.now()

        if not broker_client.is_trading_day(today):
            next_day = broker_client.next_trading_day(today)
            print(f"\n  [PAUSE]  Today ({today.strftime('%A %d-%b')}) is not a trading day.")
            print(f"  [WAIT] Next trading day: {next_day.strftime('%A %d-%b-%Y')}")
            secs = _seconds_until(0, 1)
            print(f"  [SLEEP] Sleeping {int(secs//3600)}h {int((secs%3600)//60)}m until midnight...")
            time.sleep(secs)
            continue

        # Ensure fresh/valid access token (respects Dhan's 2-minute regeneration rate limit)
        t = broker_client.load_token(check_expiry=True)
        if not t:
            print(f"  [TOKEN] Generating fresh Dhan access token...")
            t = broker_client.generate_token()
            if not t:
                print("  [ERROR] Could not get valid access token — retrying in 60s")
                time.sleep(60)
                continue
        else:
            print("  [TOKEN] Saved access token is active and valid.")

        # Read start time from config
        _t = config.ALGO_START_TIME.split(":")
        start_hour, start_min = int(_t[0]), int(_t[1])
        now   = datetime.now()
        today = date.today()

        start_dt = now.replace(hour=start_hour, minute=start_min, second=0, microsecond=0)
        end_dt   = now.replace(hour=15, minute=30, second=0, microsecond=0)

        if now < start_dt:
            secs = (start_dt - now).total_seconds()
            print(f"\n  [WAIT] Trading day. Waiting until {start_hour}:{start_min:02d}...")
            print(f"  [SLEEP] Sleeping {int(secs//3600)}h {int((secs%3600)//60)}m {int(secs%60)}s")
            time.sleep(secs)
            _run_algo_subprocess()

        elif now < end_dt:
            print(f"\n  [TIME] Already past {start_hour}:{start_min:02d} — running algo now...")
            _run_algo_subprocess()

        else:
            print(f"\n  [CLOSED] Market closed for today ({today.strftime('%d-%b-%Y')})")

        # Sleep until next trading day
        next_day = broker_client.next_trading_day(today)
        print(f"\n  [OK] Done for today. Next trading day: {next_day.strftime('%A %d-%b-%Y')}")

        next_run = datetime.combine(next_day, datetime.min.time()).replace(
            hour=start_hour, minute=start_min
        )
        secs = (next_run - datetime.now()).total_seconds()

        if secs <= 0:
            next_day = broker_client.next_trading_day(next_day)
            next_run = datetime.combine(next_day, datetime.min.time()).replace(
                hour=start_hour, minute=start_min
            )
            secs = (next_run - datetime.now()).total_seconds()

        hours = int(secs // 3600)
        mins  = int((secs % 3600) // 60)
        print(f"  [SLEEP] Sleeping until {next_run.strftime('%d-%b %H:%M')}  ({hours}h {mins}m)")
        time.sleep(secs)


def _run_algo_subprocess():
    """Runs main.py in a subprocess for clean isolation."""
    print(f"\n{'='*60}")
    print(f"  [START] Starting algo — {datetime.now().strftime('%d-%b-%Y %H:%M:%S')}")
    print(f"{'='*60}\n")

    result = subprocess.run(
        [sys.executable, "main.py"],
        cwd=os.path.dirname(os.path.abspath(__file__))
    )

    print(f"\n  [OK] Algo finished — exit code: {result.returncode}")


def _seconds_until(hour: int, minute: int) -> float:
    now = datetime.now()
    target = now.replace(hour=hour, minute=minute, second=0, microsecond=0)
    if target <= now:
        target = target + timedelta(days=1)
    return (target - now).total_seconds()


# ─── ENTRY POINT ──────────────────────────────────────────────────────────────

if __name__ == "__main__":
    if "--scheduler" in sys.argv:
        try:
            scheduler()
        except KeyboardInterrupt:
            print("\n\n  [STOP] Scheduler stopped by user.")
    else:
        main()

