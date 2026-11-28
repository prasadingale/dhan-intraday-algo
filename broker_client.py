# ─────────────────────────────────────────────────────────────────────────────
#  broker_client.py  —  Broker-specific wrapper (login, place_order, get_ltp)
#
#  Everything that talks to Dhan's API lives here:
#    • Auto-login (TOTP token generation)
#    • Dhan SDK connection
#    • Order placement (entry / exit)
#    • LTP fetching (single + batch)
#    • Quantity & SL/TP calculation
#    • Screener (NSE top movers)
#    • WebSocket tick monitor
#    • Trade logging
#    • Telegram notifications
#    • Daily log file mirroring
#
#  strategy.py should NEVER import this file — it stays pure math.
#  main.py imports both and connects them.
# ─────────────────────────────────────────────────────────────────────────────

import csv
import glob
import json
import os
import ssl
import struct
import sys
import threading
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime

import pyotp
import requests
import pandas as pd
import websocket
from dhanhq import dhanhq

import config


# ═══════════════════════════════════════════════════════════════════════════════
#  SECTION 1: AUTO-LOGIN (Token Generation)
# ═══════════════════════════════════════════════════════════════════════════════

MAX_LOGIN_ATTEMPTS = 5
REQUEST_TIMEOUT    = 30
RETRY_GAP          = 10


def generate_token() -> str | None:
    """
    Generates a fresh Dhan access token using TOTP.
    Saves it to data/access_token.txt.
    Returns the token string, or None on failure.

    Retries on ALL failures (including 'Invalid TOTP') because
    TOTP codes rotate every 30 seconds — a retry after a short
    wait will use a fresh code and often succeed.
    """
    for attempt in range(1, MAX_LOGIN_ATTEMPTS + 1):
        try:
            totp        = pyotp.TOTP(config.TOTP_SECRET)

            # Wait if we're within 2 seconds of a TOTP boundary
            # to avoid submitting a code that expires mid-flight.
            remaining = totp.interval - (time.time() % totp.interval)
            if remaining < 2:
                print(f"  ⏳ TOTP boundary in {remaining:.1f}s — waiting for fresh code...")
                time.sleep(remaining + 0.5)

            current_otp = totp.now()

            response = requests.post(
                "https://auth.dhan.co/app/generateAccessToken",
                params={
                    "dhanClientId": config.CLIENT_ID,
                    "pin"         : config.DHAN_PIN,
                    "totp"        : current_otp,
                },
                timeout=REQUEST_TIMEOUT
            )
            data = response.json()

            if response.status_code == 200 and "accessToken" in data:
                token = data["accessToken"]
                os.makedirs(os.path.dirname(config.TOKEN_FILE), exist_ok=True)
                with open(config.TOKEN_FILE, "w") as f:
                    f.write(token)
                print(f"✅ Token generated | Expires: {data.get('expiryTime', 'N/A')}")
                return token

            # ── RETRY on Invalid TOTP / API errors (don't give up immediately) ──
            msg = data.get('remarks', data.get('message', data))
            print(f"⚠️  Attempt {attempt}/{MAX_LOGIN_ATTEMPTS}: Token rejected — {msg}")

        except requests.exceptions.Timeout:
            print(f"⚠️  Attempt {attempt}/{MAX_LOGIN_ATTEMPTS}: Dhan auth timed out after {REQUEST_TIMEOUT}s")
        except requests.exceptions.ConnectionError as e:
            print(f"⚠️  Attempt {attempt}/{MAX_LOGIN_ATTEMPTS}: Connection error — {e}")
        except Exception as e:
            print(f"⚠️  Attempt {attempt}/{MAX_LOGIN_ATTEMPTS}: {type(e).__name__} — {e}")

        if attempt < MAX_LOGIN_ATTEMPTS:
            # Wait longer between retries to get a fresh TOTP code (30s cycle)
            gap = max(RETRY_GAP, 15)
            print(f"   Retrying in {gap}s (waiting for next TOTP cycle)...")
            time.sleep(gap)

    print(f"❌ Token generation failed after {MAX_LOGIN_ATTEMPTS} attempts")
    return None


def load_token(check_expiry: bool = True) -> str | None:
    """
    Reads token from data/access_token.txt.
    If check_expiry=True, validates that the JWT is not expired.
    Returns token string, or None if missing or expired.
    """
    try:
        with open(config.TOKEN_FILE, "r") as f:
            token = f.read().strip()
            if token:
                if check_expiry and not config.is_token_valid(token):
                    print("⚠️  Saved access token in data/access_token.txt has expired or is invalid.")
                    return None
                return token
    except FileNotFoundError:
        pass
    return None


# ═══════════════════════════════════════════════════════════════════════════════
#  SECTION 2: DHAN SDK CONNECTION
# ═══════════════════════════════════════════════════════════════════════════════

def _create_dhan_connection():
    """Creates the shared Dhan SDK object. Supports both dhanhq <=2.0.2 and >=2.1.0."""
    try:
        from dhanhq import DhanContext
        dhan_ctx = DhanContext(client_id=config.CLIENT_ID, access_token=config.get_access_token())
        return dhanhq(dhan_ctx)
    except (ImportError, TypeError, Exception):
        return dhanhq(config.CLIENT_ID, config.get_access_token())


class _LiveHeaders(dict):
    """Dict subclass that returns the CURRENT token for 'access-token' key."""

    def _inject(self, d: dict) -> dict:
        d["access-token"] = config.get_access_token()
        return d

    def __getitem__(self, key):
        if key == "access-token":
            return config.get_access_token()
        return super().__getitem__(key)

    def copy(self):
        return self._inject(dict(self))

    def items(self):
        return self._inject(dict(self)).items()

    def values(self):
        return self._inject(dict(self)).values()


dhan = _create_dhan_connection()

HEADERS = _LiveHeaders({
    "Accept"       : "application/json",
    "Content-Type" : "application/json",
    "access-token" : "",
    "client-id"    : config.CLIENT_ID,
})

print(f"✅ Dhan login ready | Client: {config.CLIENT_ID}")


# ═══════════════════════════════════════════════════════════════════════════════
#  SECTION 3: ORDER OPERATIONS (entry, exit, fill price, LTP)
# ═══════════════════════════════════════════════════════════════════════════════

# ─── Quantity Calculation ─────────────────────────────────────────────────────

def calculate_quantity(ltp: float, num_stocks: int) -> int:
    buying_power = (config.DEPLOYED_CAPITAL / num_stocks) * config.LEVERAGE
    return max(int(buying_power // ltp), 1)


# ─── SL / Target Price Calculation ───────────────────────────────────────────

def calculate_sl_target(signal: str, entry_ltp: float, quantity: int,
                        per_stock_loss: float, per_stock_target: float) -> tuple[float, float]:
    """Returns (sl_price, target_price) based on fixed risk amounts."""
    sl_dist  = round(per_stock_loss   / quantity, 2)
    tgt_dist = round(per_stock_target / quantity, 2)

    if signal == "LONG":
        sl_price  = round(entry_ltp - sl_dist,  2)
        tgt_price = round(entry_ltp + tgt_dist, 2)
    else:
        sl_price  = round(entry_ltp + sl_dist,  2)
        tgt_price = round(entry_ltp - tgt_dist, 2)

    return sl_price, tgt_price


# ─── Place Market Entry Order ─────────────────────────────────────────────────

def place_market_order(security_id: str, signal: str, quantity: int) -> str | None:
    """Places a plain MARKET order. Returns order_id on success, None on failure."""
    direction = "📈 LONG  BUY" if signal == "LONG" else "📉 SHORT SELL"

    if config.PAPER_TRADING:
        fake_id = f"PAPER-{int(time.time())}"
        print(f"  📋 [PAPER] Simulated entry | {direction} | Qty: {quantity}")
        print(f"     OrderID: {fake_id}")
        return fake_id

    txn_type = dhan.BUY if signal == "LONG" else dhan.SELL

    try:
        response = dhan.place_order(
            security_id      = str(security_id),
            exchange_segment = dhan.NSE,
            transaction_type = txn_type,
            quantity         = quantity,
            order_type       = dhan.MARKET,
            product_type     = dhan.INTRA,
            price            = 0,
        )
        if response.get("status") == "success":
            order_id = response["data"]["orderId"]
            print(f"  ✅ Market Order placed | {direction} | Qty: {quantity}")
            print(f"     OrderID: {order_id}")
            return order_id
        else:
            print(f"  ❌ Market Order failed: {response}")
            return None
    except Exception as e:
        print(f"  ❌ Market Order exception: {e}")
        return None


# ─── Get Actual Fill Price ────────────────────────────────────────────────────

def get_order_fill_price(order_id: str, ltp_fallback: float = None) -> float | None:
    """Polls Dhan order API to get the averageTradedPrice after MARKET fill."""
    if config.PAPER_TRADING:
        if ltp_fallback:
            print(f"  📋 [PAPER] Simulated fill @ ₹{ltp_fallback}")
            return ltp_fallback
        return None

    for attempt in range(5):
        try:
            time.sleep(1)
            r = requests.get(
                f"https://api.dhan.co/v2/orders/{order_id}",
                headers=HEADERS,
                timeout=10
            )
            if r.status_code != 200:
                continue
            order = r.json()
            status    = order.get("orderStatus", "")
            avg_price = order.get("averageTradedPrice", 0)
            if status == "TRADED" and avg_price > 0:
                return float(avg_price)
        except Exception as e:
            print(f"  ⚠️  Fill price fetch error (attempt {attempt+1}): {e}")

    return None


# ─── Place Exit Order ─────────────────────────────────────────────────────────

def place_exit_order(security_id: str, signal: str, quantity: int, reason: str) -> bool:
    """Places a reverse MARKET order to exit the position."""
    if config.PAPER_TRADING:
        print(f"  📋 [PAPER] Simulated exit [{reason}] | Qty: {quantity}")
        return True

    exit_txn = dhan.SELL if signal == "LONG" else dhan.BUY

    try:
        response = dhan.place_order(
            security_id      = str(security_id),
            exchange_segment = dhan.NSE,
            transaction_type = exit_txn,
            quantity         = quantity,
            order_type       = dhan.MARKET,
            product_type     = dhan.INTRA,
            price            = 0,
        )
        if response.get("status") == "success":
            print(f"  ✅ Exit placed [{reason}] | OrderID: {response['data']['orderId']}")
            return True
        else:
            print(f"  ❌ Exit order failed [{reason}]: {response}")
            return False
    except Exception as e:
        print(f"  ❌ Exit order exception [{reason}]: {e}")
        return False


# ─── Get Live LTP (REST fallback) ────────────────────────────────────────────

_last_ltp_call = 0.0
_LTP_MIN_GAP   = 0.3


def _rate_limit_ltp():
    global _last_ltp_call
    elapsed = time.monotonic() - _last_ltp_call
    if elapsed < _LTP_MIN_GAP:
        time.sleep(_LTP_MIN_GAP - elapsed)
    _last_ltp_call = time.monotonic()


def get_ltp(security_id: str) -> float | None:
    _rate_limit_ltp()
    try:
        r = requests.post(
            "https://api.dhan.co/v2/marketfeed/ltp",
            json={"NSE_EQ": [int(security_id)]},
            headers=HEADERS,
            timeout=5
        )
        if r.status_code != 200:
            print(f"  ⚠️  [LTP] HTTP {r.status_code} for {security_id}: {r.text[:120]}")
            return None
        eq_data = r.json().get("data", {}).get("NSE_EQ", {})
        if str(security_id) not in eq_data:
            print(f"  ⚠️  [LTP] Empty NSE_EQ data for {security_id} (market closed or Data API inactive)")
            return None
        return float(eq_data[str(security_id)]["last_price"])
    except Exception as e:
        print(f"  ⚠️  [LTP] Error fetching {security_id}: {e}")
        return None


def get_ltp_batch(security_ids: list[str]) -> dict:
    _rate_limit_ltp()
    try:
        r = requests.post(
            "https://api.dhan.co/v2/marketfeed/ltp",
            json={"NSE_EQ": [int(sid) for sid in security_ids]},
            headers=HEADERS,
            timeout=5
        )
        if r.status_code != 200:
            return {}
        raw = r.json().get("data", {}).get("NSE_EQ", {})
        return {str(k): float(v["last_price"]) for k, v in raw.items()}
    except Exception:
        return {}


# ═══════════════════════════════════════════════════════════════════════════════
#  SECTION 4: SCREENER (NSE Top Movers)
# ═══════════════════════════════════════════════════════════════════════════════

_nse_session = requests.Session()

_NSE_HEADERS = {
    "User-Agent"      : "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/130.0.0.0 Safari/537.36",
    "Accept"          : "application/json, text/plain, */*",
    "Accept-Language" : "en-US,en;q=0.9",
    "Referer"         : "https://www.nseindia.com/market-data/top-gainers-losers",
}

_security_cache = None


def _ensure_nse_session():
    try:
        _nse_session.headers.update({
            "User-Agent"      : "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/130.0.0.0 Safari/537.36",
            "Accept"          : "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
            "Accept-Language" : "en-US,en;q=0.9",
        })
        _nse_session.get(
            "https://www.nseindia.com",
            timeout=10
        )
    except Exception as e:
        print(f"  ⚠️  NSE session refresh failed: {e}")


def _load_security_master():
    global _security_cache
    if _security_cache is not None:
        print(f"  ✅ Using cached security master (already downloaded this session).")
        return _security_cache

    import shutil

    os.makedirs(config.DATA_DIR, exist_ok=True)
    archive_dir = os.path.join(config.DATA_DIR, "security_archives")

    # Archive previous day's security master
    if os.path.exists(config.SECURITY_CSV_PATH):
        os.makedirs(archive_dir, exist_ok=True)
        timestamp = datetime.now().strftime("%Y-%m-%d_%H-%M-%S")
        archive_name = f"security_id_list_{timestamp}.csv"
        archive_path = os.path.join(archive_dir, archive_name)
        shutil.copy2(config.SECURITY_CSV_PATH, archive_path)
        os.remove(config.SECURITY_CSV_PATH)
        print(f"  📦 Archived old security master → {archive_path}")

    print(f"  📥 Downloading fresh security master from Dhan...")

    # Save current dir -> cd to data dir -> download -> restore
    original_cwd = os.getcwd()
    os.chdir(config.DATA_DIR)
    try:
        dhan.fetch_security_list("compact")
    finally:
        os.chdir(original_cwd)

    print(f"  ✅ Security list downloaded.\n")

    df = pd.read_csv(
        config.SECURITY_CSV_PATH,
        usecols=["SEM_EXM_EXCH_ID", "SEM_SERIES", "SEM_TRADING_SYMBOL",
                 "SEM_SMST_SECURITY_ID", "SEM_INSTRUMENT_NAME"],
        low_memory=False
    )

    nse_eq = df[
        (df["SEM_EXM_EXCH_ID"] == "NSE") &
        (df["SEM_SERIES"] == "EQ")
    ]
    symbol_to_id = dict(
        zip(nse_eq["SEM_TRADING_SYMBOL"], nse_eq["SEM_SMST_SECURITY_ID"])
    )

    fno_df = df[
        (df["SEM_EXM_EXCH_ID"] == "NSE") &
        (df["SEM_INSTRUMENT_NAME"].isin(["FUTSTK", "OPTSTK"]))
    ]
    fno_symbols = set(fno_df["SEM_TRADING_SYMBOL"].str.split("-").str[0].tolist())

    eq_symbols = set(
        nse_eq[nse_eq["SEM_TRADING_SYMBOL"].isin(fno_symbols)]["SEM_TRADING_SYMBOL"].tolist()
    )

    _security_cache = (symbol_to_id, eq_symbols)
    return _security_cache


def _fetch_nse(index_type: str) -> list:
    _ensure_nse_session()
    try:
        r = _nse_session.get(
            f"https://www.nseindia.com/api/live-analysis-variations?index={index_type}",
            headers=_NSE_HEADERS,
            timeout=10
        )
        if r.status_code != 200:
            print(f"  ❌ NSE fetch returned status {r.status_code} ({index_type})")
            return []

        json_data = r.json()

        # Priority: FOSec (Futures & Options stocks - our strategy universe) -> NIFTY -> allSec
        fo_data    = json_data.get("FOSec", {}).get("data", [])
        nifty_data = json_data.get("NIFTY", {}).get("data", [])
        all_data   = json_data.get("allSec", {}).get("data", [])

        # Combine uniquely by symbol, prioritizing F&O and Nifty names first
        seen = set()
        combined = []
        for stock in fo_data + nifty_data + all_data:
            sym = stock.get("symbol")
            if sym and sym not in seen:
                seen.add(sym)
                combined.append(stock)

        if not combined:
            print(f"  ⚠️  NSE returned 0 records for {index_type} (market closed or session blocked)")
        return combined
    except Exception as e:
        print(f"  ❌ NSE fetch failed ({index_type}): {e}")
        return []


def _safe_float(val, default: float = 0.0) -> float:
    if val is None:
        return default
    if isinstance(val, (int, float)):
        return float(val)
    try:
        return float(str(val).replace(",", "").replace("%", "").strip())
    except (ValueError, TypeError):
        return default


def _safe_volume(val, default: int = 0) -> int:
    """Parses volume from numbers or formatted strings like '20.26 L', '1.5 Cr', '50 K'."""
    if val is None:
        return default
    if isinstance(val, (int, float)):
        return int(val)

    s = str(val).replace(",", "").strip()
    if not s:
        return default

    multiplier = 1.0
    upper_s = s.upper()

    if upper_s.endswith("CR") or upper_s.endswith("CRORE"):
        multiplier = 10000000.0
        s = upper_s.replace("CRORE", "").replace("CR", "").strip()
    elif upper_s.endswith("L") or upper_s.endswith("LK") or upper_s.endswith("LAKH") or upper_s.endswith("LACS"):
        multiplier = 100000.0
        s = upper_s.replace("LAKHS", "").replace("LAKH", "").replace("LACS", "").replace("LK", "").rstrip("L").strip()
    elif upper_s.endswith("K"):
        multiplier = 1000.0
        s = upper_s.rstrip("K").strip()
    elif upper_s.endswith("M"):
        multiplier = 1000000.0
        s = upper_s.rstrip("M").strip()

    try:
        return int(float(s) * multiplier)
    except (ValueError, TypeError):
        return default


def _safe_int(val, default: int = 0) -> int:
    return _safe_volume(val, default)


def _has_required_leverage(security_id: str, ltp: float) -> bool:
    payload = {
        "dhanClientId"    : config.CLIENT_ID,
        "exchangeSegment" : "NSE_EQ",
        "transactionType" : "BUY",
        "quantity"        : 1,
        "productType"     : "INTRADAY",
        "securityId"      : str(security_id),
        "price"           : float(ltp),
    }
    try:
        r = requests.post(
            "https://api.dhan.co/v2/margincalculator",
            json=payload,
            headers=HEADERS,
            timeout=8
        )
        if r.status_code != 200:
            return False
        leverage_str = str(r.json().get("leverage", "0")).upper().replace("X", "").strip()
        return float(leverage_str) >= config.MIN_LEVERAGE_REQUIRED
    except Exception:
        return False


def _process_side(raw_stocks: list, side: str, count: int,
                  symbol_to_id: dict, eq_symbols: set) -> list:
    def _get_sort_key(x):
        val = x.get("perChange") or x.get("pChange") or 0
        return abs(_safe_float(val))

    sorted_stocks = sorted(raw_stocks, key=_get_sort_key, reverse=True)

    # In early morning (< 10:00 AM), use surge threshold (e.g. 30% of MIN_VOLUME = 600k shares)
    # rather than demanding full-day volume (20L shares) in the first 3 minutes of trading.
    now_hour = datetime.now().hour
    if now_hour < 10 and config.MIN_VOLUME_SURGE_PCT > 0.0:
        min_vol = float(config.MIN_VOLUME * config.MIN_VOLUME_SURGE_PCT)
    else:
        min_vol = float(config.MIN_VOLUME)

    candidates = []
    skipped_summary = defaultdict(int)

    for stock in sorted_stocks:
        symbol = str(stock.get("symbol", "")).strip()
        ltp    = _safe_float(stock.get("ltp") or stock.get("lastPrice"))
        pct    = _safe_float(stock.get("perChange") or stock.get("pChange"))

        # Extract volume robustly: check candidate keys and find first positive value.
        # Avoid Python "or" chaining because string "0" is truthy in Python and blocks fallback keys.
        vol_candidates = [
            stock.get("trade_quantity"),
            stock.get("totalTradedVolume"),
            stock.get("total_traded_volume"),
            stock.get("tradedQuantity"),
            stock.get("quantityTraded"),
            stock.get("volume"),
            stock.get("secTrdVol"),
        ]
        volume = 0
        for v in vol_candidates:
            parsed = _safe_int(v)
            if parsed > 0:
                volume = parsed
                break

        if volume <= 0:
            skipped_summary["Volume is 0 / not found"] += 1
            continue

        if symbol not in eq_symbols:
            skipped_summary["Not in F&O universe"] += 1
            continue

        if abs(pct) < config.MIN_PCT_CHANGE:
            skipped_summary[f"% Change < {config.MIN_PCT_CHANGE}%"] += 1
            continue
        if abs(pct) > config.MAX_PCT_CHANGE:
            skipped_summary[f"% Change > {config.MAX_PCT_CHANGE}%"] += 1
            continue
        if ltp < config.MIN_LTP:
            skipped_summary[f"LTP < ₹{config.MIN_LTP}"] += 1
            continue
        if ltp > config.MAX_LTP:
            skipped_summary[f"LTP > ₹{config.MAX_LTP}"] += 1
            continue
        if volume < min_vol:
            skipped_summary[f"Volume < {min_vol:,.0f}"] += 1
            continue

        security_id = symbol_to_id.get(symbol)
        if not security_id:
            skipped_summary["No security_id found in master"] += 1
            continue

        print(f"  🎯 [{symbol}] Qualified {side}: Change {pct:+.2f}%, LTP ₹{ltp}, Vol {volume:,}")

        candidates.append({
            "symbol"      : symbol,
            "security_id" : str(int(security_id)),
            "ltp"         : float(ltp),
            "pct_change"  : float(pct),
            "volume"      : int(volume),
            "side"        : side,
        })

    if not candidates:
        if sorted_stocks:
            reasons = ", ".join(f"{k}: {v}" for k, v in skipped_summary.items())
            print(f"  ℹ️  [{side}] {len(sorted_stocks)} stocks checked. Filters skipped: {reasons}")
        return []

    # Check leverage in parallel, but select in sorted % Change order (strongest movers first)
    with ThreadPoolExecutor(max_workers=4) as pool:
        leverage_ok = list(pool.map(
            lambda c: _has_required_leverage(c["security_id"], c["ltp"]),
            candidates,
        ))

    results = []
    for candidate, has_lev in zip(candidates, leverage_ok):
        if len(results) >= count:
            break
        if has_lev:
            results.append(candidate)
        else:
            print(f"  ⚠️  [{candidate['symbol']}] Leverage < {config.MIN_LEVERAGE_REQUIRED}x — skipping")

    return results


def get_top_movers() -> list:
    """Fetches and filters NSE top gainers/losers based on config settings."""
    mode = config.SCREENER_MODE.upper()

    if mode not in ("BOTH", "GAINERS", "LOSERS"):
        print(f"  ❌ Invalid SCREENER_MODE '{config.SCREENER_MODE}'. Use: BOTH | GAINERS | LOSERS")
        return []

    symbol_to_id, eq_symbols = _load_security_master()
    results = []

    if mode in ("BOTH", "GAINERS"):
        raw = _fetch_nse("gainers")
        gainers = _process_side(raw, "GAINER", config.NUM_GAINERS, symbol_to_id, eq_symbols)
        results.extend(gainers)

    if mode in ("BOTH", "LOSERS"):
        raw = _fetch_nse("loosers")
        losers = _process_side(raw, "LOSER", config.NUM_LOSERS, symbol_to_id, eq_symbols)
        results.extend(losers)

    mode_label = {
        "BOTH"    : f"{config.NUM_GAINERS} Gainer(s) + {config.NUM_LOSERS} Loser(s)",
        "GAINERS" : f"{config.NUM_GAINERS} Gainer(s) only",
        "LOSERS"  : f"{config.NUM_LOSERS} Loser(s) only",
    }[mode]

    print(f"\n{'═'*64}")
    print(f"  SCREENER RESULTS  [{mode_label}]  —  {len(results)} stock(s) qualified")
    print(f"{'═'*64}")
    if results:
        for s in results:
            icon = "📈 GAINER" if s["side"] == "GAINER" else "📉 LOSER "
            vol  = f"{s['volume']:,}"
            print(f"  {icon}  {s['symbol']:<14}  LTP: ₹{s['ltp']:<8}  Change: {s['pct_change']:+.2f}%  Vol: {vol}")
    else:
        print("  ⚠️  No qualifying stocks found.")
    print(f"{'═'*64}\n")

    return results


# ═══════════════════════════════════════════════════════════════════════════════
#  SECTION 5: WEBSOCKET TICK MONITOR
# ═══════════════════════════════════════════════════════════════════════════════

REQUEST_TICKER  = 15
RESP_TICKER     = 2
RESP_PREV_CLOSE = 6
RESP_DISCONNECT = 50
NSE_EQ_CODE     = "NSE_EQ"


def _now() -> str:
    return datetime.now().strftime("%H:%M:%S")


class TickMonitor:
    """
    Monitors active positions via Dhan WebSocket live feed.

    Usage:
        monitor = TickMonitor(positions)
        monitor.start()          # non-blocking
        monitor.wait()           # blocks until all positions close
    """

    _TICK_PRINT_INTERVAL = 5

    def __init__(self, positions: list[dict], on_all_closed=None):
        self.positions      = positions
        self.on_all_closed  = on_all_closed
        self._ws            = None
        self._running       = True
        self._lock          = threading.Lock()
        self._done_event    = threading.Event()
        self._exited        = set()
        self._pos_map: dict[str, dict] = {}
        self._rebuild_pos_map()
        self._last_print_time: dict[str, float] = {}

    def _rebuild_pos_map(self):
        self._pos_map = {p["security_id"]: p for p in self.positions}

    def start(self):
        for p in self.positions:
            if "entry_time" not in p:
                p["entry_time"] = datetime.now().strftime("%H:%M:%S")
        t = threading.Thread(target=self._run_ws, daemon=True)
        t.start()

    def stop(self):
        self._running = False
        if self._ws:
            self._ws.close()
        self._done_event.set()

    def wait(self):
        self._done_event.wait()

    def update_position_entry(self, security_id: str, actual_fill_price: float):
        with self._lock:
            for p in self.positions:
                if p["security_id"] == security_id:
                    p["entry_price"] = actual_fill_price
                    num_stocks = len(self.positions)
                    is_phase2  = p.get("phase2", False)

                    if is_phase2:
                        if num_stocks == 1:
                            per_stock_loss   = config.SECOND_PHASE_SINGLE_LOSS_LIMIT
                            per_stock_target = config.SECOND_PHASE_SINGLE_TARGET
                        else:
                            per_stock_loss   = config.SECOND_PHASE_LOSS_LIMIT / num_stocks
                            per_stock_target = config.SECOND_PHASE_TARGET      / num_stocks
                    else:
                        if num_stocks == 1:
                            per_stock_loss   = config.SINGLE_STOCK_LOSS_LIMIT
                            per_stock_target = config.SINGLE_STOCK_TARGET
                        else:
                            per_stock_loss   = config.DAILY_LOSS_LIMIT / num_stocks
                            per_stock_target = config.DAILY_TARGET      / num_stocks

                    sl, tgt = calculate_sl_target(
                        p["signal"], actual_fill_price,
                        p["quantity"], per_stock_loss, per_stock_target
                    )
                    p["sl_price"]     = sl
                    p["target_price"] = tgt
                    phase_tag = " [P2]" if is_phase2 else ""
                    print(f"  🔄 [{p['symbol']}]{phase_tag} Fill confirmed @ ₹{actual_fill_price}")
                    print(f"     SL: ₹{sl}  |  Target: ₹{tgt}")
                    break

    def force_exit_all(self, reason: str = "15:15 TIME EXIT"):
        with self._lock:
            to_exit = [
                p for p in self.positions
                if p["security_id"] not in self._exited
            ]
            for p in to_exit:
                ltp = p.get("last_ltp", p.get("entry_price", 0))
                self._trigger_exit(p, ltp, reason)

        if not to_exit:
            self.stop()

    # ── WebSocket lifecycle ───────────────────────────────────────────────────

    def _run_ws(self):
        retry_delay = 3
        while self._running and self.positions:
            self._ws = websocket.WebSocketApp(
                config.get_ws_url(),
                on_open    = self._on_open,
                on_message = self._on_message,
                on_error   = self._on_error,
                on_close   = self._on_close,
            )
            try:
                ssl_opt = {"cert_reqs": ssl.CERT_NONE}
                self._ws.run_forever(ping_interval=20, ping_timeout=10, sslopt=ssl_opt)
            except Exception as e:
                print(f"  ⚠️  WS exception: {e}")

            if self._running and self.positions:
                print(f"  🔄 [{_now()}] WS disconnected — reconnecting in {retry_delay}s...")
                time.sleep(retry_delay)

        self._done_event.set()

    def _on_open(self, ws):
        print(f"  📡 [{_now()}] WebSocket connected — subscribing to live ticks...")
        with self._lock:
            instruments = [
                {"ExchangeSegment": NSE_EQ_CODE, "SecurityId": p["security_id"]}
                for p in self.positions
            ]
        msg = {
            "RequestCode"     : REQUEST_TICKER,
            "InstrumentCount" : len(instruments),
            "InstrumentList"  : instruments,
        }
        ws.send(json.dumps(msg))
        print(f"  ✅ Subscribed to {len(instruments)} security(ies) for live ticks\n")

    def _on_message(self, ws, message):
        if not isinstance(message, (bytes, bytearray)) or len(message) < 8:
            return

        feed_code   = message[0]
        security_id = str(struct.unpack_from("<i", message, 4)[0])

        if feed_code == RESP_TICKER:
            ltp = struct.unpack_from("<f", message, 8)[0]
            self._check_sl_tp(security_id, round(ltp, 2))
        elif feed_code == RESP_DISCONNECT:
            code = struct.unpack_from("<h", message, 8)[0] if len(message) >= 10 else -1
            print(f"  ⚠️  [{_now()}] WS server disconnect code: {code}")

    def _on_error(self, ws, error):
        print(f"  ⚠️  [{_now()}] WS error: {error}")

    def _on_close(self, ws, code, msg):
        print(f"  📴 [{_now()}] WS closed (code={code})")

    # ── SL/TP check on every tick ─────────────────────────────────────────────

    def _check_sl_tp(self, security_id: str, ltp: float):
        tick_snapshot = None

        with self._lock:
            position = self._pos_map.get(security_id)
            if position is None or security_id in self._exited:
                return

            position["last_ltp"] = ltp
            entry  = position["entry_price"]
            qty    = position["quantity"]
            signal = position["signal"]

            if signal == "LONG":
                position["pnl"] = round((ltp - entry) * qty, 2)
            else:
                position["pnl"] = round((entry - ltp) * qty, 2)

            prev_max = position.get("max_pnl", position["pnl"])
            if position["pnl"] > prev_max:
                position["max_pnl"] = position["pnl"]
            else:
                position["max_pnl"] = prev_max

            sl_price  = position["sl_price"]
            tgt_price = position["target_price"]
            symbol    = position["symbol"]
            pnl       = position["pnl"]

            # ── Breakeven Lock (+1R protection) ───────────────────────────────
            if (
                getattr(config, "BREAKEVEN_LOCK_ENABLED", False)
                and not position.get("breakeven_locked", False)
            ):
                ratio = getattr(config, "BREAKEVEN_TRIGGER_RATIO", 0.5)
                if signal == "LONG":
                    trigger_price = entry + (tgt_price - entry) * ratio
                    if ltp >= trigger_price:
                        be_sl = round(entry * 1.0005, 2)  # +0.05% buffer for brokerage/taxes
                        if be_sl > sl_price:
                            position["sl_price"] = be_sl
                            sl_price = be_sl
                        position["breakeven_locked"] = True
                        print(
                            f"  🔒 [{_now()}] BREAKEVEN LOCK [{symbol}] "
                            f"LTP ₹{ltp} hit ₹{round(trigger_price, 2)} | "
                            f"SL moved to ₹{be_sl}"
                        )
                else:
                    trigger_price = entry - (entry - tgt_price) * ratio
                    if ltp <= trigger_price:
                        be_sl = round(entry * 0.9995, 2)  # -0.05% buffer for brokerage/taxes
                        if be_sl < sl_price:
                            position["sl_price"] = be_sl
                            sl_price = be_sl
                        position["breakeven_locked"] = True
                        print(
                            f"  🔒 [{_now()}] BREAKEVEN LOCK [{symbol}] "
                            f"LTP ₹{ltp} hit ₹{round(trigger_price, 2)} | "
                            f"SL moved to ₹{be_sl}"
                        )

            # ── Trailing Logic ────────────────────────────────────────────────
            trail_count = position.get("trail_count", 0)

            if config.TRAILING_ENABLED:
                price_step = config.TRAILING_AMOUNT / qty

                if signal == "LONG" and ltp >= tgt_price:
                    position["sl_price"]     = round(tgt_price, 2)
                    position["target_price"] = round(tgt_price + price_step, 2)
                    position["trail_count"]  = trail_count + 1
                    print(
                        f"  🪜 [{_now()}] TRAIL #{trail_count + 1} [{symbol}] "
                        f"LTP ₹{ltp} hit ₹{tgt_price} | "
                        f"new SL: ₹{position['sl_price']} | "
                        f"new Target: ₹{position['target_price']}"
                    )
                    return

                if signal == "SHORT" and ltp <= tgt_price:
                    position["sl_price"]     = round(tgt_price, 2)
                    position["target_price"] = round(tgt_price - price_step, 2)
                    position["trail_count"]  = trail_count + 1
                    print(
                        f"  🪜 [{_now()}] TRAIL #{trail_count + 1} [{symbol}] "
                        f"LTP ₹{ltp} hit ₹{tgt_price} | "
                        f"new SL: ₹{position['sl_price']} | "
                        f"new Target: ₹{position['target_price']}"
                    )
                    return

            # ── Check exits ───────────────────────────────────────────────────
            if signal == "LONG":
                if ltp <= sl_price:
                    reason = f"🪜 TRAIL EXIT ({trail_count}x bumps)" if trail_count > 0 else "🛑 SL HIT"
                    self._trigger_exit(position, ltp, reason)
                    return
                if ltp >= tgt_price:
                    self._trigger_exit(position, ltp, "🎯 TARGET HIT")
                    return
            else:
                if ltp >= sl_price:
                    reason = f"🪜 TRAIL EXIT ({trail_count}x bumps)" if trail_count > 0 else "🛑 SL HIT"
                    self._trigger_exit(position, ltp, reason)
                    return
                if ltp <= tgt_price:
                    self._trigger_exit(position, ltp, "🎯 TARGET HIT")
                    return

            # ── Throttled tick print ──────────────────────────────────────────
            now_ts = time.monotonic()
            last   = self._last_print_time.get(security_id, 0)
            if now_ts - last >= self._TICK_PRINT_INTERVAL:
                self._last_print_time[security_id] = now_ts
                tick_snapshot = (symbol, ltp, pnl, sl_price, tgt_price)

        if tick_snapshot:
            symbol, ltp, pnl, sl_price, tgt_price = tick_snapshot
            paper_tag = " [PAPER]" if config.PAPER_TRADING else ""
            pnl_str   = f"₹{pnl:+.2f}"
            sl_dist   = round(abs(ltp - sl_price), 2)
            tgt_dist  = round(abs(tgt_price - ltp), 2)
            print(
                f"  📊{paper_tag} [{_now()}] {symbol:<12} LTP: ₹{ltp:<8.2f} "
                f"PnL: {pnl_str:<10} "
                f"SL: ₹{sl_price} ({sl_dist} away)  "
                f"Tgt: ₹{tgt_price} ({tgt_dist} away)"
            )

    def _trigger_exit(self, position: dict, ltp: float, reason: str):
        sid    = position["security_id"]
        symbol = position["symbol"]
        pnl    = position["pnl"]

        self._exited.add(sid)
        print(f"\n  {reason}  [{symbol}]  LTP: ₹{ltp}  |  Est. PnL ≈ ₹{pnl:+.2f}")

        threading.Thread(
            target=self._do_exit,
            args=(position, reason),
            daemon=True
        ).start()

    def _do_exit(self, position: dict, reason: str):
        success = place_exit_order(
            position["security_id"],
            position["signal"],
            position["quantity"],
            reason
        )

        exit_price = position.get("last_ltp", position.get("entry_price", 0))

        try:
            log_trade(position, exit_price, reason)
        except Exception as e:
            print(f"  ⚠️  trade_logger.log_trade crashed for [{position.get('symbol')}]: {type(e).__name__}: {e}")

        try:
            notify_exit(
                symbol      = position["symbol"],
                signal      = position["signal"],
                entry_price = position["entry_price"],
                exit_price  = exit_price,
                qty         = position["quantity"],
                pnl         = position["pnl"],
                reason      = reason,
            )
        except Exception as e:
            print(f"  ⚠️  telegram notify_exit crashed for [{position.get('symbol')}]: {type(e).__name__}: {e}")

        with self._lock:
            if position in self.positions:
                self.positions.remove(position)
            self._rebuild_pos_map()

            if not self.positions:
                print(f"\n  ✅ [{_now()}] All positions closed.\n")
                self._running = False
                if self._ws:
                    self._ws.close()
                self._done_event.set()

                if self.on_all_closed:
                    self.on_all_closed()


# ═══════════════════════════════════════════════════════════════════════════════
#  SECTION 6: TRADE LOGGER
# ═══════════════════════════════════════════════════════════════════════════════

_today_pnl_cache: float = 0.0
_today_pnl_date:  str   = ""
_today_trades_cache: list = []

_LOCK_RETRY_ATTEMPTS = 6
_LOCK_RETRY_GAP_SEC  = 2.0

TRADE_COLUMNS = [
    "date", "day", "entry_time", "exit_time", "symbol", "signal",
    "entry_price", "exit_price", "quantity", "buying_power",
    "gross_pnl", "max_profit_reached", "exit_reason",
]


def _clean(text: str) -> str:
    return text.encode("ascii", errors="ignore").decode("ascii").strip()


def _ensure_trade_file():
    if not os.path.exists(config.TRADE_LOG_FILE):
        os.makedirs(os.path.dirname(config.TRADE_LOG_FILE), exist_ok=True)
        with open(config.TRADE_LOG_FILE, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=TRADE_COLUMNS)
            writer.writeheader()


def _append_row_with_retry(row: dict) -> bool:
    last_err = None
    for attempt in range(1, _LOCK_RETRY_ATTEMPTS + 1):
        try:
            with open(config.TRADE_LOG_FILE, "a", newline="", encoding="utf-8") as f:
                writer = csv.DictWriter(f, fieldnames=TRADE_COLUMNS)
                writer.writerow(row)
            return True
        except PermissionError as e:
            last_err = e
            if attempt < _LOCK_RETRY_ATTEMPTS:
                print(
                    f"  ⚠️  trades.csv is locked (likely open in Excel). "
                    f"Retry {attempt}/{_LOCK_RETRY_ATTEMPTS - 1} in "
                    f"{_LOCK_RETRY_GAP_SEC}s — please close Excel."
                )
                time.sleep(_LOCK_RETRY_GAP_SEC)
        except Exception as e:
            print(f"  ❌ Unexpected error writing trade: {type(e).__name__}: {e}")
            return False
    print(f"  ❌ Could not write to trades.csv after {_LOCK_RETRY_ATTEMPTS} attempts: {last_err}")
    return False


def _write_fallback(row: dict) -> str:
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    fallback_path = os.path.join(
        config.DATA_DIR, f"trades_pending_{ts}_{row.get('symbol', 'UNKNOWN')}.csv"
    )
    try:
        with open(fallback_path, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=TRADE_COLUMNS)
            writer.writeheader()
            writer.writerow(row)
        return fallback_path
    except Exception as e:
        print(f"  ❌ Even the fallback write failed: {e}")
        print(f"  📋 Trade record (copy this to trades.csv manually):")
        print(f"     {row}")
        return "<NONE — see daily log for raw row>"


def log_trade(position: dict, exit_price: float, exit_reason: str):
    global _today_pnl_cache, _today_pnl_date, _today_trades_cache
    _ensure_trade_file()

    now        = datetime.now()
    entry_p    = position.get("entry_price", 0)
    qty        = position.get("quantity", 0)
    signal     = position.get("signal", "")
    entry_time = position.get("entry_time", "N/A")

    if signal == "LONG":
        gross_pnl = round((exit_price - entry_p) * qty, 2)
    else:
        gross_pnl = round((entry_p - exit_price) * qty, 2)

    buying_power = round(entry_p * qty, 2)

    reason_clean = _clean(exit_reason)
    if not reason_clean:
        if "TARGET" in exit_reason.upper():
            reason_clean = "TARGET_HIT"
        elif "SL" in exit_reason.upper():
            reason_clean = "SL_HIT"
        else:
            reason_clean = "TIME_EXIT"

    max_profit_reached = round(position.get("max_pnl", gross_pnl), 2)

    row = {
        "date"              : now.strftime("%d-%m-%Y"),
        "day"               : now.strftime("%A"),
        "entry_time"        : entry_time,
        "exit_time"         : now.strftime("%H:%M:%S"),
        "symbol"            : position.get("symbol", ""),
        "signal"            : signal,
        "entry_price"       : entry_p,
        "exit_price"        : exit_price,
        "quantity"          : qty,
        "buying_power"      : buying_power,
        "gross_pnl"         : gross_pnl,
        "max_profit_reached": max_profit_reached,
        "exit_reason"       : reason_clean,
    }

    today = now.strftime("%d-%m-%Y")
    if _today_pnl_date != today:
        _today_pnl_cache = 0.0
        _today_pnl_date  = today
        _today_trades_cache.clear()
    _today_pnl_cache += gross_pnl
    _today_trades_cache.append(row)

    if _append_row_with_retry(row):
        print(f"  Trade logged -> trades.csv | {position.get('symbol')} Rs.{gross_pnl:+.2f} [{reason_clean}]")
    else:
        fallback = _write_fallback(row)
        print(f"  ⚠️  trades.csv was locked — wrote trade to fallback file: {fallback}")
        print(f"     Close Excel and merge this row into trades.csv manually.")


def _scan_csv_for_today() -> float:
    if not os.path.exists(config.TRADE_LOG_FILE):
        return 0.0
    today = datetime.now().strftime("%d-%m-%Y")
    total = 0.0
    with open(config.TRADE_LOG_FILE, newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            if row.get("date") == today:
                try:
                    total += float(row.get("gross_pnl", 0))
                except (ValueError, TypeError):
                    pass
    return round(total, 2)


def today_gross_pnl() -> float:
    today = datetime.now().strftime("%d-%m-%Y")
    if _today_pnl_date == today:
        return round(_today_pnl_cache, 2)
    return _scan_csv_for_today()


def get_today_trades() -> list:
    today = datetime.now().strftime("%d-%m-%Y")
    if _today_pnl_date == today and _today_trades_cache:
        return _today_trades_cache
    if not os.path.exists(config.TRADE_LOG_FILE):
        return []
    trades = []
    with open(config.TRADE_LOG_FILE, newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            if row.get("date") == today:
                try:
                    row["gross_pnl"] = float(row.get("gross_pnl", 0))
                    trades.append(row)
                except (ValueError, TypeError):
                    pass
    return trades


def is_trades_csv_writable() -> bool:
    _ensure_trade_file()
    try:
        with open(config.TRADE_LOG_FILE, "a", encoding="utf-8"):
            pass
        return True
    except PermissionError:
        return False
    except Exception:
        return False


def merge_pending_files() -> int:
    pending_files = sorted(glob.glob(os.path.join(config.DATA_DIR, "trades_pending_*.csv")))
    if not pending_files:
        return 0

    print(f"[MERGE] Found {len(pending_files)} pending trade file(s) — merging into trades.csv")
    _ensure_trade_file()
    total_merged = 0

    for pf in pending_files:
        try:
            with open(pf, encoding="utf-8") as f:
                rows = list(csv.DictReader(f))
        except Exception as e:
            print(f"[MERGE] ⚠️  Could not read {pf}: {e} — skipping")
            continue

        if not rows:
            try:
                os.remove(pf)
                print(f"[MERGE] Removed empty file: {pf}")
            except Exception:
                pass
            continue

        all_ok = True
        for row in rows:
            if not _append_row_with_retry(row):
                all_ok = False
                print(f"[MERGE] ⚠️  trades.csv still locked — keeping {pf} for next startup")
                break

        if all_ok:
            try:
                os.remove(pf)
                total_merged += len(rows)
                symbols = ", ".join(r.get("symbol", "?") for r in rows)
                print(f"[MERGE] Merged {len(rows)} row(s) [{symbols}] from {pf}")
            except Exception as e:
                print(f"[MERGE] ⚠️  Rows merged but couldn't delete {pf}: {e}")

    if total_merged:
        print(f"[MERGE] Total rows merged: {total_merged}")
    return total_merged


# ═══════════════════════════════════════════════════════════════════════════════
#  SECTION 7: TELEGRAM NOTIFICATIONS
# ═══════════════════════════════════════════════════════════════════════════════

def _telegram_send(message: str):
    """Sends a message to Telegram. Silent fail if no internet."""
    bot_token = config.TELEGRAM_BOT_TOKEN
    if bot_token == "XXX" or bot_token == "YOUR_BOT_TOKEN_HERE" or not bot_token:
        return
    try:
        requests.post(
            f"https://api.telegram.org/bot{bot_token}/sendMessage",
            json={"chat_id": config.TELEGRAM_CHAT_ID, "text": message, "parse_mode": "HTML"},
            timeout=5
        )
    except Exception:
        pass


def notify_entry(symbol: str, signal: str, entry_price: float,
                 qty: int, sl: float, target: float):
    direction = "📈 LONG" if signal == "LONG" else "📉 SHORT"
    _telegram_send(
        f"<b>🚀 ENTRY</b>\n"
        f"Stock   : <b>{symbol}</b>\n"
        f"Signal  : {direction}\n"
        f"Entry   : ₹{entry_price}\n"
        f"Qty     : {qty}\n"
        f"SL      : ₹{sl}\n"
        f"Target  : ₹{target}"
    )


def notify_exit(symbol: str, signal: str, entry_price: float,
                exit_price: float, qty: int, pnl: float, reason: str):
    emoji = "🎯" if "TARGET" in reason else "🛑" if "SL" in reason else "⏰"
    _telegram_send(
        f"<b>{emoji} EXIT — {reason}</b>\n"
        f"Stock   : <b>{symbol}</b>\n"
        f"Entry   : ₹{entry_price}\n"
        f"Exit    : ₹{exit_price}\n"
        f"Qty     : {qty}\n"
        f"P&amp;L : <b>₹{pnl:+.2f}</b>"
    )


def notify_no_trade(reason: str):
    _telegram_send(f"⏸️ <b>NO TRADE TODAY</b>\n{reason}")


def notify_daily_summary(trades: list):
    if not trades:
        _telegram_send("📊 <b>Daily Summary</b>\nNo trades today.")
        return

    total_pnl = sum(t.get("gross_pnl", 0) for t in trades)
    wins  = sum(1 for t in trades if t.get("gross_pnl", 0) > 0)
    loses = len(trades) - wins
    emoji = "✅" if total_pnl > 0 else "❌"

    lines = [f"📊 <b>Daily Summary {emoji}</b>"]
    for t in trades:
        icon = "✅" if t.get("gross_pnl", 0) > 0 else "❌"
        lines.append(
            f"{icon} {t.get('symbol')} {t.get('signal')}  "
            f"₹{t.get('gross_pnl', 0):+.2f}  [{t.get('exit_reason','')}]"
        )
    lines.append(f"\nTotal P&amp;L : <b>₹{total_pnl:+.2f}</b>")
    lines.append(f"W/L           : {wins}/{loses}")

    _telegram_send("\n".join(lines))


# ═══════════════════════════════════════════════════════════════════════════════
#  SECTION 8: LOGGER SETUP (stdout/stderr → daily log file)
# ═══════════════════════════════════════════════════════════════════════════════

class _Tee:
    """Writes one stream of data to multiple destinations (stdout + file)."""

    def __init__(self, *streams):
        self.streams = streams

    def write(self, data):
        for s in self.streams:
            try:
                s.write(data)
            except Exception:
                pass

    def flush(self):
        for s in self.streams:
            try:
                s.flush()
            except Exception:
                pass

    def isatty(self):
        try:
            return self.streams[0].isatty()
        except Exception:
            return False


_log_file_handle = None


def setup_file_logging() -> str:
    """
    Installs the stdout/stderr → file mirror.
    Idempotent: a second call is a no-op.
    Returns the path of the log file being written to.
    """
    global _log_file_handle
    if _log_file_handle is not None:
        return _log_file_handle.name

    os.makedirs(config.LOG_DIR, exist_ok=True)
    log_path = os.path.join(
        config.LOG_DIR,
        datetime.now().strftime("%Y-%m-%d") + ".log"
    )

    _log_file_handle = open(
        log_path, "a", encoding="utf-8", errors="replace", buffering=1
    )

    _log_file_handle.write(
        f"\n{'='*70}\n"
        f"  [LOG START] {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}  "
        f"pid={os.getpid()}\n"
        f"{'='*70}\n"
    )
    _log_file_handle.flush()

    sys.stdout = _Tee(sys.stdout, _log_file_handle)
    sys.stderr = _Tee(sys.stderr, _log_file_handle)

    return log_path


# ═══════════════════════════════════════════════════════════════════════════════
#  SECTION 9: SCHEDULER HELPERS
# ═══════════════════════════════════════════════════════════════════════════════

def is_trading_day(d=None) -> bool:
    from datetime import date as _date
    if d is None:
        d = _date.today()
    if d.weekday() >= 5:
        return False
    if d in config.NSE_HOLIDAYS:
        return False
    return True


def next_trading_day(from_date) -> 'date':
    from datetime import date as _date
    d = from_date
    while True:
        d = _date.fromordinal(d.toordinal() + 1)
        if is_trading_day(d):
            return d

