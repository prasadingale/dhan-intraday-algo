# ─────────────────────────────────────────────────────────────────────────────
#  strategy.py  —  Pure trading math & entry/exit rules (NO broker code)
#
#  Input  → stock security_id
#  Output → "LONG" / "SHORT" / "NO SIGNAL"
#
#  To change strategy → edit ONLY this file. Nothing else breaks.
#
#  This file imports config (for indicator parameters) and broker_client
#  ONLY for HEADERS and candle fetching. It never places orders.
# ─────────────────────────────────────────────────────────────────────────────

import requests
import pandas as pd
import numpy as np
from datetime import datetime, timedelta

import config
from broker_client import HEADERS


# ─── CANDLE FETCH ─────────────────────────────────────────────────────────────

def get_candles(security_id: str) -> pd.DataFrame | None:
    """
    Fetches latest NUM_CANDLES candles for a stock at CANDLE_TIMEFRAME interval.

    Returns DataFrame: timestamp, open, high, low, close, volume
    Returns None on any failure.
    """
    valid_timeframes = [1, 5, 15, 25, 60]
    if config.CANDLE_TIMEFRAME not in valid_timeframes:
        print(f"❌ Invalid CANDLE_TIMEFRAME {config.CANDLE_TIMEFRAME}. Use: {valid_timeframes}")
        return None

    candles_per_day = 375 // config.CANDLE_TIMEFRAME
    days_needed     = max(10, (config.NUM_CANDLES // candles_per_day) + 5)

    to_dt   = datetime.now()
    from_dt = to_dt - timedelta(days=days_needed)

    payload = {
        "securityId"      : str(security_id),
        "exchangeSegment" : "NSE_EQ",
        "instrument"      : "EQUITY",
        "interval"        : str(config.CANDLE_TIMEFRAME),
        "oi"              : False,
        "fromDate"        : from_dt.strftime("%Y-%m-%d 09:15:00"),
        "toDate"          : to_dt.strftime("%Y-%m-%d %H:%M:%S"),
    }

    try:
        req_headers = {
            "Accept"       : "application/json",
            "Content-Type" : "application/json",
            "access-token" : config.get_access_token(),
            "client-id"    : config.CLIENT_ID,
        }
        r = requests.post(
            "https://api.dhan.co/v2/charts/intraday",
            json=payload,
            headers=req_headers,
            timeout=15
        )

        # Auto-recover if token expired mid-day (HTTP 401)
        if r.status_code == 401:
            err_text = r.text[:200]
            print(f"❌ Candle fetch error 401 Unauthorized: {err_text}")
            print(f"  🔄 Attempting automatic token refresh via TOTP...")
            try:
                import broker_client
                fresh_token = broker_client.generate_token()
                if fresh_token:
                    req_headers["access-token"] = fresh_token
                    r = requests.post(
                        "https://api.dhan.co/v2/charts/intraday",
                        json=payload,
                        headers=req_headers,
                        timeout=15
                    )
                    if r.status_code == 200:
                        print("  ✅ Token refreshed successfully. Candle fetch recovered!")
            except Exception as e_refresh:
                print(f"  ⚠️ Token auto-refresh failed: {e_refresh}")

        if r.status_code != 200:
            err_msg = ""
            try:
                err_data = r.json()
                err_msg = err_data.get("message") or err_data.get("remarks") or err_data.get("errorMessage") or r.text[:200]
            except Exception:
                err_msg = r.text[:200]
            print(f"❌ Candle fetch error {r.status_code}: {err_msg}")
            return None

        data = r.json()

        df = pd.DataFrame({
            "timestamp" : (
                pd.to_datetime(data["timestamp"], unit="s")
                  .tz_localize("UTC")
                  .tz_convert("Asia/Kolkata")
                  .tz_localize(None)
            ),
            "open"   : data["open"],
            "high"   : data["high"],
            "low"    : data["low"],
            "close"  : data["close"],
            "volume" : data["volume"],
        })

        df = df.sort_values("timestamp").tail(config.NUM_CANDLES).reset_index(drop=True)
        print(f"  📊 {len(df)} candles fetched | Security: {security_id} | {config.CANDLE_TIMEFRAME}m")
        return df

    except Exception as e:
        print(f"❌ Candle fetch exception: {e}")
        return None


# ─── INDICATOR 1: Volume Weighted Trend (VWT) ─────────────────────────────────

def _volume_weighted_trend(df: pd.DataFrame) -> int:
    """
    Returns trend of LATEST candle:  1 = green (bullish),  -1 = red (bearish)
    """
    close  = df["close"]
    high   = df["high"]
    low    = df["low"]
    volume = df["volume"]
    length = config.VWT_VWMA_LENGTH
    mult   = config.VWT_ATR_MULTIPLIER

    # VWMA
    vwma = (close * volume).rolling(length).sum() / volume.rolling(length).sum()

    # ATR uses Simple MA
    prev_close = close.shift(1)
    tr = pd.concat([
        high - low,
        (high - prev_close).abs(),
        (low  - prev_close).abs(),
    ], axis=1).max(axis=1)
    atr = tr.rolling(length).mean()

    upper_band = vwma + atr * mult
    lower_band = vwma - atr * mult

    # Walk forward maintaining state
    c_arr = close.values
    u_arr = upper_band.values
    l_arr = lower_band.values

    trend_val = 0
    for i in range(len(c_arr)):
        u = u_arr[i]
        l = l_arr[i]
        c = c_arr[i]
        if np.isnan(u) or np.isnan(l):
            continue
        if c > u:
            trend_val = 1
        elif c < l:
            trend_val = -1

    return trend_val


# ─── INDICATOR 2: Supertrend ──────────────────────────────────────────────────

def _supertrend(df: pd.DataFrame) -> int:
    """
    Returns trend of LATEST candle:  1 = green (uptrend),  -1 = red (downtrend)
    Replicates TradingView ta.supertrend() exactly.
    """
    close  = df["close"]
    high   = df["high"]
    low    = df["low"]
    period = config.ST_ATR_PERIOD
    factor = config.ST_FACTOR

    # ATR uses RMA (Wilder's smoothing)
    prev_close = close.shift(1)
    tr = pd.concat([
        high - low,
        (high - prev_close).abs(),
        (low  - prev_close).abs(),
    ], axis=1).max(axis=1)
    atr = tr.ewm(alpha=1 / period, adjust=False).mean()

    hl2         = (high + low) / 2
    basic_upper = hl2 + factor * atr
    basic_lower = hl2 - factor * atr

    fu_arr = basic_upper.values.copy()
    fl_arr = basic_lower.values.copy()
    c_arr  = close.values
    bu_arr = basic_upper.values
    bl_arr = basic_lower.values

    direction = 1

    for i in range(1, len(c_arr)):
        fu_arr[i] = bu_arr[i] if (bu_arr[i] < fu_arr[i - 1] or c_arr[i - 1] > fu_arr[i - 1]) else fu_arr[i - 1]
        fl_arr[i] = bl_arr[i] if (bl_arr[i] > fl_arr[i - 1] or c_arr[i - 1] < fl_arr[i - 1]) else fl_arr[i - 1]

        if direction == 1 and c_arr[i] > fu_arr[i]:
            direction = -1
        elif direction == -1 and c_arr[i] < fl_arr[i]:
            direction = 1

    return 1 if direction == -1 else -1


# ─── MAIN PUBLIC FUNCTION ─────────────────────────────────────────────────────

def get_signal(security_id: str) -> tuple[str, float | None]:
    """
    Fetches candles for a stock and returns its trade signal.

    Returns:
        ("LONG",      entry_ltp)   — both indicators bullish
        ("SHORT",     entry_ltp)   — both indicators bearish
        ("NO SIGNAL", None)        — indicators disagree OR candle fetch failed
    """
    df = get_candles(security_id)

    if df is None or len(df) < config.VWT_VWMA_LENGTH:
        print(f"  ⚠️  Not enough candles for signal on {security_id}")
        return "NO SIGNAL", None

    vwt = _volume_weighted_trend(df)
    st  = _supertrend(df)

    entry_ltp = float(df["close"].iloc[-1])

    if vwt == 1 and st == 1:
        return "LONG", entry_ltp
    elif vwt == -1 and st == -1:
        return "SHORT", entry_ltp
    else:
        return "NO SIGNAL", None


# ─── STANDALONE TEST ──────────────────────────────────────────────────────────

if __name__ == "__main__":
    test_id = "14255"
    signal, ltp = get_signal(test_id)
    print(f"\nSignal: {signal}  |  LTP: {ltp}")

