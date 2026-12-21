import os
import re
import io
import csv
import gzip
import json
import time
import datetime
import threading
from collections import deque, defaultdict

import requests
import upstox_client

# ================= CREDENTIALS (FROM GITHUB SECRETS) =================
ACCESS_TOKEN = os.getenv("UPSTOX_ACCESS_TOKEN")
TG_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN")
TG_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID")
RUN_MINUTES = int(os.getenv("RUN_MINUTES", "205"))

# ================= QUALITY & LIQUIDITY FILTERS =================
MIN_LEVERAGE = 5.0            # Only track >= 5x intraday (MIS) stocks
MIN_DAY_TURNOVER_CR = 10.0    # Stock must have >= ₹10 Cr traded today
MAX_SPREAD_PCT = 0.15         # Max 0.15% bid-ask spread (high liquidity only)
COOLDOWN_SECONDS = 900        # 15-minute cooldown per stock after an alert
MAX_INSTRUMENTS = 1990        # Upstox V3 free 'full' mode limit
MAX_HISTORY_SECONDS = 960     # Keep 16 mins of tick data for 1m/3m/5m/15m

# Timeframe rules: (seconds, label, min_pct_move, min_rvol, min_window_cr)
TIMEFRAMES = [
    (900, "15m", 2.8, 2.5, 15.0),
    (300, "5m",  2.0, 3.0,  7.0),
    (180, "3m",  1.5, 3.5,  4.5),
    (60,  "1m",  1.0, 4.0,  2.0),
]
# ===============================================================

IST = datetime.timezone(datetime.timedelta(hours=5, minutes=30))
NSE_INSTRUMENTS_URL = "https://assets.upstox.com/market-quote/instruments/exchange/NSE.json.gz"
UPSTOX_DOCS_URL = "https://upstox.com/developer/api-documentation/instruments/"
NIFTY_500_URL = "https://www.niftyindices.com/IndexConstituent/ind_nifty500list.csv"

tick_history = defaultdict(deque)
vol_baseline = defaultdict(lambda: deque(maxlen=20))
last_alert_time = {}
last_minute_bucket = {}
last_minute_vol = {}
key_to_symbol = {}


def now_ist():
    return datetime.datetime.now(IST)


def send_telegram_async(message: str):
    def _post():
        url = f"https://api.telegram.org/bot{TG_TOKEN}/sendMessage"
        try:
            requests.post(
                url,
                json={
                    "chat_id": TG_CHAT_ID,
                    "text": message,
                    "parse_mode": "Markdown",
                    "disable_web_page_preview": True,
                },
                timeout=3,
            )
        except Exception as e:
            print(f"[Telegram Error] {e}")

    threading.Thread(target=_post, daemon=True).start()


def fetch_json_gz(url: str):
    resp = requests.get(url, timeout=60)
    resp.raise_for_status()
    return json.loads(gzip.decompress(resp.content).decode("utf-8"))


def find_upstox_mis_urls() -> list:
    candidates = [
        "https://assets.upstox.com/market-quote/instruments/MIS/NSE.json.gz",
        "https://assets.upstox.com/market-quote/instruments/exchange/NSE_MIS.json.gz",
    ]
    try:
        html = requests.get(UPSTOX_DOCS_URL, timeout=15).text
        found = re.findall(
            r"https://assets\.upstox\.com/[^\s\"'<>]*?mis[^\s\"'<>]*?nse[^\s\"'<>]*?\.json\.gz|"
            r"https://assets\.upstox\.com/[^\s\"'<>]*?nse[^\s\"'<>]*?mis[^\s\"'<>]*?\.json\.gz",
            html,
            flags=re.IGNORECASE,
        )
        for url in found:
            if url not in candidates:
                candidates.insert(0, url)
    except Exception:
        pass
    return candidates


def load_5x_mis_equity_keys() -> tuple[dict, str]:
    """Loads all NSE stocks with >= 5x intraday (MIS) leverage."""
    for mis_url in find_upstox_mis_urls():
        try:
            mis_data = fetch_json_gz(mis_url)
            mapping = {
                item["instrument_key"]: item["trading_symbol"]
                for item in mis_data
                if item.get("segment") == "NSE_EQ"
                and item.get("instrument_type") == "EQ"
                and float(item.get("intraday_leverage") or 0) >= MIN_LEVERAGE
            }
            if mapping:
                return dict(list(mapping.items())[:MAX_INSTRUMENTS]), "Upstox 5x MIS"
        except Exception:
            pass

    nse_data = fetch_json_gz(NSE_INSTRUMENTS_URL)
    target_symbols = {
        item.get("underlying_symbol")
        for item in nse_data
        if item.get("segment") == "NSE_FO"
        and item.get("instrument_type") == "FUT"
        and item.get("underlying_type") == "EQUITY"
    }

    try:
        csv_text = requests.get(
            NIFTY_500_URL, headers={"User-Agent": "Mozilla/5.0"}, timeout=20
        ).text
        for row in csv.DictReader(io.StringIO(csv_text)):
            sym = (row.get("Symbol") or "").strip()
            if sym:
                target_symbols.add(sym)
    except Exception:
        pass

    mapping = {
        item["instrument_key"]: item["trading_symbol"]
        for item in nse_data
        if item.get("segment") == "NSE_EQ"
        and item.get("instrument_type") == "EQ"
        and item.get("trading_symbol") in target_symbols
    }
    return dict(list(mapping.items())[:MAX_INSTRUMENTS]), "Nifty 500 + F&O (5x)"


def get_window_stats(history: deque, now: float, window_sec: int, ltp: float, cum_vol: int):
    """Returns (pct_change, vol_in_window, value_cr) if enough history exists."""
    target_ts = now - window_sec
    if not history or (now - history[0][0]) < window_sec * 0.85:
        return None

    ref_tick = None
    for ts, old_ltp, old_vol in history:
        if ts >= target_ts:
            ref_tick = (ts, old_ltp, old_vol)
            break

    if not ref_tick or ref_tick[1] <= 0:
        return None

    _, old_ltp, old_vol = ref_tick
    pct = ((ltp - old_ltp) / old_ltp) * 100.0
    vol = max(0, cum_vol - old_vol)
    val_cr = (vol * ltp) / 1e7
    return pct, vol, val_cr


def process_tick(
    inst_key: str,
    ltp: float,
    cum_vol: int,
    vwap: float,
    day_high: float,
    day_low: float,
    spread_pct: float,
):
    now = time.time()
    symbol = key_to_symbol.get(inst_key)
    if not symbol or ltp <= 0 or cum_vol <= 0:
        return

    history = tick_history[symbol]
    history.append((now, ltp, cum_vol))
    while history and (now - history[0][0]) > MAX_HISTORY_SECONDS:
        history.popleft()

    # Update 1-minute volume baseline
    current_minute = int(now // 60)
    prev_min = last_minute_bucket.get(symbol)
    if prev_min is None:
        last_minute_bucket[symbol] = current_minute
        last_minute_vol[symbol] = cum_vol
    elif prev_min != current_minute:
        min_vol = max(0, cum_vol - last_minute_vol.get(symbol, cum_vol))
        if min_vol > 0:
            vol_baseline[symbol].append(min_vol)
        last_minute_bucket[symbol] = current_minute
        last_minute_vol[symbol] = cum_vol

    # Wait for 8 minutes of volume baseline + skip first 10 mins of market open noise
    ist_now = now_ist()
    if ist_now.hour == 9 and ist_now.minute < 25:
        return
    if len(vol_baseline[symbol]) < 8:
        return
    if now - last_alert_time.get(symbol, 0) < COOLDOWN_SECONDS:
        return

    # Strict Liquidity Filters
    day_turnover_cr = (cum_vol * ltp) / 1e7
    if day_turnover_cr < MIN_DAY_TURNOVER_CR:
        return
    if spread_pct > MAX_SPREAD_PCT:
        return

    avg_1m_vol = sum(vol_baseline[symbol]) / len(vol_baseline[symbol])
    if avg_1m_vol <= 0:
        return

    # Calculate 1m, 3m, 5m, 15m snapshot
    tf_snapshots = {}
    triggered = None

    for sec, label, min_pct, min_rvol, min_cr in TIMEFRAMES:
        stats = get_window_stats(history, now, sec, ltp, cum_vol)
        if not stats:
            continue
        pct, vol, val_cr = stats
        rvol = (vol / (sec / 60.0)) / avg_1m_vol
        tf_snapshots[label] = pct

        if (
            triggered is None
            and abs(pct) >= min_pct
            and rvol >= min_rvol
            and val_cr >= min_cr
        ):
            triggered = (label, pct, rvol, val_cr)

    if not triggered:
        return

    tf_label, pct_change, rvol, val_cr = triggered
    is_bullish = pct_change > 0

    # Strict VWAP Alignment Gate (No counter-VWAP traps)
    if vwap > 0:
        if is_bullish and ltp <= vwap:
            return
        if not is_bullish and ltp >= vwap:
            return

    # Count how many timeframes agree with the direction
    aligned_tfs = sum(
        1 for p in tf_snapshots.values() if (p > 0.3 if is_bullish else p < -0.3)
    )

    # Classify High-Quality Setup Basis
    setup_basis = None
    if is_bullish and day_high > 0 and ltp >= day_high * 0.9985:
        setup_basis = "🔥 HIGH-VOLUME DAY HIGH BREAKOUT"
    elif not is_bullish and day_low > 0 and ltp <= day_low * 1.0015:
        setup_basis = "🧊 HIGH-VOLUME DAY LOW BREAKDOWN"
    elif is_bullish and rvol >= 4.0 and aligned_tfs >= 2:
        setup_basis = "🚀 INSTITUTIONAL MOMENTUM SURGE"
    elif not is_bullish and rvol >= 4.0 and aligned_tfs >= 2:
        setup_basis = "🔻 INSTITUTIONAL SELL-OFF / DISTRIBUTION"

    # Reject if it doesn't match a high-conviction setup
    if not setup_basis:
        return

    last_alert_time[symbol] = now
    vwap_status = (
        f"Above VWAP (+{((ltp - vwap) / vwap) * 100:.2f}%)"
        if (vwap > 0 and is_bullish)
        else f"Below VWAP ({((ltp - vwap) / vwap) * 100:.2f}%)"
        if vwap > 0
        else "N/A"
    )

    mtf_line = " | ".join(
        f"{k}: `{v:+.2f}%`" for k, v in tf_snapshots.items()
    )
    chart_url = f"https://in.tradingview.com/chart/?symbol=NSE:{symbol}"

    msg = (
        f"*{symbol}* (`NSE 5x` | Liquid)\n"
        f"{setup_basis}\n"
        f"⏱ *Trigger Timeframe:* `{tf_label} Momentum`\n"
        f"🕒 *Alert Time:* `{ist_now.strftime('%H:%M:%S')} IST`\n"
        f"• *Move ({tf_label}):* `{pct_change:+.2f}%` | *LTP:* `₹{ltp:.2f}`\n"
        f"• *Volume:* `{rvol:.1f}x` avg (`₹{val_cr:.2f} Cr` in {tf_label})\n"
        f"• *Day Turnover:* `₹{day_turnover_cr:.1f} Cr` | *Spread:* `{spread_pct:.2f}%`\n"
        f"• *VWAP:* {vwap_status}\n"
        f"• *MTF:* {mtf_line}\n"
        f"• [Open TradingView Chart]({chart_url})"
    )
    print(msg.replace("*", "").replace("`", ""))
    send_telegram_async(msg)


def main():
    global key_to_symbol
    start_time = time.time()
    key_to_symbol, source_label = load_5x_mis_equity_keys()
    instrument_keys = list(key_to_symbol.keys())

    configuration = upstox_client.Configuration()
    configuration.access_token = ACCESS_TOKEN
    api_client = upstox_client.ApiClient(configuration)

    streamer = upstox_client.MarketDataStreamerV3(api_client)
    streamer.auto_reconnect(True, 10, 5)

    def on_open():
        for i in range(0, len(instrument_keys), 500):
            streamer.subscribe(instrument_keys[i : i + 500], "full")
            time.sleep(0.2)
        send_telegram_async(
            f"✅ *Pro Quality Scanner Live (1m/3m/5m/15m)*\n"
            f"• Universe: *{len(instrument_keys)}* stocks (`{source_label}`)\n"
            f"• Filters: `≥₹10Cr Day Vol` | `VWAP Aligned` | `≤0.15% Spread`\n"
            f"• Started: `{now_ist().strftime('%H:%M')} IST`"
        )

    def on_message(message):
        feeds = message.get("feeds", {})
        for inst_key, feed_data in feeds.items():
            try:
                market_ff = feed_data.get("fullFeed", {}).get("marketFF", {})
                if not market_ff:
                    continue

                ltp = float(market_ff.get("ltpc", {}).get("ltp", 0))
                cum_vol = int(market_ff.get("vtt", 0))
                vwap = float(market_ff.get("atp", 0))

                # Extract Bid-Ask Spread for liquidity check
                spread_pct = 0.0
                quotes = market_ff.get("marketLevel", {}).get("bidAskQuote", [])
                if quotes and ltp > 0:
                    bid = float(quotes[0].get("bidP", 0))
                    ask = float(quotes[0].get("askP", 0))
                    if bid > 0 and ask > 0:
                        spread_pct = ((ask - bid) / ltp) * 100.0

                day_high, day_low = 0.0, 0.0
                for candle in market_ff.get("marketOHLC", {}).get("ohlc", []):
                    if candle.get("interval") == "1d":
                        day_high = float(candle.get("high", 0))
                        day_low = float(candle.get("low", 0))
                        if cum_vol == 0:
                            cum_vol = int(candle.get("vol", 0))
                        break

                process_tick(inst_key, ltp, cum_vol, vwap, day_high, day_low, spread_pct)
            except Exception as e:
                print(f"[Tick Error - {inst_key}] {e}")

    def on_error(error):
        print(f"[WebSocket Error] {error}")

    def on_close():
        print("Upstox WebSocket Closed.")

    streamer.on("open", on_open)
    streamer.on("message", on_message)
    streamer.on("error", on_error)
    streamer.on("close", on_close)

    def stop_watcher():
        while True:
            elapsed_mins = (time.time() - start_time) / 60.0
            current = now_ist()
            market_over = current.hour > 15 or (current.hour == 15 and current.minute >= 31)

            if elapsed_mins >= RUN_MINUTES or market_over:
                if market_over:
                    send_telegram_async("🛑 *Market Closed (3:31 PM IST).* Scanner stopped.")
                streamer.disconnect()
                os._exit(0)
            time.sleep(20)

    threading.Thread(target=stop_watcher, daemon=True).start()
    streamer.connect()


if __name__ == "__main__":
    main()
