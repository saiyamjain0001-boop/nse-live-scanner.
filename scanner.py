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

# ================= STRATEGY PARAMETERS =================
MIN_LEVERAGE = 5.0           # Only track stocks with >= 5x intraday (MIS) leverage
WINDOW_SECONDS = 60          # Rolling 60-second detection window
PRICE_SPIKE_PCT = 1.2        # Minimum % move within 60 seconds
VOLUME_MULTIPLIER = 3.0      # Current 1-min vol vs avg 1-min vol
MIN_1M_VALUE_CR = 0.5        # Ignore illiquid spikes (under ₹50 Lakh in 60s)
COOLDOWN_SECONDS = 300       # 5-minute cooldown per stock after alert
MAX_INSTRUMENTS = 1990       # Upstox V3 free 'full' mode limit is 2,000 keys
# =======================================================

IST = datetime.timezone(datetime.timedelta(hours=5, minutes=30))
NSE_INSTRUMENTS_URL = "https://assets.upstox.com/market-quote/instruments/exchange/NSE.json.gz"
UPSTOX_DOCS_URL = "https://upstox.com/developer/api-documentation/instruments/"
NIFTY_500_URL = "https://www.niftyindices.com/IndexConstituent/ind_nifty500list.csv"

tick_history = defaultdict(deque)
vol_baseline = defaultdict(lambda: deque(maxlen=15))
last_alert_time = {}
last_minute_bucket = {}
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
    """Loads all NSE stocks with >= 5x intraday (MIS) leverage from Upstox."""
    # 1. Try Upstox official MIS Instruments file (contains exact intraday_leverage)
    for mis_url in find_upstox_mis_urls():
        try:
            print(f"Checking Upstox MIS file: {mis_url}")
            mis_data = fetch_json_gz(mis_url)
            mapping = {}
            for item in mis_data:
                if (
                    item.get("segment") == "NSE_EQ"
                    and item.get("instrument_type") == "EQ"
                    and float(item.get("intraday_leverage") or 0) >= MIN_LEVERAGE
                ):
                    mapping[item["instrument_key"]] = item["trading_symbol"]
            if mapping:
                print(f"Loaded {len(mapping)} NSE 5x MIS stocks from Upstox MIS file.")
                return dict(list(mapping.items())[:MAX_INSTRUMENTS]), "Upstox Official 5x MIS List"
        except Exception as e:
            print(f"MIS URL skipped ({mis_url}): {e}")

    # 2. Fallback: Download NSE.json.gz and load Nifty 500 + all F&O cash stocks
    print("Falling back to Nifty 500 + F&O cash stocks (Upstox 5x intraday universe)...")
    nse_data = fetch_json_gz(NSE_INSTRUMENTS_URL)

    # Check if NSE.json.gz itself has intraday_leverage
    direct_5x = {
        item["instrument_key"]: item["trading_symbol"]
        for item in nse_data
        if item.get("segment") == "NSE_EQ"
        and item.get("instrument_type") == "EQ"
        and float(item.get("intraday_leverage") or 0) >= MIN_LEVERAGE
    }
    if direct_5x:
        return dict(list(direct_5x.items())[:MAX_INSTRUMENTS]), "Upstox NSE 5x List"

    target_symbols = {
        item.get("underlying_symbol")
        for item in nse_data
        if item.get("segment") == "NSE_FO"
        and item.get("instrument_type") == "FUT"
        and item.get("underlying_type") == "EQUITY"
    }

    try:
        headers = {"User-Agent": "Mozilla/5.0"}
        csv_text = requests.get(NIFTY_500_URL, headers=headers, timeout=20).text
        for row in csv.DictReader(io.StringIO(csv_text)):
            sym = (row.get("Symbol") or "").strip()
            if sym:
                target_symbols.add(sym)
    except Exception as e:
        print(f"Nifty 500 CSV fetch warning: {e}")

    mapping = {}
    for item in nse_data:
        if (
            item.get("segment") == "NSE_EQ"
            and item.get("instrument_type") == "EQ"
            and item.get("trading_symbol") in target_symbols
        ):
            mapping[item["instrument_key"]] = item["trading_symbol"]

    print(f"Loaded {len(mapping)} Nifty 500 + F&O stocks.")
    return dict(list(mapping.items())[:MAX_INSTRUMENTS]), "Nifty 500 + F&O (5x Intraday)"


def process_tick(inst_key: str, ltp: float, cum_vol: int, day_high: float, day_low: float):
    now = time.time()
    symbol = key_to_symbol.get(inst_key)
    if not symbol or ltp <= 0 or cum_vol <= 0:
        return

    history = tick_history[symbol]
    history.append((now, ltp, cum_vol))

    while history and (now - history[0][0]) > WINDOW_SECONDS:
        history.popleft()

    if len(history) < 2:
        return

    old_ts, old_ltp, old_vol = history[0]
    if old_ltp <= 0:
        return

    pct_change = ((ltp - old_ltp) / old_ltp) * 100.0
    vol_60s = max(0, cum_vol - old_vol)
    value_cr = (vol_60s * ltp) / 1e7

    current_minute = int(now // 60)
    if last_minute_bucket.get(symbol) != current_minute:
        if vol_60s > 0:
            vol_baseline[symbol].append(vol_60s)
        last_minute_bucket[symbol] = current_minute

    if len(vol_baseline[symbol]) < 5:
        return

    avg_1m_vol = sum(vol_baseline[symbol]) / len(vol_baseline[symbol])
    if avg_1m_vol <= 0:
        return

    rvol = vol_60s / avg_1m_vol

    if (
        abs(pct_change) >= PRICE_SPIKE_PCT
        and rvol >= VOLUME_MULTIPLIER
        and value_cr >= MIN_1M_VALUE_CR
    ):
        if now - last_alert_time.get(symbol, 0) >= COOLDOWN_SECONDS:
            last_alert_time[symbol] = now
            direction = "UP" if pct_change > 0 else "DOWN"
            emoji = "🚀" if direction == "UP" else "🔻"

            tag = ""
            if direction == "UP" and day_high > 0 and ltp >= day_high * 0.999:
                tag = "🔥 *DAY HIGH BREAKOUT*\n"
            elif direction == "DOWN" and day_low > 0 and ltp <= day_low * 1.001:
                tag = "🧊 *DAY LOW BREAKDOWN*\n"

            chart_url = f"https://in.tradingview.com/chart/?symbol=NSE:{symbol}"
            msg = (
                f"{emoji} *{symbol}* (`NSE 5x`)\n"
                f"{tag}"
                f"• 60s Move: *{pct_change:+.2f}%*\n"
                f"• LTP: *₹{ltp:.2f}*\n"
                f"• Vol Surge: *{rvol:.1f}x* avg (₹{value_cr:.2f} Cr / 60s)\n"
                f"• Time: `{now_ist().strftime('%H:%M:%S')} IST`\n"
                f"• [Open Chart]({chart_url})"
            )
            print(msg.replace("*", ""))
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
        print(f"Upstox V3 Connected! Subscribing to {len(instrument_keys)} 5x stocks...")
        # Subscribe in batches of 500 for stable WebSocket framing
        for i in range(0, len(instrument_keys), 500):
            streamer.subscribe(instrument_keys[i : i + 500], "full")
            time.sleep(0.2)
        send_telegram_async(
            f"✅ *Upstox 5x Scanner Live*\n"
            f"• Tracking *{len(instrument_keys)}* stocks\n"
            f"• Source: `{source_label}`\n"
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

                day_high, day_low = 0.0, 0.0
                for candle in market_ff.get("marketOHLC", {}).get("ohlc", []):
                    if candle.get("interval") == "1d":
                        day_high = float(candle.get("high", 0))
                        day_low = float(candle.get("low", 0))
                        if cum_vol == 0:
                            cum_vol = int(candle.get("vol", 0))
                        break

                process_tick(inst_key, ltp, cum_vol, day_high, day_low)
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
    
