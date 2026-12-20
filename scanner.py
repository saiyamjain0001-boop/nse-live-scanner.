import os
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
WINDOW_SECONDS = 60          # Rolling 60-second detection window
PRICE_SPIKE_PCT = 1.2        # Minimum % move within 60 seconds
VOLUME_MULTIPLIER = 3.0      # Current 1-min vol vs avg 1-min vol
MIN_1M_VALUE_CR = 0.5        # Ignore illiquid spikes (under ₹50 Lakh in 60s)
COOLDOWN_SECONDS = 300       # 5-minute cooldown per stock after alert
# =======================================================

IST = datetime.timezone(datetime.timedelta(hours=5, minutes=30))
NSE_INSTRUMENTS_URL = "https://assets.upstox.com/market-quote/instruments/exchange/NSE.json.gz"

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
                json={"chat_id": TG_CHAT_ID, "text": message, "parse_mode": "Markdown"},
                timeout=3,
            )
        except Exception as e:
            print(f"[Telegram Error] {e}")

    threading.Thread(target=_post, daemon=True).start()


def load_fno_equity_keys() -> dict:
    print("Downloading Upstox NSE Instrument Master...")
    resp = requests.get(NSE_INSTRUMENTS_URL, timeout=60)
    resp.raise_for_status()
    data = json.loads(gzip.decompress(resp.content).decode("utf-8"))

    fno_underlyings = {
        item.get("underlying_symbol")
        for item in data
        if item.get("segment") == "NSE_FO"
        and item.get("instrument_type") == "FUT"
        and item.get("underlying_type") == "EQUITY"
    }

    mapping = {}
    for item in data:
        if (
            item.get("segment") == "NSE_EQ"
            and item.get("instrument_type") == "EQ"
            and item.get("trading_symbol") in fno_underlyings
        ):
            mapping[item["instrument_key"]] = item["trading_symbol"]

    print(f"Loaded {len(mapping)} liquid NSE F&O cash stocks.")
    return mapping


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
                tag = "🔥 *DAY HIGH BREAKOUT*"
            elif direction == "DOWN" and day_low > 0 and ltp <= day_low * 1.001:
                tag = "🧊 *DAY LOW BREAKDOWN*"

            msg = (
                f"{emoji} *{symbol}* (`NSE`)\n"
                f"{tag}\n"
                f"• 60s Move: *{pct_change:+.2f}%*\n"
                f"• LTP: *₹{ltp:.2f}*\n"
                f"• Vol Surge: *{rvol:.1f}x* avg (₹{value_cr:.2f} Cr / 60s)\n"
                f"• Time: `{now_ist().strftime('%H:%M:%S')} IST`"
            )
            print(msg.replace("*", ""))
            send_telegram_async(msg)


def main():
    global key_to_symbol
    start_time = time.time()
    key_to_symbol = load_fno_equity_keys()
    instrument_keys = list(key_to_symbol.keys())

    configuration = upstox_client.Configuration()
    configuration.access_token = ACCESS_TOKEN
    api_client = upstox_client.ApiClient(configuration)

    streamer = upstox_client.MarketDataStreamerV3(api_client)
    streamer.auto_reconnect(True, 10, 5)

    def on_open():
        print(f"Upstox V3 Connected! Tracking {len(instrument_keys)} stocks...")
        streamer.subscribe(instrument_keys, "full")
        send_telegram_async(
            f"✅ *Upstox Cloud Scanner Live*\n"
            f"Tracking {len(instrument_keys)} F&O stocks ({now_ist().strftime('%H:%M')} IST)."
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
    
