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
RUN_MINUTES = int(os.getenv("RUN_MINUTES", "350"))

# ================= V3.0 MOMENTUM + TARGET/SL TRACKER FILTERS =================
BENCHMARK_KEY = "NSE_INDEX|Nifty 500"
MIN_LEVERAGE = 5.0            # Only >= 5x intraday (MIS) stocks
MIN_DAY_TURNOVER_CR = 5.0     # >= ₹5 Cr traded today
MAX_SPREAD_PCT = 0.15         # <= 0.15% bid-ask spread
MIN_RS_PCT = 1.0              # Beat/lag Nifty 500 by >= 1.0%
MIN_OB_RATIO = 1.05           # Light orderbook confirmation
MIDDAY_MIN_RVOL = 5.0         # Stricter volume gate during 11:30–13:45 chop
MOMENTUM_MIN_DAY_PCT = 3.0    # Require >= 3.0% intraday move
COOLDOWN_SECONDS = 900        # 15-minute cooldown per stock
MAX_INSTRUMENTS = 1989        # Leave 1 slot for Nifty 500 benchmark
MAX_HISTORY_SECONDS = 960     # 16 mins of tick history for 1m/3m/5m/15m

# Timeframe rules: (seconds, label, min_pct_move, min_rvol, min_window_cr)
TIMEFRAMES = [
    (900, "15m", 2.0, 2.5, 3.0),
    (300, "5m",  1.3, 3.0, 1.5),
    (180, "3m",  1.0, 3.5, 1.0),
    (60,  "1m",  0.6, 3.5, 0.5),
]
# =============================================================================

IST = datetime.timezone(datetime.timedelta(hours=5, minutes=30))
NSE_INSTRUMENTS_URL = "https://assets.upstox.com/market-quote/instruments/exchange/NSE.json.gz"
UPSTOX_DOCS_URL = "https://upstox.com/developer/api-documentation/instruments/"
NIFTY_500_URL = "https://www.niftyindices.com/IndexConstituent/ind_nifty500list.csv"
MOMENTUM_50_URL = "https://www.niftyindices.com/IndexConstituent/ind_nifty500Momentum50_list.csv"

tick_history = defaultdict(deque)
vol_baseline = defaultdict(lambda: deque(maxlen=20))
last_alert_time = {}
last_minute_bucket = {}
last_minute_vol = {}
orb_levels = {}          # symbol -> {"high": float, "low": float}
orb_triggered = set()    # symbols that already fired 15m ORB today
vwap_touch_ts = {}       # symbol -> last timestamp price touched within 0.25% of VWAP

# Live Trade & Success Ratio Tracker
active_trades = {}       # symbol -> {"side", "entry", "sl", "target", "setup", "time"}
trade_stats = {"alerts": 0, "wins": 0, "losses": 0}

key_to_symbol = {}
momentum50_set = set()
nifty500_day_pct = 0.0   # Live Nifty 500 % change vs previous close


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


def send_telegram_sync(message: str):
    """Used right before exit so the final scorecard is guaranteed to deliver."""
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
            timeout=5,
        )
    except Exception as e:
        print(f"[Telegram Sync Error] {e}")


def fetch_json_gz(url: str):
    resp = requests.get(url, timeout=60)
    resp.raise_for_status()
    return json.loads(gzip.decompress(resp.content).decode("utf-8"))


def fetch_csv_symbols(url: str) -> set:
    symbols = set()
    try:
        csv_text = requests.get(
            url, headers={"User-Agent": "Mozilla/5.0"}, timeout=20
        ).text
        for row in csv.DictReader(io.StringIO(csv_text)):
            sym = (row.get("Symbol") or "").strip()
            if sym:
                symbols.add(sym)
    except Exception:
        pass
    return symbols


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


def load_universe() -> tuple[dict, str]:
    """Loads 5x MIS + Nifty 500 + F&O equities and flags Nifty500 Momentum 50."""
    global momentum50_set
    momentum50_set = fetch_csv_symbols(MOMENTUM_50_URL)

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
    target_symbols.update(fetch_csv_symbols(NIFTY_500_URL))
    target_symbols.update(momentum50_set)

    mapping = {
        item["instrument_key"]: item["trading_symbol"]
        for item in nse_data
        if item.get("segment") == "NSE_EQ"
        and item.get("instrument_type") == "EQ"
        and item.get("trading_symbol") in target_symbols
    }
    return dict(list(mapping.items())[:MAX_INSTRUMENTS]), "Nifty 500 + F&O (5x)"


def check_active_trade_exit(symbol: str, ltp: float, ist_now: datetime.datetime):
    """Checks open alerts for Target Hit or SL Hit and sends live Win Rate updates."""
    trade = active_trades.get(symbol)
    if not trade:
        return

    is_buy = trade["side"] == "BUY"
    hit_target = (ltp >= trade["target"]) if is_buy else (ltp <= trade["target"])
    hit_sl = (ltp <= trade["sl"]) if is_buy else (ltp >= trade["sl"])

    if not hit_target and not hit_sl:
        return

    active_trades.pop(symbol, None)

    if hit_target:
        trade_stats["wins"] += 1
        status_header = f"🎯 *TARGET HIT:* `{symbol}` ({trade['side']})"
        exit_price = trade["target"]
    else:
        trade_stats["losses"] += 1
        status_header = f"🛑 *SL HIT:* `{symbol}` ({trade['side']})"
        exit_price = trade["sl"]

    entry = trade["entry"]
    pnl_pct = (
        ((exit_price - entry) / entry) * 100.0
        if is_buy
        else ((entry - exit_price) / entry) * 100.0
    )

    wins = trade_stats["wins"]
    losses = trade_stats["losses"]
    closed = wins + losses
    win_rate = (wins / closed) * 100.0 if closed > 0 else 0.0

    msg = (
        f"{status_header}\n"
        f"• *Setup:* {trade['setup']}\n"
        f"• *Entry:* `₹{entry:.2f}` (`{trade['time']}`) → *Exit:* `₹{ltp:.2f}` (`{ist_now.strftime('%H:%M:%S')} IST`)\n"
        f"• *Result:* `{pnl_pct:+.2f}%` ({'1:2 Target Achieved' if hit_target else 'Stop-Loss Triggered'})\n"
        f"📊 *Today's Success Ratio:* `{win_rate:.1f}%` (`{wins}W - {losses}L` | `{len(active_trades)} Open`)"
    )
    print(msg.replace("*", "").replace("`", ""))
    send_telegram_async(msg)


def get_window_stats(history: deque, now: float, window_sec: int, ltp: float, cum_vol: int):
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


def calculate_trade_plan(ltp: float, vwap: float, is_bullish: bool):
    """Calculates structural Stop-Loss (VWAP or 0.8% capped) and 1:2 R:R Target."""
    if is_bullish:
        vwap_sl = vwap * 0.999 if vwap > 0 else ltp * 0.992
        min_sl = ltp * 0.988   # max 1.2% risk
        max_sl = ltp * 0.996   # min 0.4% room
        sl = max(min_sl, min(max_sl, vwap_sl))
        risk = ltp - sl
        target = ltp + (2.0 * risk)
    else:
        vwap_sl = vwap * 1.001 if vwap > 0 else ltp * 1.008
        max_sl = ltp * 1.012   # max 1.2% risk
        min_sl = ltp * 1.004   # min 0.4% room
        sl = min(max_sl, max(min_sl, vwap_sl))
        risk = sl - ltp
        target = ltp - (2.0 * risk)

    risk_pct = (risk / ltp) * 100.0
    return sl, target, risk_pct


def process_tick(
    inst_key: str,
    ltp: float,
    prev_close: float,
    cum_vol: int,
    vwap: float,
    day_high: float,
    day_low: float,
    spread_pct: float,
    bid_qty: int,
    ask_qty: int,
):
    now = time.time()
    symbol = key_to_symbol.get(inst_key)
    if not symbol or ltp <= 0 or cum_vol <= 0:
        return

    ist_now = now_ist()
    hm = (ist_now.hour, ist_now.minute)

    # 1) Always check open trades for Target Hit / SL Hit first
    check_active_trade_exit(symbol, ltp, ist_now)

    day_turnover_cr = (cum_vol * ltp) / 1e7
    day_pct = ((ltp - prev_close) / prev_close) * 100.0 if prev_close > 0 else 0.0

    # 2) Record 15-Minute Opening Range (9:15 - 9:30 AM IST)
    if (9, 15) <= hm < (9, 30):
        lvl = orb_levels.get(symbol)
        if not lvl:
            orb_levels[symbol] = {"high": ltp, "low": ltp}
        else:
            if ltp > lvl["high"]:
                lvl["high"] = ltp
            if ltp < lvl["low"]:
                lvl["low"] = ltp

    # Track recent VWAP touch for Pullback & Bounce setup
    if vwap > 0 and abs(ltp - vwap) / vwap <= 0.0025:
        vwap_touch_ts[symbol] = now

    # Maintain tick history & 1-minute volume baseline
    history = tick_history[symbol]
    history.append((now, ltp, cum_vol))
    while history and (now - history[0][0]) > MAX_HISTORY_SECONDS:
        history.popleft()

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

    # Session Time-Window Gate: New alerts from 9:30 AM to 3:00 PM IST
    if hm < (9, 30) or hm >= (15, 0):
        return
    if symbol in active_trades:
        return
    if len(vol_baseline[symbol]) < 8:
        return
    if now - last_alert_time.get(symbol, 0) < COOLDOWN_SECONDS:
        return

    # Liquidity & >=3% Intraday Move Gates
    if day_turnover_cr < MIN_DAY_TURNOVER_CR or spread_pct > MAX_SPREAD_PCT:
        return
    if abs(day_pct) < MOMENTUM_MIN_DAY_PCT:
        return

    avg_1m_vol = sum(vol_baseline[symbol]) / len(vol_baseline[symbol])
    if avg_1m_vol <= 0:
        return

    is_midday_chop = (11, 30) <= hm < (13, 45)
    rs_vs_n500 = day_pct - nifty500_day_pct

    tf_snapshots = {}
    triggered = None

    for sec, label, min_pct, min_rvol, min_cr in TIMEFRAMES:
        stats = get_window_stats(history, now, sec, ltp, cum_vol)
        if not stats:
            continue
        pct, vol, val_cr = stats
        rvol = (vol / (sec / 60.0)) / avg_1m_vol
        tf_snapshots[label] = pct

        eff_rvol = max(min_rvol, MIDDAY_MIN_RVOL) if is_midday_chop else min_rvol
        if (
            triggered is None
            and abs(pct) >= min_pct
            and rvol >= eff_rvol
            and val_cr >= min_cr
        ):
            triggered = (label, pct, rvol, val_cr)

    # VWAP Pullback & Bounce check (0.5% bounce off VWAP)
    if not triggered and (now - vwap_touch_ts.get(symbol, 0)) <= 180:
        stats_1m = get_window_stats(history, now, 60, ltp, cum_vol)
        if stats_1m:
            p1, v1, cr1 = stats_1m
            rvol1 = v1 / avg_1m_vol
            min_pb_rvol = MIDDAY_MIN_RVOL if is_midday_chop else 2.5
            if abs(p1) >= 0.5 and rvol1 >= min_pb_rvol and cr1 >= 0.5:
                triggered = ("1m", p1, rvol1, cr1)

    if not triggered:
        return

    tf_label, pct_change, rvol, val_cr = triggered
    is_bullish = pct_change > 0

    # VWAP Alignment Gate
    if vwap > 0:
        if is_bullish and ltp <= vwap:
            return
        if not is_bullish and ltp >= vwap:
            return

    # Nifty 500 Relative Strength Gate
    if is_bullish and rs_vs_n500 < MIN_RS_PCT:
        return
    if not is_bullish and rs_vs_n500 > -MIN_RS_PCT:
        return

    # Light Orderbook Confirmation (info-only % displayed)
    ob_ratio = 1.0
    total_qty = bid_qty + ask_qty
    bid_pct = (bid_qty / total_qty) * 100.0 if total_qty > 0 else 50.0
    ask_pct = 100.0 - bid_pct
    if bid_qty > 0 and ask_qty > 0:
        ob_ratio = (bid_qty / ask_qty) if is_bullish else (ask_qty / bid_qty)
        if ob_ratio < MIN_OB_RATIO:
            return

    aligned_tfs = sum(
        1 for p in tf_snapshots.values() if (p > 0.3 if is_bullish else p < -0.3)
    )

    setup_basis = None
    orb = orb_levels.get(symbol)
    if (
        orb
        and symbol not in orb_triggered
        and is_bullish
        and ltp > orb["high"]
        and rvol >= 3.5
    ):
        setup_basis = "⚡ 15m OPENING RANGE BREAKOUT (ORB)"
        orb_triggered.add(symbol)
    elif (
        orb
        and symbol not in orb_triggered
        and not is_bullish
        and ltp < orb["low"]
        and rvol >= 3.5
    ):
        setup_basis = "⚡ 15m OPENING RANGE BREAKDOWN (ORB)"
        orb_triggered.add(symbol)
    elif (
        (now - vwap_touch_ts.get(symbol, 0)) <= 180
        and abs(rs_vs_n500) >= 1.2
    ):
        setup_basis = "🎯 VWAP PULLBACK & BOUNCE" if is_bullish else "🎯 VWAP PULLBACK & REJECTION"
    elif is_bullish and day_high > 0 and ltp >= day_high * 0.9985:
        setup_basis = "🔥 HIGH-VOLUME DAY HIGH BREAKOUT"
    elif not is_bullish and day_low > 0 and ltp <= day_low * 1.0015:
        setup_basis = "🧊 HIGH-VOLUME DAY LOW BREAKDOWN"
    elif rvol >= 4.0 and aligned_tfs >= 2:
        setup_basis = (
            "🚀 INSTITUTIONAL MTF SURGE" if is_bullish else "🔻 INSTITUTIONAL MTF DISTRIBUTION"
        )

    if not setup_basis:
        return

    last_alert_time[symbol] = now

    sl, target, risk_pct = calculate_trade_plan(ltp, vwap, is_bullish)
    side = "BUY" if is_bullish else "SELL"

    # Register trade for live Target / SL tracking
    active_trades[symbol] = {
        "side": side,
        "entry": ltp,
        "sl": sl,
        "target": target,
        "setup": setup_basis,
        "time": ist_now.strftime("%H:%M:%S"),
    }
    trade_stats["alerts"] += 1

    header = (
        f"🟢 *BUY:* `{symbol}` | *BULLISH*"
        if is_bullish
        else f"🔴 *SELL:* `{symbol}` | *BEARISH*"
    )
    index_aligned = (nifty500_day_pct >= -0.1) if is_bullish else (nifty500_day_pct <= 0.1)
    is_a_plus = abs(rs_vs_n500) >= 1.5 and index_aligned and ob_ratio >= 1.25 and rvol >= 4.0
    grade = "🏆 A+ SETUP" if is_a_plus else "✅ A SETUP"
    mom_badge = " | ⚡ MOM50" if symbol in momentum50_set else ""

    mtf_line = " | ".join(f"{k}: `{v:+.2f}%`" for k, v in tf_snapshots.items())
    chart_url = f"https://in.tradingview.com/chart/?symbol=NSE:{symbol}"

    msg = (
        f"{header}\n"
        f"`NSE 5x`{mom_badge} — *{grade}*\n"
        f"{setup_basis}\n"
        f"⏱ *Trigger:* `{tf_label} Momentum` | 🕒 `{ist_now.strftime('%H:%M:%S')} IST`\n"
        f"• *Move ({tf_label}):* `{pct_change:+.2f}%` | *Day:* `{day_pct:+.2f}%`\n"
        f"• *Rel Strength:* `{rs_vs_n500:+.2f}% vs Nifty 500` (`{nifty500_day_pct:+.2f}%`)\n"
        f"• *Volume:* `{rvol:.1f}x` avg (`₹{val_cr:.2f} Cr` in {tf_label}) | *Day:* `₹{day_turnover_cr:.1f} Cr`\n"
        f"• *Orderbook:* `Bids {bid_pct:.0f}% vs Asks {ask_pct:.0f}%` | *Spread:* `{spread_pct:.2f}%`\n"
        f"• *MTF:* {mtf_line}\n"
        f"📐 *Trade Plan (1:2 R:R)*\n"
        f"• *Entry:* `₹{ltp:.2f}` | *SL:* `₹{sl:.2f}` (`-{risk_pct:.2f}%`) | *Target:* `₹{target:.2f}`\n"
        f"• [Open TradingView Chart]({chart_url})"
    )
    print(msg.replace("*", "").replace("`", ""))
    send_telegram_async(msg)


def build_daily_scorecard() -> str:
    wins = trade_stats["wins"]
    losses = trade_stats["losses"]
    total = trade_stats["alerts"]
    closed = wins + losses
    open_cnt = len(active_trades)
    win_rate = (wins / closed) * 100.0 if closed > 0 else 0.0

    return (
        f"📊 *Daily Scanner Scorecard (3:10 PM IST)*\n"
        f"• *Total Alerts Fired:* `{total}`\n"
        f"• 🎯 *Targets Hit:* `{wins}`\n"
        f"• 🛑 *Stop-Losses Hit:* `{losses}`\n"
        f"• ⏳ *Unresolved at Close:* `{open_cnt}`\n"
        f"• 🏆 *Success Ratio (Closed):* `{win_rate:.1f}%` (1:2 R:R)"
    )


def main():
    global key_to_symbol, nifty500_day_pct
    start_time = time.time()
    key_to_symbol, source_label = load_universe()
    instrument_keys = list(key_to_symbol.keys()) + [BENCHMARK_KEY]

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
            f"✅ *V3.0 Momentum + Target/SL Tracker Live*\n"
            f"• Universe: *{len(key_to_symbol)}* stocks (`{source_label}`) + `Nifty 500`\n"
            f"• Rules: `≥3% Intraday` | `≥₹5Cr Turnover` | `15m ORB / VWAP / Day H-L / MTF`\n"
            f"• Tracking: Live `🎯 Target Hit` & `🛑 SL Hit` alerts + Win Rate\n"
            f"• Alerts Active: `09:30 – 15:00 IST` (Started `{now_ist().strftime('%H:%M')} IST`)"
        )

    def on_message(message):
        global nifty500_day_pct
        feeds = message.get("feeds", {})
        for inst_key, feed_data in feeds.items():
            try:
                full_feed = feed_data.get("fullFeed", {})

                if inst_key == BENCHMARK_KEY:
                    idx_ff = full_feed.get("indexFF") or full_feed.get("marketFF") or {}
                    ltpc = idx_ff.get("ltpc", {})
                    idx_ltp = float(ltpc.get("ltp", 0))
                    idx_cp = float(ltpc.get("cp", 0))
                    if idx_ltp > 0 and idx_cp > 0:
                        nifty500_day_pct = ((idx_ltp - idx_cp) / idx_cp) * 100.0
                    continue

                market_ff = full_feed.get("marketFF", {})
                if not market_ff:
                    continue

                ltpc = market_ff.get("ltpc", {})
                ltp = float(ltpc.get("ltp", 0))
                prev_close = float(ltpc.get("cp", 0))
                cum_vol = int(market_ff.get("vtt", 0))
                vwap = float(market_ff.get("atp", 0))

                spread_pct = 0.0
                bid_qty, ask_qty = 0, 0
                quotes = market_ff.get("marketLevel", {}).get("bidAskQuote", [])
                if quotes and ltp > 0:
                    bid = float(quotes[0].get("bidP", 0))
                    ask = float(quotes[0].get("askP", 0))
                    if bid > 0 and ask > 0:
                        spread_pct = ((ask - bid) / ltp) * 100.0
                    for q in quotes[:5]:
                        bid_qty += int(q.get("bidQ", 0))
                        ask_qty += int(q.get("askQ", 0))

                day_high, day_low = 0.0, 0.0
                for candle in market_ff.get("marketOHLC", {}).get("ohlc", []):
                    if candle.get("interval") == "1d":
                        day_high = float(candle.get("high", 0))
                        day_low = float(candle.get("low", 0))
                        if cum_vol == 0:
                            cum_vol = int(candle.get("vol", 0))
                        break

                process_tick(
                    inst_key,
                    ltp,
                    prev_close,
                    cum_vol,
                    vwap,
                    day_high,
                    day_low,
                    spread_pct,
                    bid_qty,
                    ask_qty,
                )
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
            market_over = current.hour > 15 or (current.hour == 15 and current.minute >= 10)

            if elapsed_mins >= RUN_MINUTES or market_over:
                if trade_stats["alerts"] > 0 or market_over:
                    send_telegram_sync(build_daily_scorecard())
                streamer.disconnect()
                os._exit(0)
            time.sleep(20)

    threading.Thread(target=stop_watcher, daemon=True).start()
    streamer.connect()


if __name__ == "__main__":
    main()
