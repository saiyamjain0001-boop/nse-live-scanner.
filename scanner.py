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

# ================= V2.6 DUAL-SYSTEM FILTERS (BASE vs DEPTH PRO) =================
BENCHMARK_KEY = "NSE_INDEX|Nifty 500"
MIN_LEVERAGE = 5.0            # Only >= 5x intraday (MIS) stocks
MIN_DAY_TURNOVER_CR = 5.0     # >= ₹5 Cr traded today
MAX_SPREAD_PCT = 0.15         # <= 0.15% bid-ask spread
MIN_RS_PCT = 1.0              # Momentum setups: beat/lag Nifty 500 by >= 1.0%
MIN_OB_RATIO = 1.05           # SYS-1 Base: minimum orderbook confirmation
DEPTH_PRO_MIN_PCT = 60.0      # SYS-2 Depth Pro: >= 60% Bid/Ask imbalance
WALL_MULT = 2.5               # Order Wall = single level >= 2.5x avg of other levels
WALL_MIN_QTY = 1000           # Ignore tiny illiquid walls
WALL_PERSIST_SEC = 3.0        # Anti-spoofing: wall must persist >= 3 seconds
MIDDAY_MIN_RVOL = 5.5         # Stricter volume gate during 11:30–13:45 chop
MOMENTUM_MIN_DAY_PCT = 3.0    # Momentum setups require >= 3% intraday move
REVERSAL_MIN_DAY_PCT = 5.0    # 15m Doji/Hammer reversal requires >= 5% intraday move
COOLDOWN_SECONDS = 900        # 15-minute cooldown per stock
MAX_INSTRUMENTS = 1989        # Leave 1 slot for Nifty 500 benchmark
MAX_HISTORY_SECONDS = 960     # 16 mins of tick history for 1m/3m/5m/15m

# Timeframe rules: (seconds, label, min_pct_move, min_rvol, min_window_cr)
TIMEFRAMES = [
    (900, "15m", 2.5, 2.5, 15.0),
    (300, "5m",  1.8, 3.0,  7.0),
    (180, "3m",  1.4, 3.5,  4.5),
    (60,  "1m",  0.9, 3.5,  2.0),
]
# ================================================================================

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

# 15-Minute Candle & Reversal Pattern State
active_15m_candle = {}   # symbol -> {"bucket", "open", "high", "low", "close"}
candles_15m = defaultdict(lambda: deque(maxlen=10))
pending_15m_pattern = {} # symbol -> {"pattern", "side", "trigger", "sl", "next_bucket", "triggered"}

# Anti-Spoofing Order Wall Persistence State
active_walls = {}        # symbol -> {"bid": (price, first_ts), "ask": (price, first_ts)}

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


def analyze_market_depth(symbol: str, quotes: list, ltp: float, now: float) -> dict:
    """Computes Bid/Ask % imbalance and persistent (anti-spoofing) Order Walls."""
    bid_levels = []
    ask_levels = []
    total_bid = 0
    total_ask = 0

    for q in quotes[:5]:
        bp = float(q.get("bidP", 0))
        bq = int(q.get("bidQ", 0))
        ap = float(q.get("askP", 0))
        aq = int(q.get("askQ", 0))
        if bp > 0 and bq > 0:
            bid_levels.append((bp, bq))
            total_bid += bq
        if ap > 0 and aq > 0:
            ask_levels.append((ap, aq))
            total_ask += aq

    total_qty = total_bid + total_ask
    bid_pct = (total_bid / total_qty) * 100.0 if total_qty > 0 else 50.0
    ask_pct = 100.0 - bid_pct

    def _find_wall(levels):
        if len(levels) < 3:
            return None
        max_p, max_q = max(levels, key=lambda x: x[1])
        other_qs = [q for p, q in levels if p != max_p]
        avg_other = (sum(other_qs) / len(other_qs)) if other_qs else 0
        if max_q >= WALL_MIN_QTY and avg_other > 0 and max_q >= WALL_MULT * avg_other:
            return (max_p, max_q)
        return None

    raw_bid_wall = _find_wall(bid_levels)
    raw_ask_wall = _find_wall(ask_levels)

    state = active_walls.setdefault(symbol, {"bid": None, "ask": None})
    confirmed_bid_wall = None
    confirmed_ask_wall = None

    if raw_bid_wall:
        prev = state["bid"]
        if prev and prev[0] == raw_bid_wall[0]:
            if (now - prev[1]) >= WALL_PERSIST_SEC:
                confirmed_bid_wall = raw_bid_wall
        else:
            state["bid"] = (raw_bid_wall[0], now)
    else:
        state["bid"] = None

    if raw_ask_wall:
        prev = state["ask"]
        if prev and prev[0] == raw_ask_wall[0]:
            if (now - prev[1]) >= WALL_PERSIST_SEC:
                confirmed_ask_wall = raw_ask_wall
        else:
            state["ask"] = (raw_ask_wall[0], now)
    else:
        state["ask"] = None

    return {
        "total_bid": total_bid,
        "total_ask": total_ask,
        "bid_pct": bid_pct,
        "ask_pct": ask_pct,
        "buy_wall": confirmed_bid_wall,   # (price, qty) or None
        "sell_wall": confirmed_ask_wall,  # (price, qty) or None
    }


def evaluate_depth_pro(depth: dict, ltp: float, is_bullish: bool) -> tuple[bool, str, float | None]:
    """Checks if alert qualifies for SYS-2: DEPTH PRO (60%+ imbalance & clear path)."""
    buy_wall = depth["buy_wall"]
    sell_wall = depth["sell_wall"]

    if is_bullish:
        imbalance_ok = depth["bid_pct"] >= DEPTH_PRO_MIN_PCT
        opposing_close = bool(
            sell_wall and sell_wall[0] > ltp and ((sell_wall[0] - ltp) / ltp) <= 0.003
        )
        is_pro = imbalance_ok and not opposing_close
        limit_entry = round(buy_wall[0] + 0.05, 2) if (is_pro and buy_wall) else None
    else:
        imbalance_ok = depth["ask_pct"] >= DEPTH_PRO_MIN_PCT
        opposing_close = bool(
            buy_wall and buy_wall[0] < ltp and ((ltp - buy_wall[0]) / ltp) <= 0.003
        )
        is_pro = imbalance_ok and not opposing_close
        limit_entry = round(sell_wall[0] - 0.05, 2) if (is_pro and sell_wall) else None

    wall_parts = []
    if buy_wall:
        wall_parts.append(f"Buy Wall `₹{buy_wall[0]:.2f}` ({buy_wall[1]/1000:.1f}K)")
    if sell_wall:
        wall_parts.append(f"Sell Wall `₹{sell_wall[0]:.2f}` ({sell_wall[1]/1000:.1f}K)")
    wall_text = " | ".join(wall_parts) if wall_parts else "No persistent walls"

    return is_pro, wall_text, limit_entry


def detect_candle_pattern(c: dict) -> str | None:
    """Identifies Doji, Hammer, or Inverted Hammer on a closed 15m candle."""
    o, h, l, cl = c["open"], c["high"], c["low"], c["close"]
    rng = h - l
    if rng <= 0 or o <= 0 or (rng / o) < 0.002:
        return None

    body = abs(cl - o)
    upper_wick = h - max(o, cl)
    lower_wick = min(o, cl) - l

    if body <= 0.15 * rng:
        return "DOJI"
    if body <= 0.35 * rng and lower_wick >= 2.0 * body and upper_wick <= 0.20 * rng:
        return "HAMMER"
    if body <= 0.35 * rng and upper_wick >= 2.0 * body and lower_wick <= 0.20 * rng:
        return "INVERTED HAMMER"
    return None


def update_15m_candle_and_check_reversal(
    symbol: str,
    ltp: float,
    day_pct: float,
    day_high: float,
    day_low: float,
    day_turnover_cr: float,
    spread_pct: float,
    vwap: float,
    depth: dict,
    ist_now: datetime.datetime,
    now: float,
):
    """Builds live 15m candles and fires reversal alerts when next candle breaks pattern H/L."""
    bucket = (ist_now.hour * 60 + ist_now.minute) // 15
    cur = active_15m_candle.get(symbol)

    if cur is None:
        active_15m_candle[symbol] = {
            "bucket": bucket,
            "open": ltp,
            "high": ltp,
            "low": ltp,
            "close": ltp,
        }
        return

    if cur["bucket"] == bucket:
        if ltp > cur["high"]:
            cur["high"] = ltp
        if ltp < cur["low"]:
            cur["low"] = ltp
        cur["close"] = ltp
    else:
        closed = cur
        prev_list = list(candles_15m[symbol])
        candles_15m[symbol].append(closed)
        active_15m_candle[symbol] = {
            "bucket": bucket,
            "open": ltp,
            "high": ltp,
            "low": ltp,
            "close": ltp,
        }

        pattern = detect_candle_pattern(closed)
        if pattern:
            recent_highs = [x["high"] for x in prev_list[-3:]]
            recent_lows = [x["low"] for x in prev_list[-3:]]

            at_swing_high = (
                (day_high > 0 and closed["high"] >= day_high * 0.997)
                and (not recent_highs or closed["high"] >= max(recent_highs))
            )
            at_swing_low = (
                (day_low > 0 and closed["low"] <= day_low * 1.003)
                and (not recent_lows or closed["low"] <= min(recent_lows))
            )

            if at_swing_high:
                pending_15m_pattern[symbol] = {
                    "pattern": pattern,
                    "side": "SHORT",
                    "trigger": closed["low"],
                    "sl": closed["high"],
                    "next_bucket": bucket,
                    "triggered": False,
                }
            elif at_swing_low:
                pending_15m_pattern[symbol] = {
                    "pattern": pattern,
                    "side": "LONG",
                    "trigger": closed["high"],
                    "sl": closed["low"],
                    "next_bucket": bucket,
                    "triggered": False,
                }

    pending = pending_15m_pattern.get(symbol)
    if not pending or pending["triggered"] or pending["next_bucket"] != bucket:
        return

    hm = (ist_now.hour, ist_now.minute)
    if hm < (9, 30) or hm >= (15, 0):
        return
    if abs(day_pct) < REVERSAL_MIN_DAY_PCT:
        return
    if day_turnover_cr < MIN_DAY_TURNOVER_CR or spread_pct > MAX_SPREAD_PCT:
        return

    side = pending["side"]
    is_bullish = side == "LONG"
    triggered_now = (
        (is_bullish and ltp > pending["trigger"])
        or (not is_bullish and ltp < pending["trigger"])
    )
    if not triggered_now:
        return

    pending["triggered"] = True
    last_alert_time[symbol] = now

    is_pro, wall_text, limit_entry = evaluate_depth_pro(depth, ltp, is_bullish)
    sys_tag = "[SYS-2: DEPTH PRO 🔥]" if is_pro else "[SYS-1: BASE]"

    sl = pending["sl"]
    risk = abs(ltp - sl)
    if risk <= 0:
        risk = ltp * 0.008
        sl = (ltp - risk) if is_bullish else (ltp + risk)
    target = (ltp + 2.0 * risk) if is_bullish else (ltp - 2.0 * risk)
    risk_pct = (risk / ltp) * 100.0

    header = (
        f"🟢 *BUY:* `{symbol}` | *BULLISH* {sys_tag}"
        if is_bullish
        else f"🔴 *SELL:* `{symbol}` | *BEARISH* {sys_tag}"
    )
    swing_label = "SWING LOW REVERSAL" if is_bullish else "SWING HIGH REVERSAL"
    vwap_dist = ((ltp - vwap) / vwap) * 100.0 if vwap > 0 else 0.0
    mom_badge = " | ⚡ MOM50" if symbol in momentum50_set else ""
    chart_url = f"https://in.tradingview.com/chart/?symbol=NSE:{symbol}"
    entry_str = f"`₹{limit_entry:.2f}` (Limit near Wall)" if limit_entry else f"`₹{ltp:.2f}`"

    msg = (
        f"{header}\n"
        f"`NSE 5x`{mom_badge} — *🔄 15m {swing_label}*\n"
        f"🕯 *Pattern:* `15m {pending['pattern']}` (`Next-Candle Break`)\n"
        f"🕒 *Alert Time:* `{ist_now.strftime('%H:%M:%S')} IST`\n"
        f"• *Intraday Move:* `{day_pct:+.2f}%` (≥5% Reversal Qualified)\n"
        f"• *Day Turnover:* `₹{day_turnover_cr:.1f} Cr` | *Spread:* `{spread_pct:.2f}%`\n"
        f"• *Orderbook:* `Bids {depth['bid_pct']:.0f}% vs Asks {depth['ask_pct']:.0f}%`\n"
        f"• *Walls (≥3s):* {wall_text}\n"
        f"• *VWAP Distance:* `{vwap_dist:+.2f}%` (`VWAP: ₹{vwap:.2f}`)\n"
        f"📐 *Trade Plan (1:2 R:R)*\n"
        f"• *Entry:* {entry_str} | *SL:* `₹{sl:.2f}` (`-{risk_pct:.2f}%`) | *Target:* `₹{target:.2f}`\n"
        f"• [Open TradingView Chart]({chart_url})"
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
    quotes: list,
):
    now = time.time()
    symbol = key_to_symbol.get(inst_key)
    if not symbol or ltp <= 0 or cum_vol <= 0:
        return

    ist_now = now_ist()
    hm = (ist_now.hour, ist_now.minute)
    day_turnover_cr = (cum_vol * ltp) / 1e7
    day_pct = ((ltp - prev_close) / prev_close) * 100.0 if prev_close > 0 else 0.0

    # Analyze live Orderbook Depth & Anti-Spoofing Walls on every tick
    depth = analyze_market_depth(symbol, quotes, ltp, now)

    # 1) Always update 15m candle & check Doji/Hammer/Inverted Hammer reversal trigger (>=5% move)
    update_15m_candle_and_check_reversal(
        symbol, ltp, day_pct, day_high, day_low, day_turnover_cr, spread_pct, vwap, depth, ist_now, now
    )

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

    if vwap > 0 and abs(ltp - vwap) / vwap <= 0.0025:
        vwap_touch_ts[symbol] = now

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

    # Session Time-Window Gate: Alerts from 9:30 AM to 3:00 PM IST
    if hm < (9, 30) or hm >= (15, 0):
        return
    if len(vol_baseline[symbol]) < 8:
        return
    if now - last_alert_time.get(symbol, 0) < COOLDOWN_SECONDS:
        return

    # Strict Liquidity & >=3% Intraday Move Gate for Momentum Setups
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

    if not triggered and (now - vwap_touch_ts.get(symbol, 0)) <= 180:
        stats_1m = get_window_stats(history, now, 60, ltp, cum_vol)
        if stats_1m:
            p1, v1, cr1 = stats_1m
            rvol1 = v1 / avg_1m_vol
            min_pb_rvol = MIDDAY_MIN_RVOL if is_midday_chop else 2.5
            if abs(p1) >= 0.5 and rvol1 >= min_pb_rvol and cr1 >= 1.5:
                triggered = ("1m", p1, rvol1, cr1)

    if not triggered:
        return

    tf_label, pct_change, rvol, val_cr = triggered
    is_bullish = pct_change > 0

    if vwap > 0:
        if is_bullish and ltp <= vwap:
            return
        if not is_bullish and ltp >= vwap:
            return

    if is_bullish and rs_vs_n500 < MIN_RS_PCT:
        return
    if not is_bullish and rs_vs_n500 > -MIN_RS_PCT:
        return

    # SYS-1 Base Orderbook Gate (1.05x)
    bid_qty = depth["total_bid"]
    ask_qty = depth["total_ask"]
    ob_ratio = 1.0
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

    # Classify SYS-1 Base vs SYS-2 Depth Pro
    is_pro, wall_text, limit_entry = evaluate_depth_pro(depth, ltp, is_bullish)
    sys_tag = "[SYS-2: DEPTH PRO 🔥]" if is_pro else "[SYS-1: BASE]"

    header = (
        f"🟢 *BUY:* `{symbol}` | *BULLISH* {sys_tag}"
        if is_bullish
        else f"🔴 *SELL:* `{symbol}` | *BEARISH* {sys_tag}"
    )
    index_aligned = (nifty500_day_pct >= -0.1) if is_bullish else (nifty500_day_pct <= 0.1)
    is_a_plus = abs(rs_vs_n500) >= 1.5 and index_aligned and ob_ratio >= 1.25 and rvol >= 4.0
    grade = "🏆 A+ SETUP" if is_a_plus else "✅ A SETUP"
    mom_badge = " | ⚡ MOM50" if symbol in momentum50_set else ""

    sl, target, risk_pct = calculate_trade_plan(ltp, vwap, is_bullish)
    mtf_line = " | ".join(f"{k}: `{v:+.2f}%`" for k, v in tf_snapshots.items())
    chart_url = f"https://in.tradingview.com/chart/?symbol=NSE:{symbol}"
    entry_str = f"`₹{limit_entry:.2f}` (Limit near Wall)" if limit_entry else f"`₹{ltp:.2f}`"

    msg = (
        f"{header}\n"
        f"`NSE 5x`{mom_badge} — *{grade}*\n"
        f"{setup_basis}\n"
        f"⏱ *Trigger:* `{tf_label} Momentum` | 🕒 `{ist_now.strftime('%H:%M:%S')} IST`\n"
        f"• *Move ({tf_label}):* `{pct_change:+.2f}%` | *Day:* `{day_pct:+.2f}%`\n"
        f"• *Rel Strength:* `{rs_vs_n500:+.2f}% vs Nifty 500` (`{nifty500_day_pct:+.2f}%`)\n"
        f"• *Volume:* `{rvol:.1f}x` avg (`₹{val_cr:.2f} Cr` in {tf_label}) | *Day:* `₹{day_turnover_cr:.1f} Cr`\n"
        f"• *Orderbook:* `Bids {depth['bid_pct']:.0f}% vs Asks {depth['ask_pct']:.0f}%` | *Spread:* `{spread_pct:.2f}%`\n"
        f"• *Walls (≥3s):* {wall_text}\n"
        f"• *MTF:* {mtf_line}\n"
        f"📐 *Trade Plan (1:2 R:R)*\n"
        f"• *Entry:* {entry_str} | *SL:* `₹{sl:.2f}` (`-{risk_pct:.2f}%`) | *Target:* `₹{target:.2f}`\n"
        f"• [Open TradingView Chart]({chart_url})"
    )
    print(msg.replace("*", "").replace("`", ""))
    send_telegram_async(msg)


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
            f"✅ *V2.6 Dual-System Scanner Live*\n"
            f"• Universe: *{len(key_to_symbol)}* stocks (`{source_label}`) + `Nifty 500`\n"
            f"• *SYS-1 (BASE):* V2.5 Rules (`≥3%` Mom | `≥5%` 15m Rev | `≥₹5Cr`)\n"
            f"• *SYS-2 (DEPTH PRO 🔥):* V2.5 + `≥60%` Bid/Ask + Persistent Walls (`≥3s`)\n"
            f"• Active Window: `09:30 – 15:00 IST` (Started `{now_ist().strftime('%H:%M')} IST`)"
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

                process_tick(
                    inst_key,
                    ltp,
                    prev_close,
                    cum_vol,
                    vwap,
                    day_high,
                    day_low,
                    spread_pct,
                    quotes,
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
            market_over = current.hour > 15 or (current.hour == 15 and current.minute >= 31)

            if elapsed_mins >= RUN_MINUTES or market_over:
                if market_over:
                    send_telegram_async("🛑 *Market Closed (3:31 PM IST).* V2.6 Scanner stopped.")
                streamer.disconnect()
                os._exit(0)
            time.sleep(20)

    threading.Thread(target=stop_watcher, daemon=True).start()
    streamer.connect()


if __name__ == "__main__":
    main()
