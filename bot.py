#!/usr/bin/env python3
"""
Ultimate Trade Bot — PRO x EMPIRE Fusion

Goals:
- Keep PRO's broker realism:
    - Tradier-ready (single-leg + multileg credit)
    - OCO/OTOCO-style for long options
    - VRP sleeve (SPY/QQQ credit put spreads) with IVR/macro gates
    - TX-windowed SEC/Benzinga ingestion
    - Discord actionable alerts
    - Kelly sizing for long options
    - HTML dashboard with open positions/brackets/recent closes
- Bring in EMPIRE's "intelligent" parts:
    - SQLite persistence (events, orders, fills, positions, equity_curve, params)
    - Learning agent that tunes min_confidence_pct + min_ev_dollars from realized PnL
    - Per-name exposure cap (not just per-underlying open count)
    - Optional intraday signal sleeve (MR / MOMO)
    - Metrics-friendly structure

Result:
- Single-file bot you can run in sandbox OR attach Tradier to.
- JSON state retained so your old workflows still work.
- DB added so you can query and so the bot can learn.
- Every decision still goes through risk gates (daily loss, DD, per-name, per-underlying cooldown).

Run:
    python bot_ultimate.py --run          # main loop (sandbox by default)
    python bot_ultimate.py --report       # quick report (JSON+DB)
    python bot_ultimate.py --dashboard    # write dashboard.html
    python bot_ultimate.py --reset        # wipe JSON+DB
    python bot_ultimate.py --backtest file.jsonl  # replay events through event sleeve
"""
import argparse
import base64
import datetime
import hashlib
import hmac
import json
import logging
import math
import os
import random
import sqlite3
import threading
import time
import uuid

import requests
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Literal, Optional, Tuple

from benzinga import fetch_benzinga_news, fetch_sec_filings
from helpers import (
    _age_seconds,
    _dbg,
    _guid,
    _load,
    _now_utc,
    _quiet_hours_now,
    _safe_log,
    _save,
    configure_helpers,
    count_trades_today,
    today_str,
)
from massive_rest import configure_coinbase, coinbase_get, public_crypto_candles, public_crypto_price
from tradier import TradierClient, get_nearest_chain, tradier_get




print(f"[BOOT] Launching {__file__}", flush=True)
PAPER_MODE = True  # live data, but NEVER send real orders

BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = BASE_DIR / "data" / "json"
DATA_DIR.mkdir(parents=True, exist_ok=True)

# =========================================================
# ENV / TOKENS
# =========================================================
BENZINGA_API_KEY    = os.getenv("BENZINGA_API_KEY", "")
TRADIER_TOKEN       = os.getenv("TRADIER_TOKEN", "")
TRADIER_BASE        = os.getenv("TRADIER_BASE", "https://api.tradier.com/v1")
TRADIER_ACCOUNT     = os.getenv("TRADIER_ACCOUNT_ID", "")
ORDER_ROUTE         = os.getenv("ORDER_ROUTE", "internal")  # internal | tradier-paper | tradier-live
SEC_RSS_TOKEN       = os.getenv("SEC_RSS_TOKEN", "")
DISCORD_WEBHOOK_URL = os.getenv("DISCORD_WEBHOOK_URL", "")
DISCORD_WEBHOOK_PREMIUM_URL  = os.getenv("DISCORD_WEBHOOK_PREMIUM_URL", "")
DISCORD_ROLE_ID     = os.getenv("DISCORD_ROLE_ID", "").strip()
DISCORD_PREMIUM_WEBHOOK_URL = os.getenv("DISCORD_PREMIUM_WEBHOOK_URL", "")
DISCORD_PREMIUM_ROLE_ID     = os.getenv("DISCORD_PREMIUM_ROLE_ID", "")


COINBASE_API_KEY = os.getenv("COINBASE_API_KEY","")
COINBASE_API_SECRET = os.getenv("COINBASE_API_SECRET","")
COINBASE_PASSPHRASE = os.getenv("COINBASE_PASSPHRASE","")
CB_BASE = "https://api.coinbase.com"  # Advanced Trade
COINBASE_BASE = os.getenv("COINBASE_BASE", "https://api.coinbase.com")




# =========================================================
# CONFIG — fusion of PRO + EMPIRE (versioned)
# =========================================================
CONFIG_BASE: Dict[str, Any] = {
    # Core toggles
    "sandbox": False,
    "debug": True,
    "loop_sleep_sec": 2,

    # Account / risk (PRO side)
    "starting_cash": 100000.0,
    "account_size": 100000.0,
    "risk_target_daily": 0.01,
    "use_kelly": True,
    "kelly_fraction_cap": 0.25,
    "max_trades_per_day": 200,
    "daily_loss_limit_pct": 0.03,
    "max_drawdown_pct": 0.10,
    "cooldown_after_dd_min": 15,

    # Per-name / per-underlying (EMPIRE + PRO)
    "per_name_exposure_pct": 0.25,  # EMPIRE style
    "max_open_per_underlying": 2,   # PRO style
    "underlying_cooldown_min": 10,  # both had this idea

    # Session windows (market hours in ET; SEC/news in TX)
    "market_hours_only": False,
    "session_close_buffer_min": 15,
    "crypto_mute_equity_news": False,

    # Long options sleeve (event) — PRO as base
    "min_score": 3,
    # NOTE: base (pre-tune) risk_by_score & confidence
    "risk_by_score": {3: 0.30, 4: 0.35, 5: 0.45},
    "max_contracts_per_trade": 10,
    "max_alert_age_seconds": 3600,
    "min_oi": 200,
    "min_volume": 50,
    "max_spread": 0.50,
    "max_spread_pct_of_premium": 0.15,
    "max_premium_per_contract": 2.50,
    "min_confidence_pct": 55.0,
    "min_ev_dollars": 10.0,
    "top_k_per_batch": 2,
    "require_prob_edge_vs_delta": True,
    "theta_penalty_bps_per_hour": 15,
    "per_ticker_cooldown_min": 2,
    "max_positions_concurrent": 4,

    # Meme squeeze detector
    "meme_enable": True,
    "meme_min_social_volume": 1500,
    "meme_min_social_score": 0.70,
    "meme_min_rvol": 2.0,
    "meme_tickers_hint": ["GME", "AMC", "KOSS", "BBBYQ"],

    # Confidence calibration
    "conf_base_rate": 0.52,
    "conf_blend_weight": 0.70,

    # VRP sleeve (credit put spreads) — PRO
    "vrp_enable": True,
    "vrp_underlyings": ["SPY", "QQQ"],
    "vrp_target_delta": 0.18,
    "vrp_dte_min": 7,
    "vrp_dte_max": 21,
    "vrp_wing_pct": 0.015,
    "vrp_min_credit": 0.35,
    "vrp_take_profit_pct": 0.55,
    "vrp_stop_loss_mult": 2.0,
    "vrp_iv_rank_min": 40,
    "vrp_skip_on_macro": True,
    "vrp_sleeve_risk_fraction": 0.5,

    # Intraday signals (EMPIRE)
    "enable_intraday_signal_sleeve": True,
    "signal_min_volume": 100_000,
    "signal_dip_pct": -1.0,
    "signal_pop_pct": 1.5,
    "stream_symbols": ["SPY", "QQQ", "AAPL", "TSLA"],
    "intraday_min_strength": 1,

    # Macro blackout windows (PRO)
    "macro_blackouts": [],
    "macro_blackout_file": str(DATA_DIR / "macro_blackouts.json"),

    # SEC RSS throttling (Texas time zone windows) — PRO
    "sec_rss_enable": True,
    "sec_rss_base": "https://api.sec-api.io",
    "sec_rss_forms": [
        "8-K", "S-1", "S-3", "424B", "424B2", "424B3", "424B5",
        "10-K", "10-Q", "20-F", "6-K",
        "SC 13D", "SC 13G", "SC 13DA", "SC 13GA",
        "F-3", "F-1", "Form 4", "3", "5"
    ],
    "sec_rss_max_items": 25,
    "sec_throttle_seconds": 300,
    "sec_local_tz": "America/Chicago",
    "sec_windows_local": [
        {"start": "08:30", "end": "10:30"},
        {"start": "15:00", "end": "16:00"},
    ],
    "sec_window_days": [0, 1, 2, 3, 4],

    # News (Benzinga) Texas window throttling — PRO
    "news_enable": True,
    "news_local_tz": "America/Chicago",
    "news_windows_local": [
        {"start": "08:30", "end": "10:30"},
        {"start": "15:00", "end": "16:00"},
    ],
    "news_window_days": [0, 1, 2, 3, 4],
    "news_throttle_seconds": 300,

    # Orders / routing
    "order_duration": "gtc",
    "order_poll_interval_sec": 2,
    "order_timeout_sec": 120,
    "order_preview": False,
    "walk_spread_retries": 3,
    "walk_spread_bps": 5,
    "broker_fast_mode": False,

    # Alerts / Discord
    "alerts": {
        "discord_enable": True,
        "alert_only_actionable": True,
        "print_console_alerts": True,
        "footer_disclaimer": "For education only; not financial advice. "
                             "Options are risky; losses can exceed principal.",
    },

    # Files (PRO)
    "trades_log": str(BASE_DIR / "trades.log"),
    "positions_file": str(DATA_DIR / "positions.json"),
    "orders_file": str(DATA_DIR / "orders.json"),
    "fills_file": str(DATA_DIR / "fills.json"),
    "pnl_file": str(DATA_DIR / "pnl_history.json"),
    "equity_file": str(DATA_DIR / "equity_curve.json"),
    "analytics_file": str(DATA_DIR / "analytics.json"),
    "rejections_file": str(DATA_DIR / "rejections.json"),
    "brackets_file": str(DATA_DIR / "brackets.json"),

    # DB (EMPIRE)
    "db_path": "tradebot.db",

    # Broker data sync / telemetry
    "broker_data_sync_enable": True,
    "broker_data_sync_interval_sec": 300,

    # Training
    "training_mode": True,
    "qty_training_lot": 1,
    "record_rejections": True,
    "pro_mode": True,

    # Heartbeat
    "heartbeat_every_n_ticks": 300,

    # ==== Crypto training / safety ====
    # Real quotes but paper fills → best mimic of a cash account.
    "crypto_training_mode": False,        # False => use REAL Coinbase prices
    "crypto_paper_only": True,           # True => no live exchange orders

    # === Crypto trading (Coinbase Advanced Trade) ============================
    "crypto_enable": True,
    "crypto_route": "coinbase",
    "crypto_symbols": ["BTC-USD", "ETH-USD"],
    "crypto_enabled": True,
    "crypto_watch_dynamic_top_n": 10,
    "crypto_manual_watch": ["BTC-USD", "ETH-USD"],
    "crypto_watch_file": str(DATA_DIR / "crypto_watchlist.json"),

    # polling / session (crypto is 24/7; we don’t reuse market_hours_only here)
    "crypto_poll_sec": 3,

    # sizing / risk
    "crypto_min_notional": 10.0,
    "crypto_max_notional": 50.0,
    "crypto_per_name_exposure_pct": 0.15,
    "crypto_daily_risk_frac": 0.40,

    # exits / management
    "crypto_tp_pct": 0.25,               # +25%
    "crypto_sl_pct": 0.010,              # -1.0%
    "crypto_max_hours": 24,
    "crypto_max_positions": 2,

    # core signal knobs
    "crypto_min_volume_usd": 100_000,     # available for future filters
    "crypto_dip_pct": -0.25,              # minimum dip over fast window (in %)
    "crypto_pop_pct": 0.90,               # unused in this version; keep for future

    # new signal / learning knobs
    "crypto_signal_tf_fast_sec": 60,      # fast candle TF (1m)
    "crypto_signal_tf_slow_sec": 900,     # slow candle TF (15m)
    "crypto_vol_lookback": 48,            # candles in fast window
    "crypto_ladders": 3,
    "crypto_ladder_step_pct": 0.50,       # each extra ladder requires extra 0.5% depth
    "crypto_learning_enable": True,
    "crypto_learning_lookback_days": 30,
}

# Extra fused intelligence layers on BASE
CONFIG_BASE.update({
    # =========================
    # Regime detection
    # =========================
    "regime_enable": True,
    "regime_vix_low": 16.0,
    "regime_vix_high": 24.0,
    "regime_vix_panic_spike": 0.20,   # +20% VIX in 5d => panic
    "regime_breadth_min": 0.45,
    "regime_breadth_max": 0.55,
    "regime_trend_strong_slope": 0.0,
    # Simple per-regime overrides (you can expand later)
    "regime_params": {
        "default": {},
        "low_vol_grind": {
            # example: allow slightly higher daily risk
            "risk_target_daily": 0.0125,
        },
        "high_vol_downtrend": {
            # example: clamp risk in panic/downtrend
            "risk_target_daily": 0.005,
        },
        "chop": {},
    },

    # =========================
    # Stronger VRP gating
    # =========================
    "vrp_term_struct_min_steepness": 0.05,   # back IV at least +5% vs front IV
    "vrp_vix_5d_spike_max": 0.25,            # block if VIX +25% in 5d
    "vrp_no_new_in_panic": True,
    "vrp_max_notional_pct_normal": 0.30,     # 30% of equity max in VRP
    "vrp_max_notional_pct_panic": 0.15,      # 15% cap in panic

    # =========================
    # Crypto derivatives filters
    # =========================
    "crypto_max_funding_abs": 0.10,          # 10% annualized abs funding cap
    "crypto_max_basis_abs": 0.10,            # 10% basis cap
    "crypto_liq_boost_threshold_usd": 2_000_000.0,
    "crypto_min_oi_change_for_signal": 0.15, # +15% OI expansion

    # =========================
    # Position management intelligence
    # =========================
    "exit_time_fraction": 0.65,              # after 65% of time to expiry used
    "exit_iv_drop_threshold": -0.25,         # -25% IV vs entry
    "exit_iv_spike_threshold": 0.25,         # +25% IV vs entry
    "exit_event_lookback_min": 30,           # mins for negative events
})

# ========== Tuned profile V1 (from analytics) ==========
CONFIG_TUNED_V1: Dict[str, Any] = dict(CONFIG_BASE)
CONFIG_TUNED_V1.update({
    # Based on historical confidence performance:
    # - Best threshold: >= 80% (n=20, sum≈$3230, winrate≈60%)
    "min_confidence_pct": 80.0,
    # Risk sizing by score (auto-tuned from history):
    "risk_by_score": {
        3: 0.10,
        4: 0.20,
        5: 0.15,
    },
})

# ========== Loose profile V2 (more permissive) ==========
# This is meant for paper / sandbox or small-size live:
# - Lower confidence and EV thresholds
# - A bit more capacity for open positions & alerts
CONFIG_LOOSE_V2: Dict[str, Any] = dict(CONFIG_BASE)
CONFIG_LOOSE_V2.update({
    # Core gating for the options event sleeve
    "min_confidence_pct": 60.0,   # was 55 in base, 80 in tuned_v1
    "min_ev_dollars": 5.0,        # was 10.0
    "max_alert_age_seconds": 1800,  # 30 min instead of 1 hour
    "top_k_per_batch": 4,         # consider more candidates per batch
    "max_positions_concurrent": 6, # allow a few more live trades
    "max_trades_per_day": 400,    # just so you don’t cap out early

    # Keep original “spicy” risk_by_score instead of the nerfed tuned_v1
    "risk_by_score": {3: 0.30, 4: 0.35, 5: 0.45},

    # VRP: slightly easier to fire
    "vrp_iv_rank_min": 30,        # was 40 – more VRP trades in moderate vol

    # Crypto: allow a bit more room without going crazy
    "crypto_max_positions": 3,    # was 2
    "crypto_daily_risk_frac": 0.50,  # was 0.40
})

# Select active profile via env var:
#   TRADEBOT_CONFIG=base       -> original behavior
#   TRADEBOT_CONFIG=tuned_v1   -> strict, 80%+ confidence
#   TRADEBOT_CONFIG=loose_v2   -> more permissive (recommended for you)

ACTIVE_CONFIG_PROFILE = os.getenv("TRADEBOT_CONFIG", "loose_v2")

if ACTIVE_CONFIG_PROFILE == "base":
    CONFIG: Dict[str, Any] = CONFIG_BASE
elif ACTIVE_CONFIG_PROFILE == "tuned_v1":
    CONFIG: Dict[str, Any] = CONFIG_TUNED_V1
elif ACTIVE_CONFIG_PROFILE == "loose_v2":
    CONFIG: Dict[str, Any] = CONFIG_LOOSE_V2
else:
    # fallback if someone types a bad profile
    CONFIG: Dict[str, Any] = CONFIG_TUNED_V1


random.seed(42)

configure_helpers(debug=CONFIG.get("debug", False))
configure_coinbase(
    public_base="https://api.exchange.coinbase.com",
    advanced_base=COINBASE_BASE or CB_BASE,
    api_key=COINBASE_API_KEY,
    api_secret=COINBASE_API_SECRET,
    passphrase=COINBASE_PASSPHRASE,
)

def _config_profile_label() -> str:
    """Human-readable active config profile label."""
    return f"profile={ACTIVE_CONFIG_PROFILE}"


# ============================================================
# Regime / VRP / Crypto / Position Management Modules
# ============================================================

# ------------------------------------------------------------
# Type aliases
# ------------------------------------------------------------
RegimeType = Literal["low_vol_grind", "high_vol_downtrend", "chop", "unknown"]
PositionAction = Literal["HOLD", "CLOSE", "TRIM", "TIGHTEN_STOP", "WIDEN_STOP"]

# ============================================================
# 1) REGIME DETECTION
# ============================================================
@dataclass
class MarketSnapshot:
    vix_now: float
    vix_5d_ago: float
    realized_vol_20d: float
    breadth_up_frac: float   # 0–1
    spy_trend_slope: float   # 50dma - 200dma or normalized
    iv_rank: float           # crude IV rank proxy for VRP sleeve
    ts: datetime.datetime


_current_regime: RegimeType = "unknown"



def detect_regime(snap: MarketSnapshot) -> RegimeType:
    cfg = CONFIG
    vix = snap.vix_now
    vix_5d = snap.vix_5d_ago
    vix_chg_5d = (vix - vix_5d) / max(vix_5d, 1e-6)

    breadth = snap.breadth_up_frac
    slope = snap.spy_trend_slope

    low = cfg["regime_vix_low"]
    high = cfg["regime_vix_high"]
    panic = cfg["regime_vix_panic_spike"]
    br_min = cfg["regime_breadth_min"]
    br_max = cfg["regime_breadth_max"]
    strong_slope = cfg["regime_trend_strong_slope"]

    # High-vol downtrend
    if vix >= high and slope < strong_slope and breadth < br_min:
        return "high_vol_downtrend"

    # Low-vol grind
    if vix <= low and abs(slope) >= strong_slope and br_min <= breadth <= br_max:
        return "low_vol_grind"

    # Panic override: big VIX spike
    if vix_chg_5d >= panic:
        return "high_vol_downtrend"

    # Everything else -> chop
    return "chop"


def update_regime() -> RegimeType:
    global _current_regime
    if not CONFIG.get("regime_enable", True):
        _current_regime = "unknown"
        return _current_regime
    try:
        snap = get_market_snapshot()
        _current_regime = detect_regime(snap)
        return _current_regime
    except Exception as e:
        _safe_log("regime", f"Regime detection failed: {e}", level="ERROR")
        _current_regime = "unknown"
        return _current_regime


def get_current_regime() -> RegimeType:
    return _current_regime


def regime_params() -> Dict[str, float]:
    rp = CONFIG.get("regime_params", {})
    r = get_current_regime()
    return rp.get(r, rp.get("default", {}))


def apply_regime_overrides(base_params: Dict[str, float]) -> Dict[str, float]:
    """
    base_params example:
      {"min_confidence_pct": 0.6, "target_dte_days": 20, ...}
    """
    merged = dict(base_params)
    for k, v in regime_params().items():
        merged[k] = v
    return merged


# ============================================================
# 2) STRONGER VRP SLEEVE GATING
# ============================================================
def is_panic_regime() -> bool:
    r = get_current_regime()
    if r == "high_vol_downtrend":
        return True
    return False


@dataclass
class VRPContext:
    underlying: str
    iv_front: float         # e.g. 30d IV
    iv_back: float          # e.g. 90d IV
    vix_now: float
    vix_5d_ago: float
    approx_gamma_flip_levels: Dict[str, float]  # {"SPY": 500, "QQQ": 400}
    spot_price: float
    planned_short_strike: float
    planned_notional_pct: float    # % of equity you want to deploy
    total_vrp_notional_pct: float  # current VRP sleeve usage


def vrp_term_structure_ok(ctx: VRPContext) -> bool:
    steep_min = CONFIG["vrp_term_struct_min_steepness"]
    if ctx.iv_front <= 0 or ctx.iv_back <= 0:
        return True
    term_steep = (ctx.iv_back - ctx.iv_front) / ctx.iv_front
    return term_steep >= steep_min


def vrp_vix_spike_ok(ctx: VRPContext) -> bool:
    vix_now = ctx.vix_now
    vix_5d = ctx.vix_5d_ago
    if vix_5d <= 0:
        return True
    chg = (vix_now - vix_5d) / vix_5d
    return chg <= CONFIG["vrp_vix_5d_spike_max"]


def vrp_gamma_zone_ok(ctx: VRPContext) -> bool:
    flip = ctx.approx_gamma_flip_levels.get(ctx.underlying)
    if not flip:
        return True
    tol = 0.01 * flip
    if abs(ctx.planned_short_strike - flip) <= tol:
        return False
    return True


def vrp_adjust_notional(ctx: VRPContext) -> float:
    panic = is_panic_regime()
    if panic and CONFIG.get("vrp_no_new_in_panic", True):
        return 0.0

    max_normal = CONFIG["vrp_max_notional_pct_normal"]
    max_panic = CONFIG["vrp_max_notional_pct_panic"]
    max_pct = max_panic if panic else max_normal

    remaining = max_pct - ctx.total_vrp_notional_pct
    if remaining <= 0:
        return 0.0
    return min(remaining, ctx.planned_notional_pct)


def vrp_can_open(ctx: VRPContext) -> float:
    """
    Returns allowed notional % (0 if blocked).
    """
    if not vrp_term_structure_ok(ctx):
        _safe_log("vrp", f"Blocked VRP: term structure not steep enough for {ctx.underlying}")
        return 0.0
    if not vrp_vix_spike_ok(ctx):
        _safe_log("vrp", f"Blocked VRP: VIX spike too large for {ctx.underlying}")
        return 0.0
    if not vrp_gamma_zone_ok(ctx):
        _safe_log("vrp", f"Blocked VRP: short strike near gamma flip {ctx.underlying}")
        return 0.0

    allowed_notional = vrp_adjust_notional(ctx)
    if allowed_notional <= 0:
        _safe_log("vrp", f"Blocked VRP: sleeve at capacity or panic for {ctx.underlying}")
    return allowed_notional


# ============================================================
# 3) CRYPTO DERIVATIVES METRICS (FUNDING / BASIS / OI / LIQS)
# ============================================================
@dataclass
class CryptoDerivMetrics:
    symbol: str
    funding_rate: float        # + long paying short, - short paying long
    basis_pct: float           # futures premium vs spot (your scale)
    oi_change_frac: float      # 1D or intraday % change
    liq_long_usd: float        # liquidations of longs over window
    liq_short_usd: float       # liquidations of shorts over window


def crypto_basic_filters(m: CryptoDerivMetrics,
                         direction: Literal["long", "short"]) -> bool:
    """
    Block obviously crowded trades:
      - insane funding against you
      - massive basis against you
    """
    max_f = CONFIG["crypto_max_funding_abs"]
    max_b = CONFIG["crypto_max_basis_abs"]

    if direction == "long":
        if m.funding_rate > max_f and m.basis_pct > max_b:
            return False
    else:  # short
        if m.funding_rate < -max_f and m.basis_pct < -max_b:
            return False
    return True


def crypto_signal_boost(score: float,
                        m: CryptoDerivMetrics,
                        direction: str) -> float:
    """
    Adjust score based on OI and liquidations.
    - Large liqs against your direction → contrarian boost
    - OI expansion → confirmation boost
    """
    liq_thresh = CONFIG["crypto_liq_boost_threshold_usd"]
    boost = 0.0

    # contrarian vs liquidations
    if direction == "long" and m.liq_short_usd >= liq_thresh:
        boost += 0.5
    if direction == "short" and m.liq_long_usd >= liq_thresh:
        boost += 0.5

    # OI expansion confirms strength
    if m.oi_change_frac >= CONFIG["crypto_min_oi_change_for_signal"]:
        boost += 0.25

    return score + boost


# ============================================================
# 4) POSITION MANAGEMENT INTELLIGENCE
# ============================================================
def _parse_dt(val, default_now: Optional[datetime.datetime] = None) -> datetime.datetime:
    if isinstance(val, datetime.datetime):
        return val
    if not val:
        return default_now or _now_utc()
    try:
        return datetime.fromisoformat(val)
    except Exception:
        return default_now or _now_utc()


def time_fraction_used(pos: Dict[str, Any],
                       now: Optional[datetime.datetime] = None) -> float:
    now = now or _now_utc()
    opened_val = pos.get("opened_at") or pos.get("opened") or pos.get("ts_open")
    expiry_val = pos.get("expiry") or pos.get("expires_at")
    if not opened_val or not expiry_val:
        return 0.0
    opened = _parse_dt(opened_val, default_now=now)
    expiry = _parse_dt(expiry_val, default_now=now)
    total = (expiry - opened).total_seconds()
    if total <= 0:
        return 1.0
    used = (now - opened).total_seconds()
    return max(0.0, min(1.0, used / total))


def iv_change_from_entry(pos: Dict[str, Any]) -> float:
    iv_e = pos.get("iv_entry")
    iv_now = pos.get("last_iv")
    if not iv_e or not iv_now or iv_e <= 0:
        return 0.0
    return (iv_now - iv_e) / iv_e


def has_recent_negative_event(ticker: str, minutes: int) -> bool:
    """
    Check SQLite events table for fresh negative news.
    NOTE: adjust column names (ticker, ts, sentiment, impact) to your schema.
    """
    lookback = _now_utc() - datetime.timedelta(minutes=minutes)
    db_path = CONFIG.get("db_path") or CONFIG.get("db_file", "tradebot.db")
    try:
        conn = sqlite3.connect(db_path)
        c = conn.cursor()
        c.execute(
            """
            SELECT COUNT(*) 
            FROM events
            WHERE ticker = ?
              AND ts >= ?
              AND (sentiment = 'negative' OR impact = 'bearish')
            """,
            (ticker, lookback.isoformat()),
        )
        row = c.fetchone()
        conn.close()
        return (row[0] or 0) > 0
    except Exception as e:
        _safe_log("events", f"event check failed: {e}", level="ERROR")
        return False


def manage_position(pos: Dict[str, Any],
                    now: Optional[datetime.datetime] = None) -> List[PositionAction]:
    """
    Decide actions for a single position:
      - time-based exit
      - vol-based widen/tighten
      - event-driven trim/close
    """
    now = now or _now_utc()
    actions: List[PositionAction] = []

    tf = time_fraction_used(pos, now)
    iv_chg = iv_change_from_entry(pos)
    side = pos.get("side", "") or pos.get("position_type", "")
    ticker = pos.get("ticker", "") or pos.get("symbol", "")

    cfg = CONFIG

    # 1) Time-based exit (long options)
    if tf >= cfg["exit_time_fraction"]:
        if "LONG" in side:
            actions.append("CLOSE")

    # 2) Vol-based adjustments
    if iv_chg <= cfg["exit_iv_drop_threshold"]:
        # IV crushed: good for SHORT, bad for LONG
        if "SHORT" in side or "CREDIT" in side:
            actions.append("WIDEN_STOP")
        else:
            actions.append("TIGHTEN_STOP")
    elif iv_chg >= cfg["exit_iv_spike_threshold"]:
        # IV spiked
        if "LONG" in side:
            actions.append("WIDEN_STOP")
        else:
            actions.append("TIGHTEN_STOP")

    # 3) Event-driven trim/close
    if ticker and has_recent_negative_event(ticker, cfg["exit_event_lookback_min"]):
        if "CALL" in side or "PUT_SPREAD" in side:
            actions.append("TRIM")
            if pos.get("pnl_abs", 0) < 0:
                actions.append("CLOSE")

    if not actions:
        actions.append("HOLD")
    return actions


def review_open_positions_with_intel() -> None:
    """
    Call this periodically (e.g. each loop) to review positions with
    regime/vol/event-aware intelligence and log suggested actions.
    Wire actions into your actual execution helpers.
    """
    now = _now_utc()
    pos_list = load_positions()
    for p in pos_list:
        if p.get("status") == "CLOSED":
            continue
        acts = manage_position(p, now=now)
        for act in acts:
            if act == "HOLD":
                continue
            _safe_log("pm",
                      f"{act} suggested for {p.get('ticker') or p.get('symbol')} "
                      f"{p.get('side')} id={p.get('pos_id')}")
            # TODO: hook into your execution layer
            # if act == "TRIM":           _trim_position_half(p)
            # elif act == "CLOSE":        _close_position_market(p)
            # elif act == "TIGHTEN_STOP": _update_bracket_tighter(p)
            # elif act == "WIDEN_STOP":   _update_bracket_wider(p)

# =========================================================
# GLOBAL STATE
# =========================================================
STATE = {
    "cash":   CONFIG["starting_cash"],
    "equity": CONFIG["starting_cash"],
    "day_pnl": 0.0,
}
_PEAK  = {"val": CONFIG["starting_cash"]}
_TICKER_LAST_TRADE: Dict[str, datetime.datetime] = {}

# timers for SEC/BZ
_SANDBOX_LAST_EVENT_TS = 0.0

# sandbox marks
_SANDBOX_MARKS: Dict[str, float] = {}

# =========================================================
# DB LAYER (from EMPIRE, adapted to PRO fields)
# =========================================================
def db():
    conn = sqlite3.connect(CONFIG["db_path"])
    conn.row_factory = sqlite3.Row
    return conn

def db_init():
    conn = db()
    c = conn.cursor()

    # Put WAL in a single statement
    try:
        c.execute("PRAGMA journal_mode=WAL;")
    except Exception:
        pass

    stmts = [
        """
        CREATE TABLE IF NOT EXISTS params (
            key TEXT PRIMARY KEY,
            value REAL,
            updated_at TEXT
        );
        """,
        """
        CREATE TABLE IF NOT EXISTS events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ts TEXT,
            ticker TEXT,
            event_type TEXT,
            direction TEXT,
            source TEXT,
            title TEXT,
            prob REAL,
            score REAL,
            conf REAL,
            ev REAL,
            meta TEXT
        );
        """,
        """
        CREATE TABLE IF NOT EXISTS positions (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            pos_id TEXT,
            opened_at TEXT,
            closed_at TEXT,
            status TEXT,
            type TEXT,
            ticker TEXT,
            option_symbol TEXT,
            qty REAL,
            entry_price REAL,
            exit_price REAL,
            pnl_abs REAL,
            pnl_pct REAL,
            exit_reason TEXT,
            sleeve TEXT,
            confidence REAL,
            score REAL,
            meta TEXT
        );
        """,
        """
        CREATE TABLE IF NOT EXISTS orders (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ts TEXT,
            order_id TEXT,
            broker_order_id TEXT,
            ticker TEXT,
            option_symbol TEXT,
            side TEXT,
            qty REAL,
            limit_price REAL,
            status TEXT,
            sleeve TEXT
        );
        """,
        """
        CREATE TABLE IF NOT EXISTS fills (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ts TEXT,
            order_id TEXT,
            option_symbol TEXT,
            side TEXT,
            qty REAL,
            price REAL
        );
        """,
        """
        CREATE TABLE IF NOT EXISTS equity_curve (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ts TEXT,
            equity REAL,
            cash REAL
        );
        """,
        """
        CREATE TABLE IF NOT EXISTS equity_curve_daily (
            ts TEXT PRIMARY KEY,
            net_liquidation_value REAL,
            cash REAL,
            margin_used REAL,
            buying_power REAL,
            realized_pnl_day REAL,
            unrealized_pnl_day REAL,
            max_intraday_drawdown REAL,
            updated_at TEXT
        );
        """,
        """
        CREATE TABLE IF NOT EXISTS account_flows (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ts TEXT,
            flow_type TEXT,
            amount REAL,
            description TEXT,
            source_event TEXT UNIQUE
        );
        """,
        """
        CREATE TABLE IF NOT EXISTS positions_snapshot (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            snapshot_ts TEXT,
            symbol TEXT,
            underlying TEXT,
            qty REAL,
            avg_price REAL,
            market_price REAL,
            market_value REAL,
            delta REAL,
            gamma REAL,
            vega REAL,
            theta REAL,
            sleeve TEXT,
            source TEXT
        );
        """,
        """
        CREATE TABLE IF NOT EXISTS http_metrics (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ts TEXT,
            method TEXT,
            path TEXT,
            status INTEGER,
            latency_ms REAL,
            error TEXT,
            retries INTEGER
        );
        """
    ]

    for stmt in stmts:
        try:
            c.execute(stmt)
        except Exception as e:
            _dbg("db_init_stmt_err", err=e)

    conn.commit()
    conn.close()

def serve_dashboard(port: int = 8080):
    from http.server import ThreadingHTTPServer, SimpleHTTPRequestHandler
    print(f"[INFO] Serving at http://127.0.0.1:{port}/dashboard.html", flush=True)
    print("      (Press Ctrl+C to stop)", flush=True)
    ThreadingHTTPServer(("0.0.0.0", port), SimpleHTTPRequestHandler).serve_forever()

def params_set(key: str, val: float):
    conn = db()
    c = conn.cursor()
    c.execute(
        """
        INSERT INTO params(key,value,updated_at)
        VALUES(?,?,?)
        ON CONFLICT(key) DO UPDATE SET
            value=excluded.value,
            updated_at=excluded.updated_at
        """,
        (key, val, _now_utc().isoformat()),
    )
    conn.commit()
    conn.close()

def params_get(key: str, default: float) -> float:
    conn = db()
    c = conn.cursor()
    c.execute("SELECT value FROM params WHERE key=?", (key,))
    r = c.fetchone()
    conn.close()
    return float(r["value"]) if r else default

def db_insert(table: str, row: Dict[str, Any]):
    conn = db()
    c = conn.cursor()
    cols = ",".join(row.keys())
    qs = ",".join(["?"] * len(row))
    c.execute(
        f"INSERT INTO {table} ({cols}) VALUES ({qs})",
        tuple(row.values()),
    )
    conn.commit()
    conn.close()


def _update_peak(e: float):
    if e > _PEAK["val"]:
        _PEAK["val"] = e

def _dd_pct(equity: float) -> float:
    return 0.0 if _PEAK["val"] <= 0 else max(0.0, 1.0 - equity / _PEAK["val"])

def run_sql_and_print(sql: str, db_path: str = CONFIG.get("db_path", "tradebot.db")):
    con = sqlite3.connect(db_path)
    con.row_factory = sqlite3.Row
    cur = con.cursor()
    try:
        rows = cur.execute(sql).fetchall()
        if not rows:
            print("(no rows)")
            return
        # print header
        cols = rows[0].keys()
        print(" | ".join(cols))
        print("-" * (3 * len(cols) + 10))
        for r in rows:
            print(" | ".join(str(r[c]) if r[c] is not None else "" for c in cols))
    finally:
        con.close()

# =========================================================
# Window helpers (TX local) — PRO style
# =========================================================
try:
    from zoneinfo import ZoneInfo
except Exception:
    ZoneInfo = None

def _parse_hhmm(s: str):
    hh, mm = s.split(":")
    return int(hh), int(mm)

def _now_local(tzname: str):
    if ZoneInfo is None:
        return datetime.datetime.now()
    return datetime.datetime.now(ZoneInfo(tzname))

def _window_allowed(
    now_local: datetime.datetime,
    windows: List[Dict[str, str]],
    days: List[int],
) -> bool:
    if now_local.weekday() not in set(days):
        return False
    for win in windows:
        try:
            sh, sm = _parse_hhmm(win["start"])
            eh, em = _parse_hhmm(win["end"])
            start = now_local.replace(hour=sh, minute=sm, second=0, microsecond=0)
            end   = now_local.replace(hour=eh, minute=em, second=0, microsecond=0)
            if start <= now_local <= end:
                return True
        except Exception:
            continue
    return False

def _sec_poll_allowed_now() -> bool:
    if not CONFIG.get("sec_rss_enable", True):
        return False
    tz = CONFIG.get("sec_local_tz", "America/Chicago")
    return _window_allowed(
        _now_local(tz),
        CONFIG.get("sec_windows_local", []),
        CONFIG.get("sec_window_days", [0, 1, 2, 3, 4]),
    )

def _news_poll_allowed_now() -> bool:
    if not CONFIG.get("news_enable", True):
        return False
    tz = CONFIG.get("news_local_tz", "America/Chicago")
    return _window_allowed(
        _now_local(tz),
        CONFIG.get("news_windows_local", []),
        CONFIG.get("news_window_days", [0, 1, 2, 3, 4]),
    )

# =========================================================
# Discord alerts — standard + premium channels
# =========================================================

def _discord_enabled(kind: str = "standard") -> bool:
    if not CONFIG["alerts"].get("discord_enable"):
        return False
    if kind == "premium":
        return bool(DISCORD_PREMIUM_WEBHOOK_URL)
    return bool(DISCORD_WEBHOOK_URL)


def _discord_post(payload: Dict[str, Any], kind: str = "standard") -> None:
    """
    kind = "standard" -> normal public/free channel
    kind = "premium"  -> premium/private channel
    """
    if not _discord_enabled(kind):
        return

    url = DISCORD_WEBHOOK_URL
    if kind == "premium" and DISCORD_PREMIUM_WEBHOOK_URL:
        url = DISCORD_PREMIUM_WEBHOOK_URL

    if not url:
        return

    try:
        r = requests.post(url, json=payload, timeout=10)
        if r.status_code == 429:
            # simple rate limit handling
            try:
                retry = float(r.json().get("retry_after", 1.0))
            except Exception:
                retry = 1.0
            time.sleep(min(5.0, retry))
            requests.post(url, json=payload, timeout=10)
    except Exception:
        # keep the bot from crashing on webhook issues
        pass


def _alert_embed(
    title: str,
    fields: List[Tuple[str, str, bool]],
    color_dec: int = 0x5865F2,
    footer: Optional[str] = None,
    ping_role: bool = False,
    role_id: Optional[str] = None,
) -> Dict[str, Any]:
    emb: Dict[str, Any] = {
        "title": title,
        "type": "rich",
        "color": color_dec,
        "fields": [{"name": n, "value": v, "inline": inline} for n, v, inline in fields],
        "timestamp": _now_utc().isoformat(),
    }

    if footer or CONFIG["alerts"].get("footer_disclaimer"):
        emb["footer"] = {"text": footer or CONFIG["alerts"].get("footer_disclaimer", "")}

    payload: Dict[str, Any] = {"embeds": [emb]}

    if ping_role:
        rid = role_id or DISCORD_ROLE_ID
        if rid:
            payload["content"] = f"<@&{rid}>"

    return payload


# ----------------- standard (free) alerts -----------------

def alert_entry(
    ticker: str,
    strategy: str,
    option_sym: str,
    entry: float,
    qty: int,
    conf: float,
    evd: float,
    exit_plan: Dict[str, Any],
    sizing_note: str = "",
) -> None:
    if not _discord_enabled("standard"):
        return

    fields = [
        ("Ticker", f"`{ticker}`", True),
        ("Strategy", strategy, True),
        ("Option", f"`{option_sym}`", False),
        ("Qty", str(qty), True),
        ("Entry", f"${entry:.2f}", True),
        ("Confidence", f"{conf:.1f}%", True),
        ("EV (est.)", f"${evd:.2f}", True),
        (
            "Exit Plan",
            f"TP {int(exit_plan.get('tp_pct', 0) * 100)}% / "
            f"SL {int(exit_plan.get('sl_pct', 0) * 100)}% / "
            f"Max {int(exit_plan.get('max_hours', 0))}h"
            + (f"\n{sizing_note}" if sizing_note else ""),
            False,
        ),
    ]
    payload = _alert_embed("✅ Trade Entered", fields, color_dec=0x2ECC71, ping_role=True)
    _discord_post(payload, kind="standard")


def alert_exit(tkr: str, option_sym: str, reason: str, pnl_abs: float, pnl_pct: float) -> None:
    if not _discord_enabled("standard"):
        return

    color = 0x2ECC71 if pnl_abs >= 0 else 0xE74C3C
    sign = "Gain" if pnl_abs >= 0 else "Loss"

    fields = [
        ("Ticker", f"`{tkr}`", True),
        ("Option", f"`{option_sym}`", False),
        ("Reason", reason, True),
        (sign, f"${pnl_abs:.2f}  ({pnl_pct:.2f}%)", True),
    ]
    payload = _alert_embed("📤 Position Closed", fields, color_dec=color)
    _discord_post(payload, kind="standard")


def alert_info(title: str, lines: List[str], color: int = 0x3498DB) -> None:
    if not _discord_enabled("standard"):
        return
    fields = [("Info", "\n".join(lines), False)]
    payload = _alert_embed(title, fields, color_dec=color)
    _discord_post(payload, kind="standard")


def alert_halt(reason: str) -> None:
    if not _discord_enabled("standard"):
        return
    fields = [("Reason", reason, False)]
    payload = _alert_embed("⛔ Trading Halted", fields, color_dec=0xF1C40F, ping_role=True)
    _discord_post(payload, kind="standard")


# ----------------- PREMIUM alerts -----------------

def alert_premium_entry(
    ticker: str,
    strategy: str,
    option_sym: str,
    entry: float,
    qty: int,
    conf: float,
    evd: float,
    exit_plan: Dict[str, Any],
    note: str = "",
) -> None:
    """
    Premium signal for entries – posts ONLY to premium channel / webhook.
    """
    if not _discord_enabled("premium"):
        return

    fields = [
        ("Ticker", f"`{ticker}`", True),
        ("Strategy", strategy, True),
        ("Option", f"`{option_sym}`", False),
        ("Qty", str(qty), True),
        ("Entry", f"${entry:.2f}", True),
        ("Confidence", f"{conf:.1f}%", True),
        ("EV (est.)", f"${evd:.2f}", True),
        (
            "Exit Plan",
            f"TP {int(exit_plan.get('tp_pct', 0) * 100)}% / "
            f"SL {int(exit_plan.get('sl_pct', 0) * 100)}% / "
            f"Max {int(exit_plan.get('max_hours', 0))}h",
            False,
        ),
    ]
    if note:
        fields.append(("Note", note, False))

    payload = _alert_embed(
        "💎 Premium Signal — Entry",
        fields,
        color_dec=0xF39C12,
        ping_role=True,
                role_id=DISCORD_PREMIUM_ROLE_ID,

    )
    _discord_post(payload, kind="premium")


def alert_premium_exit(
    ticker: str,
    option_sym: str,
    exit_price: float,
    pnl_abs: float,
    pnl_pct: float,
    exit_note: str = "",
) -> None:
    if not _discord_enabled("premium"):
        return

    color = 0x2ECC71 if pnl_abs >= 0 else 0xE74C3C
    sign = "Gain" if pnl_abs >= 0 else "Loss"

    fields = [
        ("Ticker", f"`{ticker}`", True),
        ("Option", f"`{option_sym}`", False),
        ("Exit", f"${exit_price:.2f}", True),
        (sign, f"${pnl_abs:.2f}  ({pnl_pct:.2f}%)", True),
    ]
    if exit_note:
        fields.append(("Note", exit_note, False))

    payload = _alert_embed(
        "💎 Premium Signal — Update",
        fields,
        color_dec=color,
        ping_role=True,
        role_id=DISCORD_PREMIUM_ROLE_ID,
    )
    _discord_post(payload, kind="premium")

# =========================================================
# Market/session gating
# =========================================================
def _is_market_hours(now=None):
    # If market_hours_only is False, always allow
    if not CONFIG.get("market_hours_only", True):
        return True

    now = now or _now_utc()
    # crude ET offset; good enough for gating
    et = now.astimezone(datetime.timezone(datetime.timedelta(hours=-5)))
    if et.weekday() >= 5:
        return False

    open_t = et.replace(hour=9, minute=30, second=0, microsecond=0)
    close_t = et.replace(hour=16, minute=0, microsecond=0)
    close_buf = close_t - datetime.timedelta(
        minutes=int(CONFIG["session_close_buffer_min"])
    )
    return open_t <= et <= close_buf


# =========================================================
# Persistence (JSON) — PRO
# =========================================================
def load_positions():
    return _load(CONFIG["positions_file"], [])


def save_positions(p):
    _save(CONFIG["positions_file"], p)


def load_orders():
    return _load(CONFIG["orders_file"], [])


def save_orders(o):
    _save(CONFIG["orders_file"], o)


def load_fills():
    return _load(CONFIG["fills_file"], [])


def save_fills(f):
    _save(CONFIG["fills_file"], f)


def append_pnl(rec):
    hist = _load(CONFIG["pnl_file"], [])
    hist.append(rec)
    _save(CONFIG["pnl_file"], hist)


def append_equity(ts: str):
    curve = _load(CONFIG["equity_file"], [])
    curve.append(
        {
            "ts": ts,
            "cash": round(STATE["cash"], 2),
            "equity": round(STATE["equity"], 2),
        }
    )
    _save(CONFIG["equity_file"], curve)


def load_brackets():
    return _load(CONFIG["brackets_file"], [])


def save_brackets(b):
    _save(CONFIG["brackets_file"], b)


def _sandbox_make_event(t: str) -> Dict[str, Any]:
    templates = [
        ("earnings_miss", "bearish", "Miss; guidance lower"),
        ("earnings_beat", "bullish", "Beat & raises guidance"),
        ("guidance_cuts", "bearish", "Cuts full-year guidance"),
        ("upgrade", "bullish", "Upgrade to Buy; PT raised"),
        ("major_downgrades", "bearish", "Downgrade to Sell; PT cut"),
        ("mna", "bullish", "Premium acquisition announced"),
        ("lawsuits", "bearish", "Class-action filed"),
        ("exec_departure", "bearish", "CFO departure"),
        ("news", "neutral", "Product launch; mixed reviews"),
    ]
    et, d, title = random.choice(templates)
    sv = random.choice([0, 0, 200, 500, 1200, 1800, 2500])
    ss = random.choice([0.3, 0.45, 0.55, 0.65, 0.72, 0.8])
    return {
        "ticker": t,
        "event_type": et,
        "direction": d,
        "severity": 4,
        "source": "benzinga",
        "timestamp": _now_utc().isoformat(),
        "price_reaction_5m": "0%",
        "liquidity_flag": True,
        "social_score": ss,
        "social_volume": sv,
        "title": title,
    }


def fetch_new_events() -> List[Dict[str, Any]]:
    events: List[Dict[str, Any]] = []

    if CONFIG["sandbox"]:
        # sandbox: synthesize fake events every ~10s
        global _SANDBOX_LAST_EVENT_TS
        now = time.time()
        if now - _SANDBOX_LAST_EVENT_TS >= 10:
            _SANDBOX_LAST_EVENT_TS = now
            n = random.randint(1, 3)
            syms = ["AAPL", "NVDA", "TSLA", "GME", "AMC", "MSFT"]
            events = [_sandbox_make_event(random.choice(syms)) for _ in range(n)]
    else:
        # live: pull SEC + Benzinga
        try:
            events += fetch_sec_filings(CONFIG, SEC_RSS_TOKEN, _sec_poll_allowed_now)
        except Exception:
            pass
        try:
            events += fetch_benzinga_news(CONFIG, BENZINGA_API_KEY, _news_poll_allowed_now)
        except Exception:
            pass

    seen = set()
    ded: List[Dict[str, Any]] = []
    for e in events:
        key = (
            e.get("ticker"),
            e.get("event_type"),
            (e.get("timestamp") or "")[:16],
            e.get("source"),
        )
        if key in seen:
            continue
        seen.add(key)
        ded.append(e)

    _dbg("events fetched", raw=len(events), dedup=len(ded))
    return ded


def refresh_crypto_watchlist() -> list[str]:
    """
    Build a dynamic crypto watchlist:
    - USD quote only
    - tradable + not delisted
    - sort by 24h volume
    - keep top N plus manual must-watch list
    """
    if not CONFIG.get("crypto_enabled", False):
        return []

    n = CONFIG.get("crypto_watch_dynamic_top_n", 10)
    data = coinbase_get("/products") or []

    pairs: list[tuple[str, float]] = []
    for p in data:
        try:
            if (not p.get("trading_disabled")) and p.get("quote_currency") == "USD":
                sym = p["id"]  # e.g. "BTC-USD"
                vol = float(p.get("base_volume", 0) or 0.0)
                pairs.append((sym, vol))
        except Exception:
            continue

    # sort by volume desc
    pairs.sort(key=lambda x: x[1], reverse=True)
    dynamic = [sym for sym, _ in pairs[:n]]

    manual = CONFIG.get("crypto_manual_watch", [])
    watch: list[str] = []
    for s in manual + dynamic:
        if s not in watch:
            watch.append(s)

    _dbg("crypto watchlist refreshed", count=len(watch))
    try:
        _save(
            CONFIG["crypto_watch_file"],
            {"watch": watch, "ts": _now_utc().isoformat()},
        )
    except Exception:
        pass

    CONFIG["crypto_watchlist"] = watch


# when crypto is on, you might STILL want equity news
if CONFIG.get("crypto_enable") and CONFIG.get("crypto_mute_equity_news", False):
    CONFIG["news_enable"] = False
    CONFIG["sec_rss_enable"] = False
    return watch


def get_market_snapshot() -> MarketSnapshot:
    """
    Pull (or approximate) the core regime inputs:
      - vix_now, vix_5d_ago
      - realized_vol_20d from SPY returns
      - breadth_up_frac (advancers / total)
      - spy_trend_slope (50dma - 200dma)
    Tries to use any router you already have; falls back to defaults if needed.
    """
    now = _now_utc()

    # --- defaults (fallback if we can't pull real data) -----------------
    vix_now = 20.0
    vix_5d_ago = 19.0
    realized_vol_20d = 0.20
    breadth_up_frac = 0.50
    spy_trend_slope = 0.0

    # Try to find a router object the bot already uses
    router = (
        globals().get("DATA_ROUTER")
        or globals().get("data_router")
        or globals().get("router")
        or globals().get("DR")
    )

    # 1) VIX now + 5d-ago
    try:
        if router is not None and hasattr(router, "get_index_quote"):
            quote_vix = router.get_index_quote("VIX")
            vix_now = float(quote_vix.get("last", vix_now))

        if router is not None and hasattr(router, "get_index_history"):
            vix_hist = router.get_index_history("VIX", days=10)
            if isinstance(vix_hist, list) and len(vix_hist) >= 6:
                vix_5d_ago = float(vix_hist[-6].get("close", vix_5d_ago))
    except Exception as e:
        _safe_log("regime", f"VIX snapshot fallback: {e}", level="WARN")

    # 2) SPY 20d realized vol
    try:
        if router is not None and hasattr(router, "get_index_history"):
            spy_hist = router.get_index_history("SPY", days=60)
            if isinstance(spy_hist, list) and len(spy_hist) >= 21:
                rets: List[float] = []
                for i in range(-20, -1):
                    p0 = float(spy_hist[i - 1]["close"])
                    p1 = float(spy_hist[i]["close"])
                    if p0 > 0:
                        rets.append((p1 - p0) / p0)
                if rets:
                    realized_vol_20d = (sum(r * r for r in rets) / len(rets)) ** 0.5
    except Exception as e:
        _safe_log("regime", f"SPY realized vol fallback: {e}", level="WARN")

    # 3) Breadth (advancers / total) if you have any breadth helper
    try:
        breadth_fn = (
            globals().get("get_market_breadth")
            or globals().get("market_breadth_snapshot")
        )
        if callable(breadth_fn):
            b = breadth_fn()
            total = float(
                b.get("total")
                or (b.get("advancers", 0) + b.get("decliners", 0))
            )
            adv = float(b.get("advancers", 0.0))
            if total > 0:
                breadth_up_frac = adv / total
    except Exception as e:
        _safe_log("regime", f"Breadth fallback: {e}", level="WARN")

    # 4) Trend slope (50dma - 200dma)
        try:
            if router is not None and hasattr(router, "get_index_history"):
                spy_hist = router.get_index_history("SPY", days=220)
            if isinstance(spy_hist, list) and len(spy_hist) >= 200:
                closes = [float(bar["close"]) for bar in spy_hist]
                ma50 = sum(closes[-50:]) / 50.0
                ma200 = sum(closes[-200:]) / 200.0
                spy_trend_slope = ma50 - ma200
        except Exception as e:
            _safe_log("regime", f"Trend slope fallback: {e}", level="WARN")

    # crude IV rank proxy 0–100 using VIX vs your regime bounds
    try:
        low = float(CONFIG["regime_vix_low"])
        high = float(CONFIG["regime_vix_high"])
        iv_rank = 100.0 * (vix_now - low) / max(high - low, 1e-6)
        iv_rank = max(0.0, min(100.0, iv_rank))
    except Exception:
        iv_rank = 50.0

    return MarketSnapshot(
        vix_now=vix_now,
        vix_5d_ago=vix_5d_ago,
        realized_vol_20d=realized_vol_20d,
        breadth_up_frac=breadth_up_frac,
        spy_trend_slope=spy_trend_slope,
        iv_rank=iv_rank,
        ts=now,
    )


# =========================================================
# Option helpers & sizing (PRO)
# =========================================================
def _log_entry_signal(
    event: Dict[str, Any],
    opt: Dict[str, Any],
    pos: Dict[str, Any],
    sizing: Dict[str, float],
    expiry: str,
    conf_pct: float,
    ev_dollars: float,
):
    """
    Write a detailed 'ENTER' signal block into trades.log
    like the original design.
    """
    try:
        ts = _now_utc().strftime("%Y-%m-%d %H:%M:%S UTC")
        strike = opt.get("strike", "n/a")
        src = event.get("source", "unknown")
        tp = int(pos["exit_plan"].get("tp_pct", 0) * 100)
        sl = int(pos["exit_plan"].get("sl_pct", 0) * 100)
        max_h = int(pos["exit_plan"].get("max_hours", 0))

        risk_ct = float(sizing.get("risk_per_contract", 0.0))
        risk_total = risk_ct * int(pos.get("qty", 1))

        with open(CONFIG["trades_log"], "a", encoding="utf-8") as f:
            f.write("\n")
            f.write(f"{ts} - ENTER SIGNAL\n")
            f.write(f"Ticker: {event.get('ticker','')}\n")
            f.write(f"Option: {opt.get('symbol','')}\n")
            f.write(f"Strike: {strike}\n")
            f.write(f"Expiration: {expiry}\n")
            f.write(f"Size: {pos.get('qty',1)} contract(s)\n")
            f.write(f"Bot Confidence: {conf_pct:.1f}%\n")
            f.write(f"Trigger: {src}\n")
            f.write(f"Exit: TP {tp}% / SL {sl}% / Max {max_h}h\n")
            f.write(f"EV: ${ev_dollars:.2f}\n")
            f.write(f"Risk/ct: ${risk_ct:.2f}   Total Risk: ${risk_total:.2f}\n")
            f.write("Liquidity: OK\n")
    except Exception:
        pass


def _log_exit_signal(closed: Dict[str, Any]):
    """
    Write a detailed 'EXIT' signal block into trades.log
    when a position closes.
    """
    try:
        ts = closed.get("exit_at") or _now_utc().strftime("%Y-%m-%d %H:%M:%S UTC")
        ticker = closed.get("ticker", "")
        opt = closed.get("option", "")
        reason = closed.get("exit_reason", "")
        pnl_abs = float(closed.get("pnl_abs", 0.0) or 0.0)
        pnl_pct = float(closed.get("pnl_pct", 0.0) or 0.0)
        entry = float(closed.get("entry_price", 0.0) or 0.0)
        exit_px = float(closed.get("exit_price", entry) or entry)
        qty = closed.get("qty", 0)

        with open(CONFIG["trades_log"], "a", encoding="utf-8") as f:
            f.write("\n")
            f.write(f"{ts} - EXIT SIGNAL\n")
            f.write(f"Ticker: {ticker}\n")
            f.write(f"Option: {opt}\n")
            f.write(f"Reason: {reason}\n")
            f.write(f"Qty: {qty}\n")
            f.write(f"Entry: ${entry:.2f}   Exit: ${exit_px:.2f}\n")
            f.write(f"PNL: ${pnl_abs:.2f}  ({pnl_pct:.2f}%)\n")
    except Exception:
        pass


def _price(opt: Dict[str, Any]) -> float:
    for k in ("mid", "mark", "last", "ask", "bid", "price"):
        v = opt.get(k)
        try:
            if v is not None:
                p = float(v)
                if p > 0:
                    return max(p, 0.01)
        except Exception:
            pass
    return 1.00


def _passes_liq(opt: Dict[str, Any]) -> bool:
    oi_ok = ("oi" not in opt) or float(opt.get("oi") or 0) >= CONFIG["min_oi"]
    vol_ok = ("volume" not in opt) or float(opt.get("volume") or 0) >= CONFIG["min_volume"]

    if "bid" in opt and "ask" in opt:
        try:
            spr = float(opt["ask"]) - float(opt["bid"])
            sp_ok = spr <= CONFIG["max_spread"]
        except Exception:
            sp_ok = True
    else:
        sp_ok = True

    prem_ok = _price(opt) <= CONFIG["max_premium_per_contract"]
    return oi_ok and vol_ok and sp_ok and prem_ok


def float_price(x, default: float = 0.0) -> float:
    """Safe float parser for API strings/numbers."""
    try:
        v = float(x)
        if math.isnan(v) or math.isinf(v):
            return default
        return v
    except Exception:
        return default


def _spread_pct_of_premium(opt: dict) -> float:
    try:
        b = float(opt.get("bid") or 0.0)
        a = float(opt.get("ask") or 0.0)
        mid = (a + b) / 2 if a > 0 and b > 0 else float(opt.get("mark") or 0.0)
        if mid <= 0:
            return 1.0
        return max(0.0, (a - b) / mid)
    except Exception:
        return 1.0


def _pro_limit_price(side: str, bid: float, ask: float, mark: float) -> float:
    mid = (bid + ask) / 2.0 if bid > 0 and ask > 0 else (mark or max(bid, ask))
    slip = float(CONFIG.get("max_spread_pct_of_premium", 0.15))
    if side == "BUY":
        px = min(ask, mid * (1.0 + slip))
    else:
        px = max(bid, mid * (1.0 - slip))
    return round(max(px, 0.01), 2)


def _kelly_fraction(prob: float, tp_pct: float, sl_pct: float) -> float:
    R = tp_pct / max(sl_pct, 1e-6)
    f = prob - (1.0 - prob) / max(R, 1e-6)
    return max(
        0.0,
        min(float(CONFIG.get("kelly_fraction_cap", 0.25)), f),
    )


def _size_long_contracts(
    premium: float, prob: float, tp_pct: float, sl_pct: float
) -> Tuple[int, Dict[str, float]]:
    risk_per_contract = max(0.01, sl_pct * premium * 100.0)

    if CONFIG.get("use_kelly", True):
        f = _kelly_fraction(prob, tp_pct, sl_pct)
        risk_budget = float(CONFIG["account_size"]) * f
    else:
        risk_budget = (
            float(CONFIG["account_size"])
            * float(CONFIG["risk_target_daily"])
            * 0.5
        )
        f = risk_budget / max(float(CONFIG["account_size"]), 1e-6)

    daily_cap = float(CONFIG["account_size"]) * float(
        CONFIG["risk_target_daily"]
    )
    risk_budget = min(risk_budget, daily_cap)

    qty = int(risk_budget // risk_per_contract)
    qty = max(
        1 if CONFIG.get("training_mode") else 1,
        min(qty, int(CONFIG["max_contracts_per_trade"])),
    )
    return qty, {
        "kelly_f": round(f, 4),
        "risk_budget": round(risk_budget, 2),
        "risk_per_contract": round(risk_per_contract, 2),
    }


def _pick_by_delta(chain: List[Dict[str, Any]], bullish: bool) -> Optional[Dict[str, Any]]:
    target = 0.4 if bullish else -0.4
    pool = [c for c in chain if (c.get("option_type") == "call") == bullish]
    if not pool:
        return None
    for c in pool:
        try:
            c["_d_err"] = abs(float(c.get("delta") or 0.0) - target)
        except Exception:
            c["_d_err"] = 9.9
    pool.sort(key=lambda x: x["_d_err"])
    return pool[0]

# =========================================================
# Scoring / prob / meme — PRO+EMPIRE
# =========================================================
def build_event_metadata(event: Dict[str, Any], batch: int = 0) -> Dict[str, Any]:
    src = event.get("source", "other")
    tier = (
        1
        if src in ("company_PR", "regulator")
        else (2 if src in ("benzinga", "refinitiv", "sec_rss") else 3)
    )
    title = (event.get("title") or "").lower()
    ss = 1
    if any(
        w in title
        for w in [
            "guidance cut",
            "downgrade",
            "recall",
            "probe",
            "breach",
            "miss",
            "beats",
            "raises",
            "upgrade",
            "buyback",
            "dividend",
            "offering",
            "prospectus",
            "f-1",
            "s-1",
        ]
    ):
        ss = 3
    if "plunge" in title or "soars" in title:
        ss = 4
    rec = None
    ts = event.get("timestamp")
    if ts:
        try:
            t = datetime.datetime.fromisoformat(ts.replace("Z", "+00:00"))
            rec = (_now_utc() - t).total_seconds()
        except Exception:
            pass
    return {
        "source_tier": tier,
        "surprise_strength": ss,
        "recency_seconds": rec,
        "market_crowding": batch,
    }


def score_event(event: Dict[str, Any], mkt: Optional[Dict[str, Any]] = None) -> Tuple[int, float]:
    score = 0
    MAX = 5

    if event.get("event_type") in (
        "earnings_miss",
        "guidance_cuts",
        "major_downgrades",
        "equity_offering",
    ):
        score += 3
    elif event.get("event_type") in (
        "earnings_beat",
        "upgrade",
        "mna",
        "regulatory_approval",
        "activist_stake",
    ):
        score += 3

    if event.get("source") in (
        "benzinga",
        "company_PR",
        "regulator",
        "refinitiv",
        "sec_rss",
    ):
        score += 1

    title = (event.get("title") or "").lower()
    bad = [
        "cut",
        "lower",
        "downgrade",
        "recall",
        "probe",
        "breach",
        "hack",
        "offering",
        "shelf",
        "prospectus",
        "going concern",
    ]
    good = [
        "beat",
        "raises",
        "upgrade",
        "approval",
        "acquire",
        "buyout",
        "buyback",
        "dividend",
        "special dividend",
        "activist",
    ]
    if any(w in title for w in bad):
        score += 1
    if any(w in title for w in good):
        score += 1

    if mkt:
        d = event.get("direction")
        if d == "bullish" and mkt.get("trend_15m") == "up":
            score += 1
        if d == "bearish" and mkt.get("trend_15m") == "down":
            score += 1
        if mkt.get("rvol", 1.0) > 1.2:
            score += 1
        if mkt.get("spread_ok") is False:
            score -= 1

    score = max(0, min(score, MAX))
    return score, (score / MAX) * 100.0


def is_bullish_event(e: Dict[str, Any]) -> Optional[bool]:
    d = (e.get("direction") or "neutral").lower()
    if d == "bullish":
        return True
    if d == "bearish":
        return False
    return None


def detect_meme_squeeze(e: Dict[str, Any], m: Optional[Dict[str, Any]] = None) -> bool:
    if not CONFIG.get("meme_enable", True):
        return False
    t = (e.get("ticker") or "").upper()
    sv = float(e.get("social_volume") or 0)
    ss = float(e.get("social_score") or 0.0)
    r = float((m or {}).get("rvol") or 1.0)
    return (
        (r >= CONFIG["meme_min_rvol"])
        and (
            (sv >= CONFIG["meme_min_social_volume"])
            or (ss >= CONFIG["meme_min_social_score"])
        )
        and (not CONFIG["meme_tickers_hint"] or t in CONFIG["meme_tickers_hint"])
    )


def compute_probability(
    event: Dict[str, Any],
    mkt: Dict[str, Any],
    opt: Dict[str, Any],
) -> Tuple[float, Dict[str, float]]:
    # base from DB (learning) or CONFIG
    p0 = min(
        max(float(params_get("conf_base_rate", CONFIG["conf_base_rate"])), 0.01), 0.99
    )
    odds = p0 / (1 - p0)
    L: Dict[str, float] = {}

    src = (event.get("source") or "").lower()
    L["source"] = (
        1.30
        if src in ("company_pr", "regulator")
        else 1.15 if src in ("benzinga", "refinitiv", "sec_rss") else 1.0
    )

    strong = {
        "earnings_miss",
        "guidance_cuts",
        "major_downgrades",
        "equity_offering",
        "earnings_beat",
        "upgrade",
        "mna",
        "regulatory_approval",
        "activist_stake",
    }
    L["event_type"] = 1.25 if event.get("event_type") in strong else 1.0

    d = (event.get("direction") or "neutral").lower()
    tr = mkt.get("trend_15m")
    L["trend"] = (
        1.15
        if ((d == "bullish" and tr == "up") or (d == "bearish" and tr == "down"))
        else (0.90 if d in ("bullish", "bearish") and tr in ("up", "down") else 1.0)
    )

    r = float(mkt.get("rvol") or 1.0)
    if r >= 2.0:
        L["rvol"] = 1.25
    elif r >= 1.5:
        L["rvol"] = 1.15
    elif r >= 1.0:
        L["rvol"] = 1.05
    elif r <= 0.8:
        L["rvol"] = 0.90
    else:
        L["rvol"] = 1.0

    age = _age_seconds(event.get("timestamp"))
    if age is None:
        L["freshness"] = 1.0
    elif age <= 60:
        L["freshness"] = 1.20
    elif age <= 300:
        L["freshness"] = 1.10
    elif age > 3600:
        L["freshness"] = 0.80
    elif age > 1800:
        L["freshness"] = 0.90
    else:
        L["freshness"] = 1.0

    spread = 1.0
    try:
        b = float(opt.get("bid") or 0)
        a = float(opt.get("ask") or 0)
        if b > 0 and a > 0:
            s = a - b
            spread = (
                1.05
                if s <= 0.10
                else 1.02 if s <= 0.30 else 0.97 if s <= 0.70 else 0.90
            )
    except Exception:
        pass

    oi_lr = (
        1.02
        if (
            float(opt.get("oi") or 0) >= CONFIG["min_oi"]
            and float(opt.get("volume") or 0) >= CONFIG["min_volume"]
        )
        else 0.95
    )
    L["options"] = spread * oi_lr

    L["meme"] = (
        1.35
        if detect_meme_squeeze(event, mkt)
        else (
            1.05
            if (
                float(event.get("social_volume") or 0)
                >= CONFIG["meme_min_social_volume"] * 0.5
                or float(event.get("social_score") or 0.0) >= 0.6
            )
            else 1.0
        )
    )

    for v in L.values():
        odds *= max(v, 0.01)

    prob = odds / (1 + odds)
    prob = min(max(prob, 0.01), 0.99)
    return prob, L


def _direction_or_none(event: Dict[str, Any], market: Dict[str, Any]) -> Optional[bool]:
    d = is_bullish_event(event)
    if d is None and detect_meme_squeeze(event, market):
        _dbg("meme-squeeze override → bullish", ticker=event.get("ticker"))
        return True
    return d


# =========================================================
# Risk / exposure gates (merge)
# =========================================================
def _can_trade_underlying(ticker: str) -> bool:
    if (
        len(
            [
                p
                for p in load_positions()
                if p.get("ticker") == ticker and p.get("status", "OPEN") == "OPEN"
            ]
        )
        >= CONFIG.get("max_open_per_underlying", 2)
    ):
        return False
    last = _TICKER_LAST_TRADE.get(ticker)
    if last and (_now_utc() - last).total_seconds() < CONFIG["underlying_cooldown_min"] * 60:
        return False
    return True


def _per_name_exposure_ok(ticker: str, add_notional: float) -> bool:
    # read JSON positions + DB positions (just in case)
    open_json = [
        p
        for p in load_positions()
        if p.get("status", "OPEN") == "OPEN" and p.get("ticker") == ticker
    ]
    current = 0.0
    for p in open_json:
        if p.get("type") == "long_option":
            current += float(p.get("entry_price", 0.0)) * 100 * int(p.get("qty", 0))
        elif p.get("type") == "credit_put_spread":
            # use max loss approx
            width = 1.0
            try:
                sh = float(p["short_leg"]["strike"])
                ll = float(p["long_leg"]["strike"])
                width = max(0.01, sh - ll)
            except Exception:
                pass
            max_loss = (width - float(p.get("entry_credit", 0.0))) * 100 * int(
                p.get("qty", 0)
            )
            current += max_loss
    cap = STATE["equity"] * CONFIG.get("per_name_exposure_pct", 0.25)
    return (current + add_notional) <= cap


def _daily_loss_limit_breached() -> bool:
    dd = 1.0 - (STATE["equity"] / CONFIG["starting_cash"])
    return dd >= CONFIG["daily_loss_limit_pct"]


def _dd_ok_to_trade() -> bool:
    return _dd_pct(STATE["equity"]) < CONFIG["max_drawdown_pct"]


BROKER = None
_TRADIER_DATA_CLIENT: Optional[TradierClient] = None
_LAST_BROKER_DATA_SYNC = 0.0


def _safe_float(val: Any, default: Optional[float] = None) -> Optional[float]:
    try:
        if val is None:
            return default
        f = float(val)
        if math.isnan(f) or math.isinf(f):
            return default
        return f
    except Exception:
        return default


def _capture_http_metric(metric: Dict[str, Any]) -> None:
    if not metric:
        return
    try:
        conn = db()
        cur = conn.cursor()
        cur.execute(
            """
            INSERT INTO http_metrics (ts, method, path, status, latency_ms, error, retries)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                metric.get("ts") or _now_utc().isoformat(),
                metric.get("method"),
                metric.get("path"),
                metric.get("status"),
                _safe_float(metric.get("latency_ms")),
                metric.get("error"),
                int(metric.get("retries", 0) or 0),
            ),
        )
        conn.commit()
        conn.close()
    except Exception:
        # metric logging must never break trading
        pass


def _tradier_data_client() -> Optional[TradierClient]:
    global _TRADIER_DATA_CLIENT
    if not (TRADIER_BASE and TRADIER_TOKEN and TRADIER_ACCOUNT):
        return None
    if _TRADIER_DATA_CLIENT is None:
        _TRADIER_DATA_CLIENT = TradierClient(
            TRADIER_BASE,
            TRADIER_TOKEN,
            TRADIER_ACCOUNT,
            preview_default=True,
            env="data",
            fast_mode=True,
            metrics_hook=_capture_http_metric,
        )
    return _TRADIER_DATA_CLIENT


def _broker():
    global BROKER
    # In paper mode, never instantiate or use live broker for options
    if PAPER_MODE:
        return None
    if BROKER is None and TRADIER_TOKEN and TRADIER_ACCOUNT and TRADIER_BASE:
        BROKER = TradierClient(
            TRADIER_BASE,
            TRADIER_TOKEN,
            TRADIER_ACCOUNT,
            preview_default=bool(CONFIG.get("order_preview", False)),
            env="live" if ORDER_ROUTE.endswith("live") else "sandbox",
            fast_mode=bool(CONFIG.get("broker_fast_mode", False)),
            metrics_hook=_capture_http_metric,
        )
    return BROKER


def _pick_balance_value(balances: Dict[str, Any], *keys: str) -> Optional[float]:
    for key in keys:
        if key in balances:
            val = _safe_float(balances.get(key))
            if val is not None:
                return val
    return None


def _persist_equity_curve_daily(client: TradierClient, snap_ts: datetime.datetime) -> None:
    balances, err = client.get_account_balance()
    if err or not balances:
        raise RuntimeError(err or "no balances data")

    date_key = snap_ts.date().isoformat()
    row = {
        "ts": date_key,
        "net_liquidation_value": _pick_balance_value(
            balances,
            "total_equity",
            "equity",
            "account_value",
        ),
        "cash": _pick_balance_value(
            balances,
            "cash",
            "cash_available",
            "pending_cash",
        ),
        "margin_used": _pick_balance_value(
            balances,
            "margin",
            "margin_requirement",
            "short_balance",
        ),
        "buying_power": _pick_balance_value(
            balances,
            "buying_power",
            "day_trade_buying_power",
            "option_buying_power",
        ),
        "realized_pnl_day": _pick_balance_value(
            balances,
            "realized_pl_day",
            "realized_gainloss",
        ),
        "unrealized_pnl_day": _pick_balance_value(
            balances,
            "unrealized_pl",
            "unrealized_gainloss",
        ),
        "max_intraday_drawdown": None,
        "updated_at": snap_ts.isoformat(),
    }

    conn = db()
    cur = conn.cursor()
    cur.execute(
        """
        INSERT INTO equity_curve_daily (
            ts, net_liquidation_value, cash, margin_used, buying_power,
            realized_pnl_day, unrealized_pnl_day, max_intraday_drawdown, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(ts) DO UPDATE SET
            net_liquidation_value=excluded.net_liquidation_value,
            cash=excluded.cash,
            margin_used=excluded.margin_used,
            buying_power=excluded.buying_power,
            realized_pnl_day=excluded.realized_pnl_day,
            unrealized_pnl_day=excluded.unrealized_pnl_day,
            max_intraday_drawdown=excluded.max_intraday_drawdown,
            updated_at=excluded.updated_at
        """,
        (
            row["ts"],
            row["net_liquidation_value"],
            row["cash"],
            row["margin_used"],
            row["buying_power"],
            row["realized_pnl_day"],
            row["unrealized_pnl_day"],
            row["max_intraday_drawdown"],
            row["updated_at"],
        ),
    )
    conn.commit()
    conn.close()


def _local_sleeve_map() -> Dict[str, str]:
    try:
        positions = load_positions()
    except Exception:
        return {}
    mapping: Dict[str, str] = {}
    for pos in positions:
        key = (pos.get("option") or pos.get("ticker") or "").upper()
        if not key:
            continue
        mapping[key] = pos.get("sleeve") or pos.get("type") or ""
    return mapping


def _persist_positions_snapshot(client: TradierClient, snap_ts: datetime.datetime) -> None:
    positions, err = client.get_positions()
    if err or positions is None:
        raise RuntimeError(err or "no positions data")

    snapshot_ts = snap_ts.isoformat()
    sleeves = _local_sleeve_map()

    rows: List[Tuple[Any, ...]] = []
    for pos in positions:
        sym = pos.get("symbol") or pos.get("option_symbol") or pos.get("instrument", {}).get("symbol")
        if not sym:
            continue
        symbol_key = str(sym).upper()
        underlying = pos.get("underlying") or pos.get("root_symbol") or pos.get("symbol")
        qty = _safe_float(pos.get("quantity"), 0.0) or 0.0
        avg_price = (
            _safe_float(pos.get("average_price"))
            or _safe_float(pos.get("cost_basis"))
            or _safe_float(pos.get("price"))
        )
        market_value = _safe_float(pos.get("market_value"))
        market_price = None
        if market_value is not None and qty:
            try:
                market_price = market_value / qty
            except ZeroDivisionError:
                market_price = None
        if market_price is None:
            market_price = _safe_float(pos.get("last_price")) or _safe_float(pos.get("close"))
        if market_price is None:
            market_price = _safe_float(pos.get("current_price"))
        if market_price is None and avg_price is not None:
            market_price = avg_price
        if market_value is None and market_price is not None:
            market_value = market_price * qty

        greeks = pos.get("greeks") or {}
        delta = _safe_float(greeks.get("delta"))
        gamma = _safe_float(greeks.get("gamma"))
        vega = _safe_float(greeks.get("vega"))
        theta = _safe_float(greeks.get("theta"))

        rows.append(
            (
                snapshot_ts,
                sym,
                underlying,
                qty,
                avg_price,
                market_price,
                market_value,
                delta,
                gamma,
                vega,
                theta,
                sleeves.get(symbol_key, ""),
                "tradier",
            )
        )

    if not rows:
        return

    conn = db()
    cur = conn.cursor()
    cur.execute("DELETE FROM positions_snapshot WHERE snapshot_ts=?", (snapshot_ts,))
    cur.executemany(
        """
        INSERT INTO positions_snapshot (
            snapshot_ts, symbol, underlying, qty, avg_price, market_price,
            market_value, delta, gamma, vega, theta, sleeve, source
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        rows,
    )
    conn.commit()
    conn.close()


def _sync_account_flows(client: TradierClient) -> None:
    events, err = client.get_account_history()
    if err:
        raise RuntimeError(err)
    if not events:
        return

    last_id = int(params_get("account_flows_last_id", 0.0))
    new_max = last_id
    conn = db()
    cur = conn.cursor()

    for evt in events:
        evt_id = int(_safe_float(evt.get("id"), 0) or 0)
        if evt_id and evt_id <= last_id:
            continue
        ts = (
            evt.get("transaction_date")
            or evt.get("trade_date")
            or evt.get("date")
            or _now_utc().isoformat()
        )
        row = (
            ts,
            evt.get("type") or evt.get("action"),
            _safe_float(evt.get("amount")),
            evt.get("description") or evt.get("details"),
            str(evt_id or evt.get("event_id") or _guid("FLOW")),
        )
        try:
            cur.execute(
                """
                INSERT OR IGNORE INTO account_flows
                    (ts, flow_type, amount, description, source_event)
                VALUES (?, ?, ?, ?, ?)
                """,
                row,
            )
        except Exception:
            continue
        new_max = max(new_max, evt_id)

    conn.commit()
    conn.close()

    if new_max > last_id:
        params_set("account_flows_last_id", float(new_max))


def sync_broker_account_data(force: bool = False) -> None:
    if not CONFIG.get("broker_data_sync_enable", True):
        return
    client = _tradier_data_client()
    if not client:
        return

    global _LAST_BROKER_DATA_SYNC
    interval = max(30, int(CONFIG.get("broker_data_sync_interval_sec", 300)))
    now_ts = time.time()
    if not force and (now_ts - _LAST_BROKER_DATA_SYNC) < interval:
        return

    snap_ts = _now_utc()
    try:
        _persist_equity_curve_daily(client, snap_ts)
    except Exception as e:
        _safe_log("tradier", f"equity snapshot failed: {e}", level="ERROR")

    try:
        _persist_positions_snapshot(client, snap_ts)
    except Exception as e:
        _safe_log("tradier", f"positions snapshot failed: {e}", level="ERROR")

    try:
        _sync_account_flows(client)
    except Exception as e:
        _safe_log("tradier", f"account flows sync failed: {e}", level="ERROR")

    _LAST_BROKER_DATA_SYNC = now_ts


def place_order_local(
    ticker: str,
    option_symbol: str,
    side: str,
    qty: int,
    limit_price: float,
    ts: str,
    meta: Dict[str, Any],
):
    orders = load_orders()
    oid = _guid("ORD")
    orders.append(
        {
            "order_id": oid,
            "ts": ts,
            "ticker": ticker,
            "option": option_symbol,
            "side": side,
            "qty": qty,
            "limit": limit_price,
            "status": "NEW",
            "meta": meta,
        }
    )
    save_orders(orders)
    # also into DB
    db_insert(
        "orders",
        {
            "ts": ts,
            "order_id": oid,
            "ticker": ticker,
            "option_symbol": option_symbol,
            "side": side,
            "qty": qty,
            "limit_price": limit_price,
            "status": "NEW",
            "sleeve": meta.get("sleeve", ""),
            "broker_order_id": meta.get("broker_order_id", ""),
        },
    )
    return oid


def try_fill_orders(latest_prices: Dict[str, float]):
    orders = load_orders()
    fills = load_fills()
    changed = False
    for o in orders:
        if o["status"] != "NEW":
            continue
        sym = o["option"]
        side = o["side"]
        limit = o["limit"]
        px = latest_prices.get(sym)
        if px is None:
            continue
        should_fill = (side == "BUY" and px <= limit) or (side == "SELL" and px >= limit)
        if should_fill:
            o["status"] = "FILLED"
            fills.append(
                {
                    "order_id": o["order_id"],
                    "ts": _now_utc().isoformat(),
                    "option": sym,
                    "side": side,
                    "qty": o["qty"],
                    "price": px,
                }
            )
            # DB fill
            db_insert(
                "fills",
                {
                    "ts": _now_utc().isoformat(),
                    "order_id": o["order_id"],
                    "option_symbol": sym,
                    "side": side,
                    "qty": o["qty"],
                    "price": px,
                },
            )
            gross = px * 100 * o["qty"]
            if side == "BUY":
                STATE["cash"] -= gross
            else:
                STATE["cash"] += gross
            changed = True
    if changed:
        save_orders(orders)
        save_fills(fills)


def _walk_price(limit: float, side: str, premium: float, attempt: int) -> float:
    bps = float(CONFIG.get("walk_spread_bps", 5)) / 10_000.0
    adj = (attempt + 1) * bps * max(premium, 0.5)
    if side == "BUY":
        return round(limit + adj, 2)
    else:
        return round(limit - adj, 2)


def route_single_leg_option(
    ticker: str,
    opt: Dict[str, Any],
    qty: int,
    limit: float,
    open_trade: bool = True,
) -> Tuple[Optional[str], Optional[str]]:
    br = _broker()
    if not br:
        return None, "Broker not configured"
    side = "buy_to_open" if open_trade else "sell_to_close"
    preview = bool(CONFIG.get("order_preview", False))
    last_err = None
    for attempt in range(1 + int(CONFIG.get("walk_spread_retries", 0))):
        px = _walk_price(
            limit,
            "BUY" if side.startswith("buy") else "SELL",
            _price(opt),
            attempt,
        )
        oid, err, _raw = br.place_single_leg(
            opt["symbol"],
            side,
            qty,
            "limit",
            px,
            None,
            CONFIG.get("order_duration", "gtc"),
            ticker,
            preview,
        )
        if oid and not err:
            return oid, None
        last_err = err or "unknown order error"
    return None, last_err


def route_multileg_credit_spread(
    ul: str,
    short_put: Dict[str, Any],
    long_put: Dict[str, Any],
    qty: int,
    net_credit: float,
) -> Tuple[Optional[str], Optional[str]]:
    br = _broker()
    if not br:
        return None, "Broker not configured"
    legs = [
        {
            "option_symbol": short_put["symbol"],
            "side": "sell_to_open",
            "quantity": qty,
        },
        {
            "option_symbol": long_put["symbol"],
            "side": "buy_to_open",
            "quantity": qty,
        },
    ]
    preview = bool(CONFIG.get("order_preview", False))
    last_err = None
    for attempt in range(1 + int(CONFIG.get("walk_spread_retries", 0))):
        px = _walk_price(net_credit, "SELL", net_credit, attempt)
        oid, err, _raw = br.place_multileg_credit(
            ul,
            legs,
            px,
            CONFIG.get("order_duration", "gtc"),
            preview,
        )
        if oid and not err:
            return oid, None
        last_err = err or "unknown order error"
    return None, last_err


# =========================================================
# Brackets (OCO) — PRO
# =========================================================
def _make_long_bracket_levels(entry: float, tp_pct: float, sl_pct: float) -> Tuple[float, float]:
    target = round(entry * (1.0 + tp_pct), 2)
    stop = round(entry * (1.0 - sl_pct), 2)
    return max(target, 0.01), max(stop, 0.01)


def _create_broker_bracket_if_needed():
    if CONFIG["sandbox"] or not ORDER_ROUTE.startswith("tradier"):
        return
    br = _broker()
    if not br:
        return
    positions = load_positions()
    orders = load_orders()
    fills = load_fills()
    brackets = load_brackets()

    by_option_open = {
        p["option"]: p
        for p in positions
        if p.get("status") == "OPEN" and p.get("type") == "long_option"
    }
    bracketed = {
        b["pos_id"]
        for b in brackets
        if b.get("status") in ("LIVE", "PENDING")
    }
    buy_fills = {f["option"]: f for f in fills if f.get("side") == "BUY"}

    changed = False
    for opt, pos in by_option_open.items():
        pos_id = pos.get("pos_id")
        if not pos_id:
            pos["pos_id"] = _guid("POS")
            pos_id = pos["pos_id"]
            changed = True
        if pos_id in bracketed:
            continue
        f = buy_fills.get(opt)
        if not f:
            continue
        tp_pct = float(pos.get("exit_plan", {}).get("tp_pct", 0.40))
        sl_pct = float(pos.get("exit_plan", {}).get("sl_pct", 0.25))
        entry = float(pos.get("entry_price", f.get("price", 1.0)))
        tgt_px, stop_px = _make_long_bracket_levels(entry, tp_pct, sl_pct)
        qty = int(pos.get("qty", 1))

        oid_tgt, err_tgt, _ = br.place_single_leg(
            opt,
            "sell_to_close",
            qty,
            "limit",
            price=tgt_px,
            duration=CONFIG.get("order_duration", "gtc"),
            symbol_underlying=pos.get("ticker"),
        )
        if err_tgt:
            _dbg("Bracket target place error", error=err_tgt, option=opt)
            continue

        oid_stp, err_stp, _ = br.place_single_leg(
            opt,
            "sell_to_close",
            qty,
            "stop",
            price=None,
            stop=stop_px,
            duration=CONFIG.get("order_duration", "gtc"),
            symbol_underlying=pos.get("ticker"),
        )
        if err_stp:
            _dbg("Bracket stop place error", error=err_stp, option=opt)
            if oid_tgt:
                br.cancel_order(oid_tgt)
            continue

        brackets.append(
            {
                "pos_id": pos_id,
                "ticker": pos.get("ticker"),
                "option": opt,
                "target_order_id": oid_tgt,
                "stop_order_id": oid_stp,
                "status": "LIVE",
                "created_at": _now_utc().isoformat(),
            }
        )
        changed = True
        alert_info(
            "🧱 Bracket Placed",
            [f"{pos.get('ticker')} {opt}", f"Target ${tgt_px:.2f} / Stop ${stop_px:.2f}"],
        )

    if changed:
        save_positions(positions)
        save_brackets(brackets)


def _manage_broker_brackets():
    if CONFIG["sandbox"] or not ORDER_ROUTE.startswith("tradier"):
        return
    br = _broker()
    if not br:
        return
    brackets = load_brackets()
    if not brackets:
        return
    orders = load_orders()
    fills = load_fills()
    positions = load_positions()
    changed_b = False
    changed_p = False
    pos_by_opt = {
        p["option"]: p for p in positions if p.get("status") == "OPEN"
    }

    for b in brackets:
        if b.get("status") != "LIVE":
            continue
        oid_t, oid_s = b.get("target_order_id"), b.get("stop_order_id")
        ot = br.get_order(oid_t) if oid_t else None
        os_ = br.get_order(oid_s) if oid_s else None
        st_t = (ot or {}).get("status", "").lower()
        st_s = (os_ or {}).get("status", "").lower()

        def _close_local(reason: str, fill_px: float):
            nonlocal changed_p
            pos = pos_by_opt.get(b["option"])
            if not pos:
                return
            qty = int(pos.get("qty", 1))
            STATE["cash"] += fill_px * 100 * qty
            pnl_abs = (fill_px - float(pos["entry_price"])) * 100 * qty
            if float(pos["entry_price"]) > 0:
                pnl_pct = ((fill_px / float(pos["entry_price"])) - 1.0) * 100.0
            else:
                pnl_pct = 0.0
            closed = dict(pos)
            closed.update(
                {
                    "status": "CLOSED",
                    "exit_price": round(fill_px, 2),
                    "exit_at": _now_utc().isoformat(),
                    "exit_reason": reason,
                    "pnl_abs": round(pnl_abs, 2),
                    "pnl_pct": round(pnl_pct, 2),
                }
            )
            append_pnl(closed)
            _log_exit_signal(closed)
            positions_new = [
                p for p in positions if p.get("pos_id") != pos.get("pos_id")
            ]
            positions_new.append(closed)
            save_positions(positions_new)
            alert_exit(pos.get("ticker"), pos.get("option"), reason, pnl_abs, pnl_pct)
            # DB close
            db_insert(
                "positions",
                {
                    "pos_id": pos.get("pos_id"),
                    "opened_at": pos.get("opened_at"),
                    "closed_at": _now_utc().isoformat(),
                    "status": "CLOSED",
                    "type": pos.get("type"),
                    "ticker": pos.get("ticker"),
                    "option": pos.get("option"),
                    "qty": pos.get("qty"),
                    "entry_price": pos.get("entry_price"),
                    "exit_price": round(fill_px, 2),
                    "pnl_abs": round(pnl_abs, 2),
                    "pnl_pct": round(pnl_pct, 2),
                    "exit_reason": reason,
                    "sleeve": "event_long",
                    "confidence": pos.get("confidence"),
                    "score": pos.get("score"),
                    "meta": json.dumps(pos.get("metadata") or {}),
                },
            )
            changed_p = True

        if st_t == "filled":
            if oid_s:
                br.cancel_order(oid_s)
            px = float(
                (ot or {}).get("avg_fill_price")
                or (ot or {}).get("last_fill_price")
                or 0.0
            )
            _close_local("TP (broker)", px)
            b["status"] = "DONE"
            changed_b = True
            continue

        if st_s == "filled":
            if oid_t:
                br.cancel_order(oid_t)
            px = float(
                (os_ or {}).get("avg_fill_price")
                or (os_ or {}).get("last_fill_price")
                or 0.0
            )
            _close_local("SL (broker)", px)
            b["status"] = "DONE"
            changed_b = True
            continue

        if st_t in ("canceled", "cancelled") and st_s not in (
            "filled",
            "canceled",
            "cancelled",
        ):
            if oid_s:
                br.cancel_order(oid_s)
            b["status"] = "CANCELLED"
            changed_b = True

        if st_s in ("canceled", "cancelled") and st_t not in (
            "filled",
            "canceled",
            "cancelled",
        ):
            if oid_t:
                br.cancel_order(oid_t)
            b["status"] = "CANCELLED"
            changed_b = True

    if changed_b:
        save_brackets(brackets)


def sync_broker_orders_into_local():
    if CONFIG["sandbox"] or not ORDER_ROUTE.startswith("tradier"):
        return
    br = _broker()
    if not br:
        return
    broker_orders = br.list_orders()
    if not broker_orders:
        return
    orders = load_orders()
    fills = load_fills()
    ids_local = {
        o.get("broker_order_id"): o for o in orders if o.get("broker_order_id")
    }
    changed = False

    for bo in broker_orders:
        bid = str(bo.get("id") or "")
        if not bid:
            continue
        status = (bo.get("status") or "").upper()
        lo = ids_local.get(bid)
        if lo:
            if status and lo.get("status") != status:
                lo["status"] = status
                changed = True
            if status.lower() == "filled":
                if not any(f.get("order_id") == lo["order_id"] for f in fills):
                    px = float(
                        bo.get("avg_fill_price")
                        or bo.get("last_fill_price")
                        or lo.get("limit")
                        or 0.0
                    )
                    fills.append(
                        {
                            "order_id": lo["order_id"],
                            "ts": _now_utc().isoformat(),
                            "option": lo.get("option"),
                            "side": lo.get("side"),
                            "qty": lo.get("qty"),
                            "price": px,
                        }
                    )
                    # DB fill
                    db_insert(
                        "fills",
                        {
                            "ts": _now_utc().isoformat(),
                            "order_id": lo["order_id"],
                            "option_symbol": lo.get("option"),
                            "side": lo.get("side"),
                            "qty": lo.get("qty"),
                            "price": px,
                        },
                    )
                    changed = True
        else:
            orders.append(
                {
                    "order_id": _guid("ORD-BROKER"),
                    "broker_order_id": bid,
                    "ts": _now_utc().isoformat(),
                    "ticker": bo.get("symbol") or "",
                    "option": bo.get("option_symbol") or "",
                    "side": bo.get("side") or "",
                    "qty": int(bo.get("quantity") or 0),
                    "limit": float(bo.get("price") or 0) if bo.get("price") else None,
                    "status": status or "NEW",
                    "meta": {"broker_sync": True},
                }
            )
            changed = True

    if changed:
        save_orders(orders)
        save_fills(fills)

# =========================================================
# Marking / Equity / Exits — fused
# =========================================================
def _sand_advance(symbol: str, entry: float) -> float:
    prev = _SANDBOX_MARKS.get(symbol, entry if entry > 0 else 1.0)
    shock = random.gauss(0.0005, 0.02)
    new = max(0.05, round(prev * (1.0 + shock), 2))
    _SANDBOX_MARKS[symbol] = new
    return new


def _mark_spread_debit(
    short_leg: Dict[str, Any],
    long_leg: Dict[str, Any],
    sandbox: bool = False,
) -> float:
    if sandbox:
        base = max(
            0.01,
            round(
                (float(short_leg.get("mark", 1.0)) - float(long_leg.get("mark", 0.5)))
                * random.uniform(0.6, 1.1),
                2,
            ),
        )
        return base
    sb, sa = float(short_leg.get("bid", 0)), float(short_leg.get("ask", 0))
    lb, la = float(long_leg.get("bid", 0)), float(long_leg.get("ask", 0))
    short_mid = (
        (sb + sa) / 2.0
        if sb > 0 and sa > 0
        else float(short_leg.get("mark") or sb or sa or 0.5)
    )
    long_mid = (
        (lb + la) / 2.0
        if lb > 0 and la > 0
        else float(long_leg.get("mark") or lb or la or 0.2)
    )
    return max(0.01, round(short_mid - long_mid, 2))


def mark_positions_and_equity() -> Dict[str, Any]:
    """
    Mark all open positions using either sandbox prices or live Tradier quotes,
    then recompute equity/cash snapshot and append to equity_curve.

    Returns a small summary dict for dashboard; main work is side-effects
    on analytics.json and equity_curve files + STATE.
    """
    positions = load_positions()
    latest: Dict[str, float] = {}

    sandbox_mode = CONFIG.get("sandbox", True) or not TRADIER_TOKEN

    # ======================================================================
    # SANDBOX PATH: fake option prices via _sand_advance
    # ======================================================================
    if sandbox_mode:
        for pos in positions:
            if pos.get("status") == "CLOSED":
                continue

            if pos.get("type") == "credit_put_spread":
                sl = pos["short_leg"]
                ll = pos["long_leg"]

                sl_mark = float_price(
                    sl.get("mark", sl.get("entry_price", 1.0)), 1.0
                )
                ll_mark = float_price(
                    ll.get("mark", ll.get("entry_price", 0.5)), 0.5
                )

                sl["mark"] = _sand_advance(sl["symbol"], sl_mark)
                ll["mark"] = _sand_advance(ll["symbol"], ll_mark)

                latest[pos["option"]] = _mark_spread_debit(sl, ll, sandbox=True)

            else:
                base = float_price(
                    pos.get("mark", pos.get("entry_price", 1.0)), 1.0
                )
                latest[pos["option"]] = _sand_advance(pos["option"], base)

    # ======================================================================
    # LIVE / PAPER TRADIER PATH
    # ======================================================================
    else:
        opt_syms: List[str] = []

        for p in positions:
            if p.get("status") == "CLOSED":
                continue
            if p.get("type") == "credit_put_spread":
                opt_syms.append(p["short_leg"]["symbol"])
                opt_syms.append(p["long_leg"]["symbol"])
            else:
                opt_syms.append(p["option"])

        quotes: Dict[str, Dict[str, Any]] = {}

        if opt_syms:
            symbols = ",".join(sorted(set(opt_syms)))
            qj = tradier_get(
                TRADIER_BASE,
                TRADIER_TOKEN,
                "/markets/quotes",
                {"symbols": symbols, "greeks": "true"},
            ) or {}

            raw = (qj.get("quotes") or {}).get("quote")
            if raw:
                qlist = raw if isinstance(raw, list) else [raw]

                for q in qlist:
                    sym = q.get("symbol")
                    if not sym:
                        continue
                    bid = float_price(q.get("bid"))
                    ask = float_price(q.get("ask"))
                    last = float_price(q.get("last"))

                    mid = bid + ask
                    if mid > 0:
                        mid *= 0.5
                    else:
                        mid = last

                    quotes[sym] = {
                        "bid": bid,
                        "ask": ask,
                        "last": last,
                        "mid": mid,
                    }

        for p in positions:
            if p.get("status") == "CLOSED":
                continue

            if p.get("type") == "credit_put_spread":
                sl = p["short_leg"]
                ll = p["long_leg"]

                qS = quotes.get(sl["symbol"], {})
                qL = quotes.get(ll["symbol"], {})

                sb = qS.get("bid", float_price(sl.get("bid")))
                sa = qS.get("ask", float_price(sl.get("ask")))
                lb = qL.get("bid", float_price(ll.get("bid")))
                la = qL.get("ask", float_price(ll.get("ask")))

                short_mid = (
                    (sb + sa) / 2.0
                    if sb > 0 and sa > 0
                    else float_price(sl.get("mark"), 0.8)
                )
                long_mid = (
                    (lb + la) / 2.0
                    if lb > 0 and la > 0
                    else float_price(ll.get("mark"), 0.4)
                )

                latest[p["option"]] = max(
                    0.01, round(short_mid - long_mid, 2)
                )

            else:
                sym = p["option"]
                q = quotes.get(sym, {})
                mid = q.get("mid")

                if mid is None or mid <= 0:
                    mid = float_price(
                        p.get("mark", p.get("entry_price")), 1.0
                    )

                latest[sym] = max(0.01, round(mid, 2))

    # ======================================================================
    # EQUITY / CASH / CURVE UPDATE
    # ======================================================================
    analytics = _load(CONFIG.get("analytics_file", "analytics.json"), {})

    # prefer STATE cash if present, else analytics, else CONFIG
    cash = float(
        analytics.get("cash")
        or STATE.get("cash")
        or CONFIG.get("account_size", 0)
    )

    equity = cash
    open_count = 0

    for p in positions:
        if p.get("status") == "CLOSED":
            continue
        open_count += 1

        key = p["option"]
        mark = latest.get(key, float_price(p.get("entry_price"), 1.0))
        qty = float(p.get("qty", 0) or 0)

        # options/credit spreads: mark * 100 * qty
        equity += qty * mark * 100.0

    # sync global STATE and peak/DD
    ts_now = _now_utc().isoformat()
    STATE["cash"] = cash
    STATE["equity"] = equity
    _update_peak(equity)

    analytics["equity"] = equity
    analytics["cash"] = cash
    analytics["open_positions"] = open_count
    analytics["updated_at"] = ts_now

    _save(CONFIG.get("analytics_file", "analytics.json"), analytics)

    # main equity curve file (compatible with old + new names)
    curve_path = CONFIG.get(
        "equity_curve_file",
        CONFIG.get("equity_file", "equity_curve.json"),
    )
    curve = _load(curve_path, [])
    curve.append(
        {
            "ts": ts_now,
            "equity": equity,
            "cash": cash,
        }
    )
    _save(curve_path, curve)

    # legacy helper (uses STATE)
    try:
        append_equity(ts_now)
    except Exception:
        pass

    return {
        "equity": equity,
        "cash": cash,
        "open_positions": open_count,
        # keep latest marks available if you want to feed check_and_close_positions
        "latest_marks": latest,
    }


def _should_close_long(
    pos: Dict[str, Any],
    now: datetime.datetime,
    cur: float,
) -> Tuple[bool, str]:
    ep = float(pos.get("entry_price") or 0.0)
    if ep <= 0 or cur is None:
        return False, ""
    change = (cur - ep) / ep
    tp = float(pos["exit_plan"].get("tp_pct", 0.40))
    sl = float(pos["exit_plan"].get("sl_pct", 0.25))
    opened_dt = datetime.datetime.fromisoformat(pos["opened_at"])
    age_h = (now - opened_dt).total_seconds() / 3600
    max_h = float(pos["exit_plan"].get("max_hours", 6))
    if change >= tp:
        return True, "TP"
    if change <= -sl:
        return True, "SL"
    if age_h >= max_h:
        return True, "TIME"
    return False, ""


def _should_close_spread(
    pos: Dict[str, Any],
    now: datetime.datetime,
    cur_debit: float,
) -> Tuple[bool, str]:
    credit = float(pos.get("entry_credit") or 0.0)
    tp_pct = float(CONFIG["vrp_take_profit_pct"])
    stop_mult = float(CONFIG["vrp_stop_loss_mult"])
    if cur_debit <= credit * (1.0 - tp_pct):
        return True, "TP"
    if cur_debit >= credit * stop_mult:
        return True, "SL"
    opened_dt = datetime.datetime.fromisoformat(pos["opened_at"])
    max_h = float(pos.get("exit_plan", {}).get("max_hours", 24 * 7))
    age_h = (now - opened_dt).total_seconds() / 3600
    if age_h >= max_h:
        return True, "TIME"
    return False, ""


def check_and_close_positions(latest: Dict[str, float]):
    positions = load_positions()
    still: List[Dict[str, Any]] = []
    for p in positions:
        if p.get("status") == "CLOSED":
            continue
        # if broker brackets are in charge, skip local closes
        if (
            (not CONFIG["sandbox"])
            and ORDER_ROUTE.startswith("tradier")
            and p.get("type") == "long_option"
        ):
            still.append(p)
            continue

        if p.get("type") == "credit_put_spread":
            cur_debit = latest.get(p["option"], p.get("entry_credit"))
            close, reason = _should_close_spread(
                p, _now_utc(), float(cur_debit or 0)
            )
            if not close:
                still.append(p)
                continue
            qty = int(p["qty"])
            exit_debit = float(cur_debit)
            STATE["cash"] -= exit_debit * 100 * qty
            pnl_abs = (float(p["entry_credit"]) - exit_debit) * 100 * qty
            pnl_pct = (
                (float(p["entry_credit"]) - exit_debit)
                / max(p["entry_credit"], 1e-6)
                * 100.0
            )
            closed = dict(p)
            closed.update(
                {
                    "status": "CLOSED",
                    "exit_debit": round(exit_debit, 2),
                    "exit_at": _now_utc().isoformat(),
                    "exit_reason": reason,
                    "pnl_abs": round(pnl_abs, 2),
                    "pnl_pct": round(pnl_pct, 2),
                }
            )
            append_pnl(closed)
            # DB close
            db_insert(
                "positions",
                {
                    "pos_id": p.get("pos_id"),
                    "opened_at": p.get("opened_at"),
                    "closed_at": _now_utc().isoformat(),
                    "status": "CLOSED",
                    "type": p.get("type"),
                    "ticker": p.get("ticker"),
                    "option": p.get("option"),
                    "qty": p.get("qty"),
                    "entry_price": p.get("entry_credit"),
                    "exit_price": exit_debit,
                    "pnl_abs": round(pnl_abs, 2),
                    "pnl_pct": round(pnl_pct, 2),
                    "exit_reason": reason,
                    "sleeve": "vrp",
                    "confidence": None,
                    "score": None,
                    "meta": json.dumps(p.get("meta") or {}),
                },
            )
            alert_exit(
                p.get("ticker"),
                p.get("option"),
                f"{reason} (local)",
                pnl_abs,
                pnl_pct,
            )
        else:
            cur = latest.get(p["option"], p.get("entry_price"))
            close, reason = _should_close_long(
                p, _now_utc(), float(cur or 0)
            )
            if not close:
                still.append(p)
                continue
            qty = int(p["qty"])
            exit_price = float(cur or p["entry_price"])
            STATE["cash"] += exit_price * 100 * qty
            pnl_abs = (exit_price - float(p["entry_price"])) * 100 * qty
            pnl_pct = (
                ((exit_price / float(p["entry_price"])) - 1.0) * 100.0
                if float(p["entry_price"]) > 0
                else 0.0
            )
            closed = dict(p)
            closed.update(
                {
                    "status": "CLOSED",
                    "exit_price": round(exit_price, 2),
                    "exit_at": _now_utc().isoformat(),
                    "exit_reason": reason,
                    "pnl_abs": round(pnl_abs, 2),
                    "pnl_pct": round(pnl_pct, 2),
                }
            )
            append_pnl(closed)
            alert_exit(
                p.get("ticker"),
                p.get("option"),
                f"{reason} (local)",
                pnl_abs,
                pnl_pct,
            )
            # DB close
            db_insert(
                "positions",
                {
                    "pos_id": p.get("pos_id"),
                    "opened_at": p.get("opened_at"),
                    "closed_at": _now_utc().isoformat(),
                    "status": "CLOSED",
                    "type": p.get("type"),
                    "ticker": p.get("ticker"),
                    "option": p.get("option"),
                    "qty": p.get("qty"),
                    "entry_price": p.get("entry_price"),
                    "exit_price": round(exit_price, 2),
                    "pnl_abs": round(pnl_abs, 2),
                    "pnl_pct": round(pnl_pct, 2),
                    "exit_reason": reason,
                    "sleeve": "event_long",
                    "confidence": p.get("confidence"),
                    "score": p.get("score"),
                    "meta": json.dumps(p.get("metadata") or {}),
                },
            )
    save_positions(still)


# =========================================================
# Long option EV / placement — fused
# =========================================================
def _long_option_ev_dollars(
    prob: float,
    tp: float = 0.40,
    sl: float = 0.25,
    premium: float = 1.00,
    hours: float = 3.0,
) -> float:
    gain = tp * premium * 100.0
    loss = sl * premium * 100.0
    theta_bps = float(CONFIG.get("theta_penalty_bps_per_hour", 15))
    theta_cost = (
        (theta_bps / 10_000.0) * premium * 100.0 * max(hours, 0.5)
    )
    return prob * gain - (1.0 - prob) * loss - theta_cost


def _place_long_option(
    event: Dict[str, Any],
    opt: Dict[str, Any],
    conf_pct: float,
    score: int,
    bullish: bool,
    expiry: str,
    ev_dollars: float,
    prob: float,
) -> Optional[Dict[str, Any]]:
    bid = float(opt.get("bid") or 0.0)
    ask = float(opt.get("ask") or 0.0)
    mark = float(opt.get("mark") or 0.0)
    prem = _price(opt)
    tp = 0.40
    sl = 0.25

    qty, sz = _size_long_contracts(prem, prob, tp, sl)
    if qty <= 0:
        return None

    # per-name exposure gate
    notional = prem * 100 * qty
    if not _per_name_exposure_ok(event["ticker"], notional):
        return None

    side = "BUY"
    limit = _pro_limit_price(side, bid, ask, mark)

    now_ts = _now_utc().isoformat()
    oid_local = place_order_local(
        event["ticker"],
        opt["symbol"],
        side,
        qty,
        limit,
        now_ts,
        {
            "sleeve": "event_long",
            "ev": round(ev_dollars, 2),
            "confidence": round(conf_pct, 2),
            "sizing": sz,
        },
    )

    broker_oid: Optional[str] = None
    if (not CONFIG["sandbox"]) and ORDER_ROUTE.startswith("tradier"):
        broker_oid, err = route_single_leg_option(
            event["ticker"], opt, qty, limit, open_trade=True
        )
        if err:
            _dbg("broker route error (falling back to sim)", error=err)
        else:
            # update JSON order with broker id + status
            orders = load_orders()
            for o in orders:
                if o["order_id"] == oid_local:
                    o["broker_order_id"] = broker_oid
                    o["status"] = "PENDING"
                    break
            save_orders(orders)
            # mirror status/broker id into DB row
            try:
                conn = db()
                c = conn.cursor()
                c.execute(
                    """
                    UPDATE orders
                    SET broker_order_id = ?, status = ?
                    WHERE order_id = ?
                    """,
                    (broker_oid, "PENDING", oid_local),
                )
                conn.commit()
                conn.close()
            except Exception:
                pass

    pos = {
        "pos_id": _guid("POS"),
        "type": "long_option",
        "ticker": event["ticker"],
        "option": opt["symbol"],
        "qty": qty,
        "entry_price": mark if mark > 0 else (ask if ask > 0 else limit),
        "opened_at": now_ts,
        "status": "OPEN",
        "exit_plan": {"tp_pct": tp, "sl_pct": sl, "max_hours": 6},
        "score": score,
        "confidence": conf_pct,
        "metadata": build_event_metadata(event, 0),
    }
    positions = load_positions()
    positions.append(pos)
    save_positions(positions)
    _TICKER_LAST_TRADE[event["ticker"]] = _now_utc()

    # DB position open
    db_insert(
        "positions",
        {
            "pos_id": pos["pos_id"],
            "opened_at": pos["opened_at"],
            "closed_at": None,
            "status": "OPEN",
            "type": "long_option",
            "ticker": event["ticker"],
            "option": opt["symbol"],
            "qty": qty,
            "entry_price": pos["entry_price"],
            "exit_price": None,
            "pnl_abs": None,
            "pnl_pct": None,
            "exit_reason": None,
            "sleeve": "event_long",
            "confidence": conf_pct,
            "score": score,
            "meta": json.dumps(pos["metadata"]),
        },
    )

    sizing_note = (
        f"Kelly f*={sz.get('kelly_f',0):.3f} | "
        f"RiskBudget=${sz.get('risk_budget',0):.0f} | "
        f"Risk/ct=${sz.get('risk_per_contract',0):.2f}"
    )
    alert_entry(
        event.get("ticker"),
        f"Long {'Call' if bullish else 'Put'}",
        opt.get("symbol"),
        prem,
        qty,
        conf_pct,
        ev_dollars,
        pos["exit_plan"],
        sizing_note=sizing_note,
    )

    if CONFIG["alerts"]["print_console_alerts"]:
        print(
            "====================================================\n"
            "⚡ Trade Entered\n"
            f"Symbol: {event.get('ticker')} | "
            f"{'Call' if bullish else 'Put'} {opt.get('strike','n/a')} "
            f"exp {expiry}\n"
            f"Option: {opt.get('symbol')} | Size: {pos['qty']} | "
            f"Confidence: {conf_pct:.1f}% (score {score})\n"
            f"Sizing: {sizing_note}\n"
            f"Exit: TP 40% / SL 25% / Max 6h | "
            f"Est premium ${prem:.2f} | EV ${ev_dollars:.2f}\n"
            "===================================================="
        )

    # detailed entry signal in trades.log (legacy style)
    _log_entry_signal(event, opt, pos, sz, expiry, conf_pct, ev_dollars)

    return pos


def handle_event_long_option(event: Dict[str, Any], batch_size: int):
    if count_trades_today(CONFIG["trades_log"]) >= CONFIG["max_trades_per_day"]:
        return
    age = _age_seconds(event.get("timestamp") or "")
    if age is not None and age > CONFIG["max_alert_age_seconds"]:
        return
    if not event.get("liquidity_flag", True):
        return

    # For now, use a neutral market dict; regime is handled separately
    market: Dict[str, Any] = {}

    score, _ = score_event(event, market)
    if score < CONFIG["min_score"]:
        return
    ...

    direction = _direction_or_none(event, market)
    if direction is None:
        return
    if not _can_trade_underlying(event["ticker"]):
        return

    expiry, chain = get_nearest_chain(
        event["ticker"],
        CONFIG.get("sandbox", False),
        TRADIER_BASE,
        TRADIER_TOKEN,
    )
    if not chain:
        return
    opt = _pick_by_delta(chain, bullish=direction)
    if not opt or not _passes_liq(opt):
        return

    prob, _lrs = compute_probability(event, market, opt)
    if CONFIG["require_prob_edge_vs_delta"] and prob <= abs(
        float(opt.get("delta") or 0.0)
    ):
        return

    blend_w = float(
        params_get("conf_blend_weight", CONFIG["conf_blend_weight"])
    )
    conf_pct = 100.0 * (blend_w * prob + (1.0 - blend_w) * (score / 5.0))
    min_conf = params_get("min_confidence_pct", CONFIG["min_confidence_pct"])
    if conf_pct < min_conf:
        return

    premium = _price(opt)
    ev_dollars = _long_option_ev_dollars(
        prob=prob, premium=premium, hours=3.0
    )
    min_ev = params_get("min_ev_dollars", CONFIG["min_ev_dollars"])
    if ev_dollars < min_ev:
        return

    _ = _place_long_option(
        event, opt, conf_pct, score, direction, expiry, ev_dollars, prob
    )


# =========================================================
# VRP sleeve — PRO
# =========================================================
def _nearest_puts_by_delta(
    chain: List[Dict[str, Any]],
    tgt_abs: float,
) -> List[Dict[str, Any]]:
    puts = [c for c in chain if str(c.get("option_type")).lower().startswith("p")]
    tgt = -abs(tgt_abs)
    for c in puts:
        try:
            c["_delta_diff"] = abs(float(c.get("delta") or 0.0) - tgt)
        except Exception:
            c["_delta_diff"] = 9.9
    puts.sort(key=lambda x: x["_delta_diff"])
    return puts


def _build_put_spread(
    short_put: Dict[str, Any],
    chain: List[Dict[str, Any]],
    wing_pct: float,
) -> Optional[Tuple[Dict[str, Any], Dict[str, Any], float, float]]:
    try:
        short_k = float(short_put.get("strike"))
    except Exception:
        return None
    tgt_long_k = short_k * (1.0 - float(wing_pct))
    puts = [c for c in chain if str(c.get("option_type")).lower().startswith("p")]
    best = None
    best_diff = 1e9
    for p in puts:
        try:
            k = float(p.get("strike"))
            if k < short_k:
                diff = abs(k - tgt_long_k)
                if diff < best_diff:
                    best, best_diff = p, diff
        except Exception:
            continue
    if not best:
        return None
    short_mid = _price(short_put)
    long_mid = _price(best)
    credit = max(0.01, round(short_mid - long_mid, 2))
    width = max(0.01, round(short_k - float(best.get("strike")), 2))
    return short_put, best, credit, width


def _size_vrp_qty(width: float, credit: float) -> Tuple[int, Dict[str, float]]:
    max_loss = max(0.01, (float(width) - float(credit)) * 100.0)
    sleeve = float(CONFIG.get("vrp_sleeve_risk_fraction", 0.5))
    risk_budget = (
        float(CONFIG["account_size"])
        * float(CONFIG["risk_target_daily"])
        * sleeve
    )
    qty = int(risk_budget // max_loss)
    qty = max(
        1 if CONFIG.get("training_mode") else 1,
        min(qty, int(CONFIG["max_contracts_per_trade"])),
    )
    return qty, {
        "risk_budget": round(risk_budget, 2),
        "max_loss_per": round(max_loss, 2),
    }


def _vrp_candidates() -> List[Dict[str, Any]]:
    if not CONFIG.get("vrp_enable", True):
        return []
    cands: List[Dict[str, Any]] = []
    for ul in CONFIG["vrp_underlyings"]:
        expiry, chain = get_nearest_chain(
            ul,
            CONFIG.get("sandbox", False),
            TRADIER_BASE,
            TRADIER_TOKEN,
        )
        puts = _nearest_puts_by_delta(chain, CONFIG["vrp_target_delta"])
        if not puts:
            continue
        short = puts[0]
        spread = _build_put_spread(short, chain, CONFIG["vrp_wing_pct"])
        if not spread:
            continue
        s_leg, l_leg, credit, width = spread
        if credit < CONFIG["vrp_min_credit"]:
            continue
        snap = get_market_snapshot()
        ivr = getattr(snap, "iv_rank", 30.0)
        if ivr < CONFIG["vrp_iv_rank_min"]:
            continue

        cands.append(
            {
                "ticker": ul,
                "expiry": expiry,
                "short_leg": s_leg,
                "long_leg": l_leg,
                "credit": credit,
                "width": width,
            }
        )
    return cands



def _place_vrp_trade(cand: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    s = cand["short_leg"]
    l = cand["long_leg"]
    ul = cand["ticker"]
    credit = float(cand["credit"])
    width = float(cand["width"])
    qty, sz = _size_vrp_qty(width, credit)

    # per-name exposure using max loss
    max_loss_ct = (width - credit) * 100.0
    if not _per_name_exposure_ok(ul, max_loss_ct * qty):
        return None

    # =========================
    # Live / Tradier path
    # =========================
    if (not CONFIG["sandbox"]) and ORDER_ROUTE.startswith("tradier"):
        broker_oid, err = route_multileg_credit_spread(
            ul, s, l, qty, credit
        )
        if err:
            _dbg("broker multileg error — falling back to sim", error=err)
        else:
            snap = get_market_snapshot(ul) or {}
            ivr = snap.get("iv_rank")

            pos = {
                "pos_id": _guid("POS"),
                "type": "credit_put_spread",
                "ticker": ul,
                "option": f"{s['symbol']}-{l['symbol']}",
                "short_leg": dict(s),
                "long_leg": dict(l),
                "qty": qty,
                "entry_credit": float(credit),
                "opened_at": _now_utc().isoformat(),
                "status": "OPEN",
                "exit_plan": {"max_hours": 24 * 7},
                "meta": {
                    "ivr": ivr,
                    "sizing": sz,
                },
            }

            # JSON persistence
            positions = load_positions()
            positions.append(pos)
            save_positions(positions)

            # DB persistence
            db_insert(
                "positions",
                {
                    "pos_id": pos["pos_id"],
                    "opened_at": pos["opened_at"],
                    "closed_at": None,
                    "status": "OPEN",
                    "type": "credit_put_spread",
                    "ticker": ul,
                    "option": pos["option"],
                    "qty": qty,
                    "entry_price": float(credit),
                    "exit_price": None,
                    "pnl_abs": None,
                    "pnl_pct": None,
                    "exit_reason": None,
                    "sleeve": "vrp",
                    "confidence": None,
                    "score": None,
                    "meta": json.dumps(pos["meta"]),
                },
            )

            # Orders JSON
            orders = load_orders()
            orders.append(
                {
                    "order_id": _guid("ORD"),
                    "broker_order_id": broker_oid,
                    "ts": _now_utc().isoformat(),
                    "ticker": ul,
                    "option": f"{s['symbol']}-{l['symbol']}",
                    "side": "SELL-SPREAD",
                    "qty": qty,
                    "limit": float(credit),
                    "status": "PENDING",
                    "meta": {"sleeve": "vrp", "sizing": sz},
                }
            )
            save_orders(orders)

            # Alert
            alert_info(
                "🧰 VRP Opened",
                [
                    f"{ul} short put spread",
                    f"Credit ${float(credit):.2f} | Width {width:.2f}",
                    f"Qty {qty} | MaxLoss/ct ${sz['max_loss_per']:.2f}",
                ],
            )
            return pos

    # =========================
    # Sim path
    # =========================
    sell_px = _pro_limit_price(
        "SELL",
        float(s.get("bid") or 0.0),
        float(s.get("ask") or 0.0),
        s.get("mark", 0.0),
    )
    buy_px = _pro_limit_price(
        "BUY",
        float(l.get("bid") or 0.0),
        float(l.get("ask") or 0.0),
        l.get("mark", 0.0),
    )
    net_credit = max(0.01, round(sell_px - buy_px, 2))

    # Simulated child orders
    _ = place_order_local(
        ul,
        s["symbol"],
        "SELL",
        qty,
        sell_px,
        _now_utc().isoformat(),
        {"sleeve": "vrp", "leg": "short", "sizing": sz},
    )
    _ = place_order_local(
        ul,
        l["symbol"],
        "BUY",
        qty,
        buy_px,
        _now_utc().isoformat(),
        {"sleeve": "vrp", "leg": "long", "sizing": sz},
    )

    snap = get_market_snapshot(ul) or {}
    ivr = snap.get("iv_rank")

    pos = {
        "pos_id": _guid("POS"),
        "type": "credit_put_spread",
        "ticker": ul,
        "option": f"{s['symbol']}-{l['symbol']}",
        "short_leg": dict(s),
        "long_leg": dict(l),
        "qty": qty,
        "entry_credit": net_credit,
        "opened_at": _now_utc().isoformat(),
        "status": "OPEN",
        "exit_plan": {"max_hours": 24 * 7},
        "meta": {
            "ivr": ivr,
            "sizing": sz,
        },
    }

    positions = load_positions()
    positions.append(pos)
    save_positions(positions)

    db_insert(
        "positions",
        {
            "pos_id": pos["pos_id"],
            "opened_at": pos["opened_at"],
            "closed_at": None,
            "status": "OPEN",
            "type": "credit_put_spread",
            "ticker": ul,
            "option": pos["option"],
            "qty": qty,
            "entry_price": net_credit,
            "exit_price": None,
            "pnl_abs": None,
            "pnl_pct": None,
            "exit_reason": None,
            "sleeve": "vrp",
            "confidence": None,
            "score": None,
            "meta": json.dumps(pos["meta"]),
        },
    )

    alert_info(
        "🧰 VRP Opened",
        [
            f"{ul} short put spread",
            f"Credit ${net_credit:.2f} | Width {width:.2f}",
            f"Qty {qty} | MaxLoss/ct ${sz['max_loss_per']:.2f}",
        ],
    )
    return pos


def run_vrp_once():
    for c in _vrp_candidates():
        _place_vrp_trade(c)


# =========================================================
# Intraday signals (EMPIRE) — optional
# =========================================================
def _signal(sym: str, side: str, reason: str, strength: int = 1) -> Dict[str, Any]:
    return {
        "symbol": sym,
        "side": side,
        "reason": reason,
        "strength": strength,
        "ts": _now_utc().isoformat(),
    }


def generate_signals_from_quotes(
    quotes: List[Dict[str, Any]]
) -> List[Dict[str, Any]]:
    sigs: List[Dict[str, Any]] = []
    for q in quotes:
        sym = q.get("symbol")
        last = float(q.get("last") or 0)
        opn = float(q.get("open") or 0)
        vol = int(q.get("volume") or 0)
        if not sym or not last or not opn:
            continue
        if vol < CONFIG["signal_min_volume"]:
            continue
        pct = (last - opn) / opn * 100
        if pct <= CONFIG["signal_dip_pct"]:
            sigs.append(
                _signal(
                    sym,
                    "BUY",
                    f"Dip {pct:.2f}% below open",
                    2,
                )
            )
        elif pct >= CONFIG["signal_pop_pct"]:
            sigs.append(
                _signal(
                    sym,
                    "SELL",
                    f"Pop {pct:.2f}% above open",
                    2,
                )
            )
    return sigs


def intraday_execute(signals: List[Dict[str, Any]]):
    # for now just log to DB as activity
    for s in signals:
        db_insert(
            "events",
            {
                "ts": s["ts"],
                "ticker": s["symbol"],
                "event_type": "intraday_signal",
                "direction": s["side"].lower(),
                "source": "intraday",
                "title": s["reason"],
                "prob": None,
                "score": s.get("strength", 1),
                "conf": None,
                "ev": None,
            },
        )


def fetch_intraday_quotes(symbols: List[str]) -> List[Dict[str, Any]]:
    if CONFIG["sandbox"]:
        quotes: List[Dict[str, Any]] = []
        base = time.time() % 60
        for s in symbols:
            last = (
                100
                + math.sin(base / 10.0) * 0.6
                + random.uniform(-0.25, 0.25)
            )
            quotes.append(
                {
                    "symbol": s,
                    "last": round(last, 2),
                    "open": 100.0,
                    "volume": random.randint(250_000, 1_000_000),
                }
            )
        return quotes
    return []


# ========================================================= 
# Crypto sleeve — Empire version (spot, ladders, learning)
# =========================================================
_CRYPTO_LAST: Dict[str, float] = {}
_CRYPTO_POS_TYPE = "crypto_spot"

def _crypto_get_price(symbol: str) -> Optional[float]:
    """
    Returns a last-trade price for 'BTC-USD' style products.
    - If crypto_training_mode=True → synthetic random walk (sandbox).
    - If crypto_training_mode=False → live Coinbase Advanced Trade ticker.
    """
    # Sandbox / synthetic prices
    if CONFIG.get("crypto_training_mode", True):
        prev = _CRYPTO_LAST.get(symbol, 100.0)
        shock = random.gauss(0.0003, 0.008)
        px = max(0.5, round(prev * (1 + shock), 2))
        _CRYPTO_LAST[symbol] = px
        return px

    px = public_crypto_price(symbol)
    if px:
        _CRYPTO_LAST[symbol] = px
        return px
    return None


def _crypto_fetch_candles(symbol: str, granularity_sec: int = 60, count: int = 100):
    """Fetch OHLCV candles from Coinbase Advanced Trade.
       Returns a list of dicts: [{ts, open, high, low, close, volume}, ...] or None.
    """
    rows = public_crypto_candles(symbol, granularity_sec=granularity_sec, count=count)
    if not rows:
        return None
    out = []
    for c in rows:
        out.append(
            {
                "ts": int(datetime.datetime.fromisoformat(c["ts"]).timestamp()) if c.get("ts") else None,
                "open": float_price(c.get("open")),
                "high": float_price(c.get("high")),
                "low": float_price(c.get("low")),
                "close": float_price(c.get("close")),
                "volume": float_price(c.get("volume")),
            }
        )
    return out


def _crypto_features(symbol: str) -> Optional[Dict[str, float]]:
    """
    Build feature vector for the signal engine.
    Uses two timeframes:
      - fast TF: intraday micro-structure
      - slow TF: broader trend / volatility
    """
    fast_sec = int(CONFIG.get("crypto_signal_tf_fast_sec", 60))
    slow_sec = int(CONFIG.get("crypto_signal_tf_slow_sec", 900))
    lookback = int(CONFIG.get("crypto_vol_lookback", 48))

    fast = _crypto_fetch_candles(symbol, granularity_sec=fast_sec, count=lookback)
    if not fast or len(fast) < 5:
        return None

    closes = [c["close"] for c in fast if c["close"] > 0]
    vols   = [c["volume"] for c in fast if c["volume"] > 0]
    if len(closes) < 5:
        return None

    last = closes[-1]
    first = closes[0]

    # basic trend from first close in window
    trend_pct = (last - first) / max(first, 1e-9) * 100.0

    # short vs long mean for momentum
    mid = len(closes) // 2
    mean_early = sum(closes[:mid]) / max(mid, 1)
    mean_late  = sum(closes[mid:]) / max(len(closes) - mid, 1)
    mom_pct = (mean_late - mean_early) / max(mean_early, 1e-9) * 100.0

    # realized volatility (std of log returns)
    rets = []
    for i in range(1, len(closes)):
        if closes[i-1] > 0 and closes[i] > 0:
            rets.append(math.log(closes[i] / closes[i-1]))
    vol = (sum((r**2 for r in rets)) / max(len(rets), 1)) ** 0.5 if rets else 0.0
    vol_annualized = vol * (365 * 24 * 60 * 60 / fast_sec) ** 0.5 if fast_sec > 0 else vol

    # volume vs average
    vol_last = vols[-1] if vols else 0.0
    vol_avg  = sum(vols) / max(len(vols), 1)
    vol_rel  = (vol_last / vol_avg) if vol_avg > 0 else 1.0

    # optional slow TF direction
    slow = _crypto_fetch_candles(symbol, granularity_sec=slow_sec, count=lookback//2)
    slow_trend_pct = 0.0
    if slow and len(slow) >= 3:
        s_cl = [c["close"] for c in slow if c["close"] > 0]
        if len(s_cl) >= 2:
            s_last = s_cl[-1]
            s_first = s_cl[0]
            slow_trend_pct = (s_last - s_first) / max(s_first, 1e-9) * 100.0

    return {
        "last_px": last,
        "trend_pct": trend_pct,
        "momentum_pct": mom_pct,
        "vol_ann": vol_annualized,
        "vol_rel": vol_rel,
        "slow_trend_pct": slow_trend_pct,
    }


def _crypto_signal(symbol: str) -> Optional[Dict[str, Any]]:
    """
    Returns a structured signal, or None:
      {"side": "BUY", "ladder": 0..N-1, "strength": 1..3, "features": {...}}

    High-level logic (for now, long-only):
      - Require downtrend over fast window below crypto_dip_pct.
      - Prefer when higher vol & volume.
      - Use depth of dip to decide ladder index.
    """
    feats = _crypto_features(symbol)
    if not feats:
        return None

    dip_thresh = float(CONFIG.get("crypto_dip_pct", -0.25))   # % from window start
    max_ladders = max(1, int(CONFIG.get("crypto_ladders", 3)))
    ladder_step = float(CONFIG.get("crypto_ladder_step_pct", 0.5))  # extra depth per ladder

    trend = feats["trend_pct"]
    slow_trend = feats["slow_trend_pct"]
    vol_rel = feats["vol_rel"]

    # only trade on fast down-move with higher volume
    if trend > dip_thresh:
        return None
    if vol_rel < 0.8:   # dead volume, skip
        return None
    if slow_trend < -10 and trend < 2 * dip_thresh:
        # huge macro downtrend + deep local dip → skip (catching falling knife)
        return None

    # how deep is the dip, relative to threshold?
    depth = abs(trend - dip_thresh)  # more negative trend -> larger depth
    ladder = int(depth // ladder_step)
    ladder = max(0, min(max_ladders - 1, ladder))

    # strength: combine vol_rel + |trend|
    strength = 1
    if abs(trend) >= abs(dip_thresh) * 2 and vol_rel >= 1.2:
        strength = 2
    if abs(trend) >= abs(dip_thresh) * 3 and vol_rel >= 1.5:
        strength = 3

    return {
        "side": "BUY",
        "ladder": ladder,
        "strength": strength,
        "features": feats,
    }


def _crypto_per_name_exposure_ok(symbol: str, add_usd: float) -> bool:
    cap = STATE["equity"] * float(CONFIG.get("crypto_per_name_exposure_pct", 0.15))
    # Sum existing open spot on that symbol by notional at entry
    curr = 0.0
    for p in load_positions():
        if p.get("status") == "OPEN" and p.get("type") == _CRYPTO_POS_TYPE and p.get("ticker") == symbol:
            curr += float(p.get("entry_price", 0.0)) * float(p.get("qty", 0.0))
    return (curr + add_usd) <= cap


def _crypto_open(symbol: str, usd_notional: float,
                 ladder: int = 0,
                 strength: int = 1,
                 features: Optional[Dict[str, float]] = None) -> Optional[Dict[str, Any]]:
    """
    Open a spot leg.
    - usd_notional is the *target* USD risk for this leg.
    - ladder index + strength go into metadata for later learning.
    """
    price = _crypto_get_price(symbol)
    if not price:
        return None

    # clamp to training min/max
    usd_notional = min(
        max(usd_notional, float(CONFIG.get("crypto_min_notional", 10.0))),
        float(CONFIG.get("crypto_max_notional", 50.0)),
    )

    if not _crypto_per_name_exposure_ok(symbol, usd_notional):
        _dbg("crypto_exposure_block", sym=symbol, add=usd_notional)
        return None

    qty = round(usd_notional / price, 8)
    if qty <= 0:
        return None

    ts = _now_utc().isoformat()
    oid = _guid("ORD")

    # Local sim order and fill
    place_order_local(symbol, symbol, "BUY", 1, price, ts,
                      {"sleeve": "crypto", "qty_asset": qty, "ladder": ladder, "strength": strength})

    fills = load_fills()
    fills.append({"order_id": oid, "ts": ts, "option": symbol, "side": "BUY", "qty": 1, "price": price})
    save_fills(fills)
    db_insert("fills", {"ts": ts, "order_id": oid, "option_symbol": symbol,
                        "side": "BUY", "qty": 1, "price": price})

    # Cash handling (treat like buying an asset)
    STATE["cash"] -= usd_notional

    meta = {
        "route": CONFIG.get("crypto_route", "coinbase"),
        "ladder": ladder,
        "strength": strength,
        "features": features or {},
    }

    pos = {
        "pos_id": _guid("POS"),
        "type": _CRYPTO_POS_TYPE,
        "ticker": symbol,
        "option": symbol,  # reuse column for simplicity
        "qty": qty,        # asset amount
        "entry_price": price,
        "opened_at": ts,
        "status": "OPEN",
        "exit_plan": {
            "tp_pct": float(CONFIG.get("crypto_tp_pct", 0.015)),
            "sl_pct": float(CONFIG.get("crypto_sl_pct", 0.010)),
            "max_hours": int(CONFIG.get("crypto_max_hours", 24)),
        },
        "score": strength,
        "confidence": None,
        "metadata": meta,
    }
    positions = load_positions()
    positions.append(pos)
    save_positions(positions)

    db_insert("positions", {
        "pos_id": pos["pos_id"], "opened_at": ts, "closed_at": None, "status": "OPEN",
        "type": _CRYPTO_POS_TYPE, "ticker": symbol, "option": symbol, "qty": qty,
        "entry_price": price, "exit_price": None, "pnl_abs": None, "pnl_pct": None,
        "exit_reason": None, "sleeve": "crypto", "confidence": None, "score": strength,
        "meta": json.dumps(meta),
    })

    alert_info(
        "🟢 Crypto Spot Bought",
        [
            f"{symbol} ~ ${price:,.2f}",
            f"Size ≈ ${usd_notional:,.2f} ({qty} units)",
            f"Ladder {ladder+1}/{int(CONFIG.get('crypto_ladders',3))}  | strength={strength}",
        ],
    )
    return pos


def _crypto_should_close(pos: Dict[str, Any], now: datetime.datetime, last_px: float) -> Tuple[bool, str]:
    ep = float(pos.get("entry_price") or 0.0)
    if ep <= 0 or not last_px:
        return False, ""
    change = (last_px - ep) / ep
    plan = pos.get("exit_plan", {})
    tp = float(plan.get("tp_pct", 0.015))
    sl = float(plan.get("sl_pct", 0.010))
    opened = datetime.datetime.fromisoformat(pos.get("opened_at"))
    age_h = (now - opened).total_seconds() / 3600.0
    max_h = float(plan.get("max_hours", 24))

    if change >= tp:
        return True, "TP"
    if change <= -sl:
        return True, "SL"
    if age_h >= max_h:
        return True, "TIME"
    return False, ""


def _crypto_mark_and_manage():
    """
    Mark open crypto positions and manage exits.
    We do NOT overwrite STATE['equity'] here; mark_positions_and_equity()
    remains the canonical snapshot for equity/cash.
    """
    latest: Dict[str, float] = {}
    positions_all = load_positions()
    for p in positions_all:
        if p.get("status") != "OPEN" or p.get("type") != _CRYPTO_POS_TYPE:
            continue
        sym = p["ticker"]
        px = _crypto_get_price(sym)
        if not px:
            continue
        latest[sym] = px

    # exits
    positions = positions_all
    still: List[Dict[str, Any]] = []
    for p in positions:
        if p.get("status") != "OPEN" or p.get("type") != _CRYPTO_POS_TYPE:
            still.append(p)
            continue
        sym = p["ticker"]
        last_px = latest.get(sym)
        close, reason = _crypto_should_close(p, _now_utc(), last_px)
        if not close:
            still.append(p)
            continue

        qty_asset = float(p.get("qty", 0.0))
        exit_val = qty_asset * (last_px or p.get("entry_price", 0.0))
        entry_val = qty_asset * float(p.get("entry_price", 0.0))
        pnl_abs = exit_val - entry_val
        pnl_pct = (pnl_abs / max(entry_val, 1e-6)) * 100.0

        # credit cash
        STATE["cash"] += exit_val

        closed = dict(p)
        closed.update({
            "status": "CLOSED",
            "exit_price": round(last_px or p.get("entry_price"), 2),
            "exit_at": _now_utc().isoformat(),
            "exit_reason": reason,
            "pnl_abs": round(pnl_abs, 2),
            "pnl_pct": round(pnl_pct, 2),
        })
        append_pnl(closed)
        db_insert("positions", {
            "pos_id": p.get("pos_id"),
            "opened_at": p.get("opened_at"),
            "closed_at": _now_utc().isoformat(),
            "status": "CLOSED",
            "type": _CRYPTO_POS_TYPE,
            "ticker": sym,
            "option": sym,
            "qty": p.get("qty"),
            "entry_price": p.get("entry_price"),
            "exit_price": round(last_px or p.get("entry_price"), 2),
            "pnl_abs": round(pnl_abs, 2),
            "pnl_pct": round(pnl_pct, 2),
            "exit_reason": reason,
            "sleeve": "crypto",
            "confidence": None,
            "score": p.get("score"),
            "meta": json.dumps(p.get("metadata") or {}),
        })
        alert_exit(sym, sym, f"{reason} (crypto)", pnl_abs, pnl_pct)

    save_positions(still)


def crypto_learning_update():
    """
    Tiny learning agent for crypto:
      - looks at last N days of CLOSED crypto trades
      - if average PnL is negative → make dip filter stricter (deeper dips)
      - if average PnL very positive → can relax dip filter a bit
    """
    if not CONFIG.get("crypto_learning_enable", True):
        return

    lookback_days = int(CONFIG.get("crypto_learning_lookback_days", 30))
    try:
        conn = db()
        c = conn.cursor()
        cutoff = (datetime.datetime.utcnow() - datetime.timedelta(days=lookback_days)).isoformat()
        c.execute("""
            SELECT pnl_abs, meta
            FROM positions
            WHERE type=? AND status='CLOSED' AND closed_at>=?
        """, (_CRYPTO_POS_TYPE, cutoff))
        rows = c.fetchall()
        conn.close()
    except Exception as e:
        _dbg("crypto_learning_db_err", err=e)
        return

    if not rows:
        return

    pnl_vals = []
    for r in rows:
        try:
            pnl_vals.append(float(r["pnl_abs"] or 0.0))
        except Exception:
            continue

    if not pnl_vals:
        return

    avg_pnl = sum(pnl_vals) / len(pnl_vals)
    # simple rule: if losing on average, require deeper dips.
    dip = float(CONFIG.get("crypto_dip_pct", -0.25))
    tp  = float(CONFIG.get("crypto_tp_pct", 0.015))
    sl  = float(CONFIG.get("crypto_sl_pct", 0.010))

    changed = False
    if avg_pnl < 0:
        dip_new = dip - 0.10   # require an extra 0.10% dip
        sl_new  = min(sl * 1.2, 0.05)   # protect a bit more
        CONFIG["crypto_dip_pct"] = dip_new
        CONFIG["crypto_sl_pct"] = sl_new
        changed = True
    elif avg_pnl > 0 and avg_pnl > abs(tp * 100):  # doing quite well
        dip_new = dip + 0.05   # willing to buy slightly shallower dips
        CONFIG["crypto_dip_pct"] = dip_new
        changed = True

    if changed:
        _dbg("crypto_learning_tuned",
             avg_pnl=round(avg_pnl, 2),
             dip_pct=CONFIG["crypto_dip_pct"],
             tp_pct=CONFIG["crypto_tp_pct"],
             sl_pct=CONFIG["crypto_sl_pct"])


def run_crypto_once():
    """
    Crypto main tick:
      - respects max open positions
      - generates signals with ladders
      - allocates from daily risk bucket
      - marks & manages exits
      - calls crypto_learning_update() periodically via housekeeping
    """
    if not CONFIG.get("crypto_enable", False):
        return

    # respect per-sleeve max positions
    open_crypto = [p for p in load_positions()
                   if p.get("status") == "OPEN" and p.get("type") == _CRYPTO_POS_TYPE]
    if len(open_crypto) >= int(CONFIG.get("crypto_max_positions", 2)):
        _dbg("crypto_max_open_reached", open=len(open_crypto))
        _crypto_mark_and_manage()
        return

    # allocate per ladder from daily risk bucket
    daily_risk = float(CONFIG.get("account_size", 100000.0)) * float(CONFIG.get("risk_target_daily", 0.01))
    crypto_frac = float(CONFIG.get("crypto_daily_risk_frac", 0.40))
    total_crypto_risk = daily_risk * crypto_frac
    ladders_total = max(1, int(CONFIG.get("crypto_ladders", 3)))
    risk_per_ladder = total_crypto_risk / ladders_total

    for sym in CONFIG.get("crypto_symbols", []):
        sig = _crypto_signal(sym)
        if not sig or sig.get("side") != "BUY":
            continue

        ladder = int(sig.get("ladder", 0))
        strength = int(sig.get("strength", 1))
        feats = sig.get("features") or {}

        # allow later ladders to size slightly larger
        size_boost = 1.0 + 0.2 * ladder
        usd = risk_per_ladder * size_boost

        _crypto_open(sym, usd, ladder=ladder, strength=strength, features=feats)

    _crypto_mark_and_manage()
    crypto_learning_update()


# =========================================================
# Learning agent (EMPIRE) — runs on DB PnL
# =========================================================
def learning_update_params() -> None:
    """
    Tiny learning agent for the long-option sleeve.

    Looks at recent CLOSED positions and:
      - pushes min_confidence_pct up if low-confidence bins are losing
      - relaxes it if high-confidence bins are doing well
      - nudges min_ev_dollars based on high-confidence PnL
    """
    conn = db()
    c = conn.cursor()
    cutoff = (datetime.datetime.utcnow() - datetime.timedelta(days=25)).isoformat()
    c.execute(
        """
        SELECT confidence, pnl_abs
        FROM positions
        WHERE status = 'CLOSED'
          AND closed_at >= ?
          AND confidence IS NOT NULL
        """,
        (cutoff,),
    )
    rows = c.fetchall()
    conn.close()

    if not rows:
        return

    # Confidence buckets in percent
    bins = [(0, 50), (50, 60), (60, 70), (70, 80), (80, 101)]
    perf = []

    for lo, hi in bins:
        n = 0
        hits = 0
        pnl_sum = 0.0
        for r in rows:
            conf = float(r["confidence"] or 0.0)
            pnl_abs = float(r["pnl_abs"] or 0.0)
            if lo <= conf < hi:
                n += 1
                pnl_sum += pnl_abs
                if pnl_abs > 0:
                    hits += 1
        if n == 0:
            continue
        perf.append(
            {
                "bin": (lo, hi),
                "n": n,
                "wr": hits / n,
                "avg_pnl": pnl_sum / n,
            }
        )

    if not perf:
        return

    # Current knobs
    min_conf = params_get("min_confidence_pct", CONFIG["min_confidence_pct"])
    min_ev = params_get("min_ev_dollars", CONFIG["min_ev_dollars"])

    low_bins = [p for p in perf if p["bin"][0] < 60]
    high_bins = [p for p in perf if p["bin"][0] >= 60]

    low_bad = any(p["avg_pnl"] < 0 for p in low_bins)
    high_good = any(p["avg_pnl"] > 0 for p in high_bins)

    # If low-confidence stuff is losing and high-confidence isn't clearly good → tighten
    if low_bad and not high_good:
        min_conf = min(90.0, min_conf + 2.5)
    # If high-confidence stuff is good and low-confidence isn't obviously bad → loosen a bit
    elif high_good and not low_bad:
        min_conf = max(50.0, min_conf - 2.5)

    # Look specifically at high-confidence bins with enough samples for EV tuning
    hi_sig = [p for p in high_bins if p["n"] >= 5]
    if hi_sig:
        avg_hi = sum(p["avg_pnl"] for p in hi_sig) / len(hi_sig)
        if avg_hi < 0:
            # even high-confidence is losing → relax EV gate
            min_ev = max(0.0, min_ev - 5.0)
        elif avg_hi > 20:
            # high-confidence is printing → demand more EV
            min_ev = min_ev + 5.0

    params_set("min_confidence_pct", float(min_conf))
    params_set("min_ev_dollars", float(min_ev))

# =========================================================
# Analytics / Dashboard — PRO
# =========================================================
def run_analytics():
    pnl=_load(CONFIG["pnl_file"],[])
    if not pnl:
        _save(CONFIG["analytics_file"], {"equity":round(STATE["equity"],2),"cash":round(STATE["cash"],2),"win_rate":0.0,"expectancy":0.0,"drawdown_pct": round(_dd_pct(STATE['equity'])*100,2)})
        return
    wins=[x for x in pnl if (x.get("pnl_abs") or 0)>0]
    losses=[x for x in pnl if (x.get("pnl_abs") or 0)<=0]
    wr = len(wins)/len(pnl) if pnl else 0.0
    avg_win = sum(x["pnl_abs"] for x in wins)/len(wins) if wins else 0.0
    avg_loss = abs(sum(x["pnl_abs"] for x in losses)/len(losses)) if losses else 0.0
    expectancy = (wr*avg_win) - ((1-wr)*avg_loss)
    out={"win_rate":round(wr*100,2),"avg_win":round(avg_win,2),"avg_loss":round(avg_loss,2),
         "expectancy":round(expectancy,2),"equity":round(STATE["equity"],2),
         "cash":round(STATE["cash"],2),"peak_equity":round(_PEAK['val'],2),
         "drawdown_pct": round(_dd_pct(STATE['equity'])*100,2)}
    _save(CONFIG["analytics_file"], out)

def _html_escape(s: str) -> str:
    return str(s).replace("&","&amp;").replace("<","&lt;").replace(">","&gt;")

def dbg(msg, **ctx):
    return _dbg(msg, **ctx)

# -------- HTML + CSS (no JS, safe f-string) ----------
def render_dashboard_html(path: str = "dashboard.html", auto_refresh_sec: int = 10):
    # update state & analytics first
    latest_summary = mark_positions_and_equity()
    latest_marks = {}
    if isinstance(latest_summary, dict):
        latest_marks = latest_summary.get("latest_marks", {})
    run_analytics()

    a   = _load(CONFIG["analytics_file"], {})
    pos = [p for p in load_positions() if p.get("status") != "CLOSED"]
    pnl_all = _load(CONFIG["pnl_file"], [])
    pnl = list(reversed(pnl_all))[:25]   # show last 25
    br  = load_brackets()
    now = _now_utc().strftime("%Y-%m-%d %H:%M:%S UTC")

    # --- summary stats ---


    total_trades  = len(pnl_all)
    open_count    = len(pos)
    closed_recent = len(pnl)

    wins   = [x for x in pnl_all if (x.get("pnl_abs") or 0) > 0]
    losses = [x for x in pnl_all if (x.get("pnl_abs") or 0) <= 0]
    biggest_win  = max([w.get("pnl_abs", 0) for w in wins], default=0.0)
    biggest_loss = min([l.get("pnl_abs", 0) for l in losses], default=0.0)

    # ------------ helpers for table rows -------------
    def row(cells, cls: str = ""):
        class_attr = f" class='{cls}'" if cls else ""
        return "<tr" + class_attr + ">" + "".join(
            f"<td>{_html_escape(c)}</td>" for c in cells
        ) + "</tr>"

    # Open positions
    open_rows_list = []
    for p in pos:
        if p.get("type") == "long_option":
            entry = f"${p.get('entry_price', 0):.2f}"
        elif p.get("type") == _CRYPTO_POS_TYPE:
            entry = f"spot @ ${p.get('entry_price', 0):.2f}"
        else:
            entry = f"credit ${p.get('entry_credit', 0):.2f}"

        plan = p.get("exit_plan", {}) or {}
        tp = int(plan.get("tp_pct", 0) * 100) if isinstance(plan.get("tp_pct", 0), (int, float)) else 0
        sl = int(plan.get("sl_pct", 0) * 100) if isinstance(plan.get("sl_pct", 0), (int, float)) else 0
        h  = int(plan.get("max_hours", 0))

        plan_str = f"TP {tp}% / SL {sl}% / {h}h"
        open_rows_list.append(
            row([
                p.get("ticker", ""),
                p.get("option", ""),
                str(p.get("qty", 0)),
                entry,
                p.get("opened_at", ""),
                p.get("type", ""),
                plan_str,
            ])
        )
    open_rows_html = "".join(open_rows_list) or "<tr><td colspan='7' class='small'>None</td></tr>"

    # Active brackets
    br_rows_list = []
    for b in br:
        if b.get("status") in ("LIVE", "PENDING"):
            br_rows_list.append(
                row([
                    b.get("ticker", ""),
                    b.get("option", ""),
                    b.get("target_order_id", ""),
                    b.get("stop_order_id", ""),
                    b.get("status", ""),
                    b.get("created_at", ""),
                ])
            )
    br_rows_html = "".join(br_rows_list) or "<tr><td colspan='6' class='small'>None</td></tr>"

    # Recent closed PnL
    closed_rows_list = []
    for c in pnl:
        pnl_abs = float(c.get("pnl_abs", 0) or 0.0)
        cls = "pnl-pos" if pnl_abs > 0 else "pnl-neg" if pnl_abs < 0 else ""
        closed_rows_list.append(
            row([
                c.get("ticker", ""),
                c.get("option", ""),
                c.get("exit_reason", ""),
                f"{pnl_abs:.2f}",
                f"{float(c.get('pnl_pct', 0) or 0):.2f}%",
                c.get("exit_at", ""),
            ], cls=cls)
        )
    closed_rows_html = "".join(closed_rows_list) or "<tr><td colspan='6' class='small'>None</td></tr>"

    # ---- Latest market events for dashboard ----
    news_rows = []
    try:
        conn = sqlite3.connect(CONFIG["db_path"])
        cur  = conn.cursor()
        cur.execute("""
            SELECT ts, ticker, title, source
            FROM events
            ORDER BY ts DESC
            LIMIT 20
        """)
        for ts, ticker, title, source in cur.fetchall():
            label = f"[{source}] {ticker or ''}".strip()
            news_rows.append(
                f"<tr>"
                f"<td>{_html_escape(ts)}</td>"
                f"<td>{_html_escape(label)}</td>"
                f"<td>{_html_escape(title)}</td>"
                f"</tr>"
            )
        conn.close()
    except Exception as e:
        news_rows.append(
            f"<tr><td colspan='3' class='small'>news error: {e}</td></tr>"
        )

    news_html = "".join(news_rows) or "<tr><td colspan='3' class='small'>No recent events</td></tr>"

    # -------- HTML + CSS (no JS, safe f-string) ----------
    html = f"""<!doctype html>
<html>
<head>
  <meta charset="utf-8">
  <meta http-equiv="refresh" content="{auto_refresh_sec}">
  <title>Ultimate Options Bot Dashboard</title>
  <style>
    body{{font-family:system-ui,Segoe UI,Arial,sans-serif;margin:24px;background:#05070b;color:#e6edf3}}
    h1,h2{{margin:0 0 12px 0}}
    .card{{background:#0f1318;border:1px solid #1f2630;border-radius:10px;padding:16px;margin:12px 0;box-shadow:0 10px 30px rgba(0,0,0,0.35)}}
    table{{width:100%;border-collapse:collapse}}
    th,td{{padding:8px 6px;border-bottom:1px solid #1f2630;font-size:13px}}
    th{{text-align:left;color:#8fb3ff;font-size:12px;letter-spacing:0.03em;text-transform:uppercase}}
    .kpi{{display:flex;gap:12px;flex-wrap:wrap;margin-top:12px}}
    .kpi .box{{flex:1;min-width:180px;background:#0f1318;border:1px solid #1f2630;border-radius:10px;padding:12px;display:flex;flex-direction:column;gap:4px}}
    .small{{color:#9aa7b2;font-size:12px}}
    .footer{{margin-top:16px;color:#9aa7b2;font-size:11px}}
    .badge{{display:inline-block;padding:2px 8px;border-radius:999px;font-size:11px;background:#111827;color:#9aa7b2;border:1px solid #1f2937}}
    .pill{{padding:2px 10px;border-radius:999px;font-size:11px}}
    .pill-live{{background:#16a34a33;color:#4ade80;border:1px solid #16a34a;}}
    .pill-sim{{background:#0369a133;color:#7dd3fc;border:1px solid #0369a1;}}
    .pnl-pos td:nth-child(4), .pnl-pos td:nth-child(5){{color:#22c55e;font-weight:600}}
    .pnl-neg td:nth-child(4), .pnl-neg td:nth-child(5){{color:#f97373;font-weight:600}}
    .header-row{{display:flex;justify-content:space-between;align-items:flex-end;gap:12px;margin-bottom:8px}}
    .header-right{{text-align:right}}
    .btn-refresh{{background:#111827;border:1px solid #1f2937;color:#e5e7eb;border-radius:999px;padding:6px 12px;font-size:12px;cursor:pointer}}
    .btn-refresh:hover{{background:#1f2937}}
  </style>
</head>
<body>
  <div class="header-row">
    <div>
      <h1>Ultimate PRO×EMPIRE Bot</h1>
      <div class="small">Updated {now}</div>
    </div>
    <div class="header-right">
      <span class="pill {'pill-live' if not CONFIG.get('sandbox') else 'pill-sim'}">
        {'LIVE/PAPER ROUTE' if not CONFIG.get('sandbox') else 'SANDBOX MODE'}
      </span>
      <span class="badge" style="margin-left:8px;">Route: {ORDER_ROUTE}</span>
      <button class="btn-refresh" onclick="location.reload()">Refresh</button>
    </div>
  </div>

  <div class="kpi">
    <div class="box"><div class="small">Equity</div><div style="font-size:22px">${a.get('equity',0):,.2f}</div></div>
    <div class="box"><div class="small">Cash</div><div style="font-size:22px">${a.get('cash',0):,.2f}</div></div>
    <div class="box"><div class="small">Win Rate</div><div style="font-size:22px">{a.get('win_rate',0):.2f}%</div></div>
    <div class="box"><div class="small">Expectancy / Trade</div><div style="font-size:22px">${a.get('expectancy',0):,.2f}</div></div>
    <div class="box"><div class="small">Drawdown</div><div style="font-size:22px">{a.get('drawdown_pct',0):.2f}%</div></div>
  </div>

  <div class="kpi">
    <div class="box"><div class="small">Total Trades</div><div style="font-size:18px">{total_trades}</div></div>
    <div class="box"><div class="small">Open Positions</div><div style="font-size:18px">{open_count}</div></div>
    <div class="box"><div class="small">Recent Closed Shown</div><div style="font-size:18px">{closed_recent}</div></div>
    <div class="box"><div class="small">Biggest Win</div><div style="font-size:18px">${biggest_win:,.2f}</div></div>
    <div class="box"><div class="small">Biggest Loss</div><div style="font-size:18px">${biggest_loss:,.2f}</div></div>
  </div>

  <div class="card">
    <div class="header-row">
      <h2>Open Positions</h2>
      <div class="small">Actively managed by exit plans</div>
    </div>
    <table>
      <thead><tr><th>Ticker</th><th>Option</th><th>Qty</th><th>Entry</th><th>Opened</th><th>Type</th><th>Exit Plan</th></tr></thead>
      <tbody>{open_rows_html}</tbody>
    </table>
  </div>

  <div class="card">
    <div class="header-row">
      <h2>Active Brackets</h2>
      <div class="small">Broker-native OCO brackets (if enabled)</div>
    </div>
    <table>
      <thead><tr><th>Ticker</th><th>Option</th><th>Target OID</th><th>Stop OID</th><th>Status</th><th>Created</th></tr></thead>
      <tbody>{br_rows_html}</tbody>
    </table>
  </div>

  <div class="card">
    <div class="header-row">
      <h2>Recent Closed Trades</h2>
      <div class="small">Last {closed_recent} closes (green = gain, red = loss)</div>
    </div>
    <table>
      <thead><tr><th>Ticker</th><th>Option</th><th>Exit Reason</th><th>PNL ($)</th><th>PNL (%)</th><th>Exited</th></tr></thead>
      <tbody>{closed_rows_html}</tbody>
    </table>
  </div>

  <div class="card">
    <div class="header-row">
      <h2>News / Events</h2>
      <div class="small">Latest headlines driving the tape</div>
    </div>
    <table>
      <thead>
        <tr>
          <th>Time</th>
          <th>Source / Ticker</th>
          <th>Headline</th>
        </tr>
      </thead>
      <tbody>{news_html}</tbody>
    </table>
  </div>

  <div class="footer small">For education only — not financial advice. Options involve significant risk.</div>
</body>
</html>"""

    # ---- PRESERVE GUARD: don't keep nuking your custom dash ----
    if CONFIG.get("dashboard_preserve", False) and os.path.exists(path):
        print(f"[dash] preserve=True — not overwriting existing {path}")
        return

    with open(path, "w", encoding="utf-8") as f:
        f.write(html)
    print(f"Wrote dashboard → {path}")

# =========================================================
# Housekeeping / main loop
# =========================================================
def _housekeeping_tick():
    latest_summary = mark_positions_and_equity()
    marks = latest_summary.get("latest_marks", latest_summary) if isinstance(latest_summary, dict) else latest_summary
    check_and_close_positions(marks or {})
    run_analytics()
    # hourly-ish learning (fast version here)
    learning_update_params()
    try:
        sync_broker_account_data()
    except Exception as e:
        _safe_log("housekeeping", f"sync_broker_account_data failed: {e}", level="ERROR")

def run_oco_maintenance():
    sync_broker_orders_into_local()
    _create_broker_bracket_if_needed()
    _manage_broker_brackets()

def _in_macro_blackout() -> bool:
    blk = CONFIG.get("macro_blackouts") or _load(CONFIG["macro_blackout_file"], [])
    now_dt = _now_utc()
    for w in blk:
        try:
            s = datetime.datetime.fromisoformat(w["start"].replace("Z","+00:00"))
            e = datetime.datetime.fromisoformat(w["end"].replace("Z","+00:00"))
            if s <= now_dt <= e:
                return True
        except Exception:
            continue
    return False
# =========================================================
# Helper: safe training logger for signals (optional)
# =========================================================
def _log_training_signal_safe(
    *,
    ts,
    ticker: str,
    direction: str,
    source: str,
    title: str,
    prob,
    score,
    conf,
    ev_dollars,
    features: Dict[str, Any],
) -> None:
    """
    Call log_signal_event(...) if it exists, but never crash the bot if it doesn't.
    """
    fn = globals().get("log_signal_event")
    if not callable(fn):
        return
    try:
        fn(
            ts=ts,
            ticker=ticker,
            direction=direction,
            source=source,
            title=title,
            prob=prob,
            score=score,
            conf=conf,
            ev_dollars=ev_dollars,
            features=features,
        )
    except Exception as e:
        # training logs should NEVER kill the loop
        try:
            _safe_log("train_log", f"log_signal_event failed: {e}", level="ERROR")
        except Exception:
            pass


def _mode_label(vrp_only: bool) -> str:
    return "VRP_ONLY" if vrp_only else "FULL"


# =========================================================
# Main orchestrator loop
# =========================================================
def run_loop(vrp_only: bool = False) -> None:
    """
    Main loop:
    - Regime + smart position management
    - Risk gates (DD, daily loss, session hours)
    - Intraday sleeve (if enabled and not vrp_only)
    - Event-driven long-options sleeve (if not vrp_only)
    - VRP sleeve on its cadence (subject to macro blackout)
    - Crypto sleeve 24/7
    - Heartbeat + analytics + dashboard refresh
    """
    tick = 0
    mode = _mode_label(vrp_only)
    _dbg(f"Starting main run_loop in mode={mode}")

    while True:
        tick += 1
        try:
            now = _now_utc()

            # === Regime + smart position management once per tick ============
            if CONFIG.get("regime_enable", True):
                try:
                    update_regime()
                except Exception as e:
                    _safe_log("regime", f"update_regime failed: {e}", level="ERROR")

            if CONFIG.get("pm_intel_enable", True):
                try:
                    review_open_positions_with_intel()
                except Exception as e:
                    _safe_log("pm", f"review_open_positions_with_intel failed: {e}", level="ERROR")
            # =================================================================

            # Housekeeping + OCO maintenance run regardless of risk state
            try:
                _housekeeping_tick()
            except Exception as e:
                _safe_log("housekeeping", f"_housekeeping_tick failed: {e}", level="ERROR")

            try:
                run_oco_maintenance()
            except Exception as e:
                _safe_log("oco", f"run_oco_maintenance failed: {e}", level="ERROR")

            # -------------------------------------------------------------
            # Non-crypto trading: respect risk gates + market hours
            # -------------------------------------------------------------
            can_trade_eq = True
            try:
                if not _dd_ok_to_trade():
                    can_trade_eq = False
                    _dbg("Max drawdown circuit breaker engaged — pausing non-crypto trading.")
                    alert_halt("Max drawdown threshold")
                elif _daily_loss_limit_breached():
                    can_trade_eq = False
                    _dbg("Daily loss limit reached — pausing non-crypto trading.")
                    alert_halt("Daily loss limit")
                elif not _is_market_hours():
                    can_trade_eq = False
                    _dbg("Outside market hours — housekeeping + crypto only.")
            except Exception as e:
                _safe_log("risk", f"risk gate evaluation failed: {e}", level="ERROR")
                # fail-safe: if risk checks break, don't trade eq sleeve
                can_trade_eq = False

            if can_trade_eq:
                # ================== Intraday sleeve ======================
                if (not vrp_only) and CONFIG.get("enable_intraday_signal_sleeve", True):
                    try:
                        stream_syms = CONFIG.get("stream_symbols", [])
                        if stream_syms:
                            quotes = fetch_intraday_quotes(stream_syms)
                            sigs = generate_signals_from_quotes(quotes)
                            if sigs:
                                # Optional training logs (if log_signal_event exists)
                                for sig in sigs:
                                    try:
                                        _log_training_signal_safe(
                                            ts=now,
                                            ticker=sig.get("ticker", ""),
                                            direction=sig.get("direction", ""),
                                            source="intraday",
                                            title=sig.get("reason", "intraday_signal"),
                                            prob=sig.get("prob"),
                                            score=sig.get("score"),
                                            conf=sig.get("conf"),
                                            ev_dollars=sig.get("ev_dollars"),
                                            features={
                                                "mode": mode,
                                                "tick": tick,
                                                "sleeve": "intraday",
                                            },
                                        )
                                    except Exception:
                                        # never block trading on training logs
                                        pass
                                intraday_execute(sigs)
                    except Exception as e:
                        _safe_log("intraday", f"intraday sleeve failed: {e}", level="ERROR")

                # ========== Event-driven long-options sleeve =============
                if not vrp_only:
                    try:
                        evts = fetch_new_events()
                    except Exception as e:
                        _safe_log("events", f"fetch_new_events failed: {e}", level="ERROR")
                        evts = []

                    if evts:
                        batch_n = len(evts)
                        ranked: List[Tuple[int, Dict[str, Any]]] = []

                        for ev in evts:
                            sc = 0
                            try:
                                mkt = get_market_snapshot()
                                sc, _ = score_event(ev, mkt)
                            except Exception as e:
                                _safe_log("events", f"score_event failed: {e}", level="ERROR")
                            ranked.append((sc, ev))

                        # highest score first
                        ranked.sort(key=lambda x: x[0], reverse=True)
                        top_k = min(int(CONFIG.get("top_k_per_batch", 2)), len(ranked))

                        for i in range(top_k):
                            sc, ev = ranked[i]

                            # Log to DB for dashboard News / Events card
                            try:
                                db_insert(
                                    "events",
                                    {
                                        "ts": ev.get("timestamp") or now.isoformat(),
                                        "ticker": ev.get("ticker"),
                                        "event_type": ev.get("event_type"),
                                        "direction": ev.get("direction"),
                                        "source": ev.get("source"),
                                        "title": ev.get("title"),
                                        "prob": None,
                                        "score": sc,
                                        "conf": None,
                                        "ev": None,
                                    },
                                )
                            except Exception as e:
                                _safe_log("events", f"event_db_insert_err: {e}", level="ERROR")

                            # Optional training log
                            try:
                                _log_training_signal_safe(
                                    ts=now,
                                    ticker=ev.get("ticker", ""),
                                    direction=ev.get("direction", ""),
                                    source=ev.get("source", "event"),
                                    title=ev.get("title", "event"),
                                    prob=None,
                                    score=float(sc),
                                    conf=None,
                                    ev_dollars=None,
                                    features={
                                        "mode": mode,
                                        "tick": tick,
                                        "sleeve": "event_long",
                                        "event_type": ev.get("event_type"),
                                    },
                                )
                            except Exception:
                                pass

                            # Drive the long-options sleeve
                            try:
                                handle_event_long_option(ev, batch_n)
                            except Exception as e:
                                _safe_log("events", f"handle_event_long_option failed: {e}", level="ERROR")

                # ===================== VRP sleeve ========================
                try:
                    vrp_every = int(CONFIG.get("vrp_every_n_ticks", 15))
                except Exception:
                    vrp_every = 15

                try:
                    if (
                        CONFIG.get("vrp_enable", True)
                        and vrp_every > 0
                        and tick % vrp_every == 0
                        and not _in_macro_blackout()
                    ):
                        run_vrp_once()
                except Exception as e:
                    _safe_log("vrp", f"run_vrp_once failed: {e}", level="ERROR")

            # -------------------------------------------------------------
            # Crypto sleeve: ALWAYS runs on its cadence (24/7)
            # -------------------------------------------------------------
            try:
                poll_ticks = max(1, int(CONFIG.get("crypto_poll_ticks", 3)))
            except Exception:
                poll_ticks = 3

            try:
                if CONFIG.get("crypto_enable", False) and (tick % poll_ticks == 0):
                    run_crypto_once()
            except Exception as e:
                _safe_log("crypto", f"run_crypto_once failed: {e}", level="ERROR")

            try:
                wl_every = int(CONFIG.get("crypto_watchlist_every_n_ticks", 10))
            except Exception:
                wl_every = 10

            try:
                if CONFIG.get("crypto_enable", False) and wl_every > 0 and tick % wl_every == 0:
                    refresh_crypto_watchlist()
            except Exception as e:
                _safe_log("crypto", f"refresh_crypto_watchlist failed: {e}", level="ERROR")

            # -------------------------------------------------------------
            # Heartbeat + analytics + dashboard
            # -------------------------------------------------------------
            try:
                hb_every = int(CONFIG.get("heartbeat_every_n_ticks", 60))
            except Exception:
                hb_every = 60

            if hb_every > 0 and tick % hb_every == 0:
                # refresh equity + positions
                try:
                    latest = mark_positions_and_equity()
                    eq = float(latest.get("equity", CONFIG.get("account_size", 0.0)))
                except Exception as e:
                    _safe_log("hb", f"mark_positions_and_equity failed: {e}", level="ERROR")
                    eq = float(CONFIG.get("account_size", 0.0))

                try:
                    open_pos = [p for p in load_positions() if p.get("status") != "CLOSED"]
                except Exception as e:
                    _safe_log("hb", f"load_positions failed: {e}", level="ERROR")
                    open_pos = []

                # optional: keep analytics + dashboard fresh
                try:
                    if CONFIG.get("dashboard_autorefresh_enable", True):
                        run_analytics()
                        render_dashboard_html(
                            CONFIG.get("dashboard_file", "dashboard.html"),
                            auto_refresh_sec=int(CONFIG.get("dashboard_auto_refresh_sec", 10)),
                        )
                except Exception as e:
                    _safe_log("hb", f"dashboard refresh failed: {e}", level="ERROR")

                try:
                    alert_info(
                        "⏱ Heartbeat",
                        [
                            _config_profile_label(),
                            f"Mode: {mode}",
                            f"Equity: ${eq:.2f}",
                            f"Open positions: {len(open_pos)}",
                            f"Tick: {tick}",
                        ],
                    )
                except Exception as e:
                    _safe_log("hb", f"alert_info failed: {e}", level="ERROR")

            # -------------------------------------------------------------
            # Sleep
            # -------------------------------------------------------------
            try:
                time.sleep(float(CONFIG.get("loop_sleep_sec", 2)))
            except Exception:
                time.sleep(2.0)

        except KeyboardInterrupt:
            _dbg("KeyboardInterrupt detected — exiting run_loop cleanly.")
            break
        except Exception as e:
            # Top-level catch: log and keep going after a short backoff
            _safe_log("loop", f"Top-level loop exception at tick={tick}: {e}", level="ERROR")
            try:
                time.sleep(5.0)
            except Exception:
                pass


# =========================================================
# CLI / Backtest / Reset
# =========================================================
def cli_report():
    """Quick summary of equity, risk, and high-level stats."""
    mark_positions_and_equity()
    run_analytics()
    a = _load(CONFIG["analytics_file"], {})

    eq   = float(a.get("equity", 0.0))
    dd   = float(a.get("drawdown_pct", 0.0))
    cash = float(a.get("cash", 0.0))
    wr   = float(a.get("win_rate", 0.0))
    exp  = float(a.get("expectancy", 0.0))

    print("\n=== Ultimate Bot Report ===")
    print(f"Equity: ${eq:,.2f}    Drawdown: {dd:.2f}%")
    print(f"Cash:   ${cash:,.2f}")
    print(f"Win rate: {wr:.2f}%   Expectancy / trade: ${exp:,.2f}")
    print("========================================\n")

    positions = [p for p in load_positions() if p.get("status") == "OPEN"]
    if positions:
        print("Open positions:")
        for p in positions:
            tkr = p.get("ticker", "")
            opt = p.get("option", "")
            typ = p.get("type", "")
            qty = p.get("qty", 0)
            ep  = float(p.get("entry_price") or p.get("entry_credit") or 0.0)
            opened = p.get("opened_at", "")
            print(f"  - {tkr} {opt}  {typ} x{qty}  @ {ep:.2f}   opened {opened}")
    else:
        print("No open positions.")

    print("")


def cli_reset():
    """Wipe JSON state + DB (for clean paper training runs)."""
    files = [
        CONFIG.get("positions_file"),
        CONFIG.get("orders_file"),
        CONFIG.get("fills_file"),
        CONFIG.get("pnl_file"),
        CONFIG.get("equity_file"),
        CONFIG.get("analytics_file"),
        CONFIG.get("rejections_file"),
        CONFIG.get("brackets_file"),
        CONFIG.get("equity_curve_file", CONFIG.get("equity_file")),
    ]
    print("About to delete JSON state files:")
    for f in files:
        if f and os.path.exists(f):
            print("  -", f)
    print(f"DB path: {CONFIG.get('db_path')}")

    ans = input("Type 'YES' to confirm reset: ").strip()
    if ans != "YES":
        print("Reset aborted.")
        return

    for f in files:
        if f and os.path.exists(f):
            try:
                os.remove(f)
            except Exception as e:
                print(f"  ! Could not remove {f}: {e}")

    db_path = CONFIG.get("db_path")
    if db_path and os.path.exists(db_path):
        try:
            os.remove(db_path)
            print(f"Removed DB: {db_path}")
        except Exception as e:
            print(f"  ! Could not remove DB {db_path}: {e}")

    print("Reset complete.")


def cli_backtest(path: str):
    """
    Simple backtester: feed a JSONL file of event objects through the
    long-options sleeve and VRP as if they arrived in sequence.
    """
    if not os.path.exists(path):
        print(f"Backtest file not found: {path}")
        return

    db_init()
    print(f"Running backtest from {path} ...")
    n = 0
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                ev = json.loads(line)
            except Exception:
                continue
            n += 1
            # single-event "batch"
            handle_event_long_option(ev, batch_size=1)
            # occasional VRP attempt
            if CONFIG.get("vrp_enable", True) and (n % 20 == 0):
                run_vrp_once()
            # housekeeping every few events
            if n % 10 == 0:
                _housekeeping_tick()

    _housekeeping_tick()
    cli_report()
    print(f"Backtest processed {n} events.")


# =========================================================
# TRAINING-FRIENDLY LOGGING HELPERS
# =========================================================
import json
from datetime import datetime, timezone
from typing import Any, Dict, Optional

def _profile_name() -> str:
    # Tag every record with which config profile was active
    return ACTIVE_CONFIG_PROFILE if "ACTIVE_CONFIG_PROFILE" in globals() else "unknown"

def log_signal_event(
    *,
    ts: datetime,
    ticker: str,
    direction: str,
    source: str,
    title: str,
    prob: Optional[float],
    score: Optional[float],
    conf: Optional[float],
    ev_dollars: Optional[float],
    features: Dict[str, Any],
) -> None:
    """
    Log a signal we actually CONSIDERED trading.
    'features' is where you can stuff extra context for training.
    """
    row: Dict[str, Any] = {
        "ts": ts.astimezone(timezone.utc).isoformat(),
        "ticker": ticker,
        "event_type": "signal_considered",
        "direction": direction,
        "source": source,
        "title": title,
        "prob": prob,
        "score": score,
        "conf": conf,
        "ev": ev_dollars,
    }
    # store extra stuff as JSON in events.meta (add column if you don’t have it)
    try:
        row["meta"] = json.dumps({
            "profile": _profile_name(),
            **(features or {}),
        })
    except Exception:
        row["meta"] = None

    db_insert("events", row)

def log_signal_rejected(
    *,
    ts: datetime,
    ticker: str,
    direction: str,
    source: str,
    title: str,
    reject_reason: str,
    prob: Optional[float],
    score: Optional[float],
    conf: Optional[float],
    ev_dollars: Optional[float],
    features: Dict[str, Any],
) -> None:
    """
    Log a signal we REJECTED (too low conf/EV, risk cap hit, etc.).
    This is gold for training “what if we had taken it?” later.
    """
    row: Dict[str, Any] = {
        "ts": ts.astimezone(timezone.utc).isoformat(),
        "ticker": ticker,
        "event_type": "signal_rejected",
        "direction": direction,
        "source": source,
        "title": title,
        "prob": prob,
        "score": score,
        "conf": conf,
        "ev": ev_dollars,
    }
    try:
        row["meta"] = json.dumps({
            "profile": _profile_name(),
            "reject_reason": reject_reason,
            **(features or {}),
        })
    except Exception:
        row["meta"] = None

    db_insert("events", row)

def log_position_open(
    *,
    pos_id: str,
    ts_open: datetime,
    ticker: str,
    option_symbol: str,
    qty: float,
    entry_price: float,
    sleeve: str,
    confidence: Optional[float],
    score: Optional[float],
    extra: Dict[str, Any],
) -> None:
    """
    Log an OPEN position as soon as you enter.
    """
    row: Dict[str, Any] = {
        "pos_id": pos_id,
        "opened_at": ts_open.astimezone(timezone.utc).isoformat(),
        "closed_at": None,
        "status": "OPEN",
        "type": "OPTION",
        "ticker": ticker,
        "option_symbol": option_symbol,
        "qty": qty,
        "entry_price": entry_price,
        "exit_price": None,
        "pnl_abs": None,
        "pnl_pct": None,
        "exit_reason": None,
        "sleeve": sleeve,
        "confidence": confidence,
        "score": score,
    }
    meta = {
        "profile": _profile_name(),
        **(extra or {}),
    }
    row["meta"] = json.dumps(meta)
    db_insert("positions", row)

def log_position_close(
    *,
    pos_id: str,
    ts_close: datetime,
    exit_price: float,
    pnl_abs: float,
    pnl_pct: float,
    exit_reason: str,
    extra: Dict[str, Any],
) -> None:
    """
    When you close a position, add a CLOSED row with label info.
    (If you UPDATE in-place elsewhere, you can adapt to do UPDATE instead.)
    """
    row: Dict[str, Any] = {
        "pos_id": pos_id,
        "opened_at": None,
        "closed_at": ts_close.astimezone(timezone.utc).isoformat(),
        "status": "CLOSED",
        "type": "OPTION",
        "ticker": None,
        "option_symbol": None,
        "qty": None,
        "entry_price": None,
        "exit_price": exit_price,
        "pnl_abs": pnl_abs,
        "pnl_pct": pnl_pct,
        "exit_reason": exit_reason,
        "sleeve": None,
        "confidence": None,
        "score": None,
        "meta": json.dumps({
            "profile": _profile_name(),
            **(extra or {}),  # you can stuff mfe/mae etc. here later
        }),
    }
    db_insert("positions", row)


# =========================================================
# CLI ENTRYPOINT
# =========================================================
def main() -> None:
    parser = argparse.ArgumentParser(description="Ultimate Trade Bot — PRO x EMPIRE Fusion")
    parser.add_argument("--run", action="store_true", help="run full main loop")
    parser.add_argument("--vrp-only", action="store_true", help="only run VRP sleeve in loop")
    parser.add_argument("--report", action="store_true", help="print quick performance report and exit")
    parser.add_argument("--dashboard", action="store_true", help="render dashboard.html and exit")
    parser.add_argument("--reset", action="store_true", help="wipe JSON + DB state (requires confirmation)")
    parser.add_argument("--backtest", metavar="FILE", help="replay events from JSONL file")
    parser.add_argument("--sql", metavar="SQL", help="run raw SQL against the bot DB and print the result")
    parser.add_argument("--serve-dashboard", action="store_true", help="serve dashboard.html via simple HTTP")

    args = parser.parse_args()

    # always ensure DB exists
    db_init()

    if args.sql:
        run_sql_and_print(args.sql)
        return

    if args.reset:
        cli_reset()
        return

    if args.report:
        cli_report()
        return

    if args.dashboard:
        render_dashboard_html()
        return

    if args.serve_dashboard:
        render_dashboard_html()
        serve_dashboard()
        return

    if args.backtest:
        cli_backtest(args.backtest)
        return

    _dbg(f"[startup] Active CONFIG { _config_profile_label() }")
    alert_info(
        "🤖 TradeBot AI started",
        [
            _config_profile_label(),
            f"sandbox={CONFIG['sandbox']}",
            f"account_size=${CONFIG['account_size']:.2f}",
        ],
    )

    if args.run:
        print("[BOOT] Starting main loop...")
        run_loop(vrp_only=args.vrp_only)
        return

    # default: just show a tiny status so invoking with no args isn't silent
    print("No mode selected. Try one of:")
    print("  --run, --report, --dashboard, --reset, --backtest FILE, --sql \"...\"")


if __name__ == "__main__":
    main()
