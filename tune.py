#!/usr/bin/env python3
"""
TradeBot AI — simple offline tuner for CONFIG

What this does:
- Reads your pnl_history.json (and optionally equity_curve.json)
- Computes:
    * Overall winrate / PnL
    * Performance by score (3/4/5)
    * Performance by confidence buckets
- Suggests:
    * CONFIG["min_confidence_pct"]
    * CONFIG["risk_by_score"]
    * Hints for risk_target_daily / daily_loss_limit_pct

Usage (from repo root):
    python tune.py

JSON files now live under data/json. To analyze a different folder:
    python tune.py --base-dir /path/to/logs
"""

import argparse
import json
import math
import os
import statistics as stats
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional


def _load_json(path: str) -> Any:
    try:
        with open(path, "r") as f:
            return json.load(f)
    except FileNotFoundError:
        print(f"[tune] WARN: file not found: {path}")
        return None
    except Exception as e:
        print(f"[tune] ERROR: failed to load {path}: {e}")
        return None


def _summarize_trades(trades: List[Dict[str, Any]]) -> Dict[str, Any]:
    if not trades:
        return {
            "total": 0,
            "winrate": 0.0,
            "avg_pnl": 0.0,
            "avg_win": 0.0,
            "avg_loss": 0.0,
            "max_dd_trade": 0.0,
            "pnl_sum": 0.0,
        }

    pnl_vals = [(t.get("pnl_abs") or 0.0) for t in trades]
    wins = [p for p in pnl_vals if p > 0]
    losses = [p for p in pnl_vals if p <= 0]

    return {
        "total": len(trades),
        "winrate": len(wins) / len(trades) if trades else 0.0,
        "avg_pnl": stats.mean(pnl_vals) if pnl_vals else 0.0,
        "avg_win": stats.mean(wins) if wins else 0.0,
        "avg_loss": stats.mean(losses) if losses else 0.0,
        "max_dd_trade": min(pnl_vals) if pnl_vals else 0.0,
        "pnl_sum": sum(pnl_vals),
    }


def _suggest_min_confidence(trades: List[Dict[str, Any]],
                            min_trades: int = 15) -> Optional[Dict[str, Any]]:
    """
    Scan confidence thresholds and pick the one that:
    - Has at least `min_trades` samples
    - Maximizes total PnL (pnl_sum)
    """
    candidates = []
    for thr in range(50, 91, 2):
        subset = [
            t for t in trades
            if (t.get("confidence") or 0.0) >= thr
        ]
        if len(subset) < min_trades:
            continue
        s = _summarize_trades(subset)
        s["thr"] = thr
        candidates.append(s)

    if not candidates:
        return None

    # choose by highest pnl_sum, tie-break by avg_pnl
    best = max(
        candidates,
        key=lambda x: (x["pnl_sum"], x["avg_pnl"])
    )
    return best


def _bucket_by_score(trades: List[Dict[str, Any]]) -> Dict[Any, Dict[str, Any]]:
    scores = {}
    for t in trades:
        s = t.get("score")
        if s is None:
            continue
        scores.setdefault(s, []).append(t)
    return {s: _summarize_trades(lst) for s, lst in scores.items()}


def _suggest_risk_by_score(by_score: Dict[Any, Dict[str, Any]]) -> Dict[int, float]:
    """
    Build a risk_by_score mapping based on winrate & sample size.

    Very conservative:
    - If score bucket has < 5 trades -> keep small default
    - If winrate < 45% -> 0.05
    - 45–55% -> 0.15
    - 55–60% -> 0.25
    - 60–70% -> 0.35
    - >70% -> 0.45
    """
    def risk_from_bucket(winrate: float, n: int) -> float:
        if n < 5:
            return 0.10
        if winrate < 0.45:
            return 0.05
        if winrate < 0.55:
            return 0.15
        if winrate < 0.60:
            return 0.25
        if winrate < 0.70:
            return 0.35
        return 0.45

    out: Dict[int, float] = {}
    for score in (3, 4, 5):
        stats_for_score = by_score.get(score)
        if not stats_for_score:
            # no data — keep a modest default
            out[score] = 0.20 if score >= 4 else 0.10
            continue
        wr = stats_for_score["winrate"]
        n = stats_for_score["total"]
        out[score] = risk_from_bucket(wr, n)
    return out


def _equity_stats(curve: List[Dict[str, Any]]) -> Dict[str, Any]:
    if not curve:
        return {}

    # sort by ts
    def _parse_ts(x: str) -> datetime:
        # handle both "2025-11-10T14:23:00Z" and with offset
        s = x.replace("Z", "+00:00")
        try:
            return datetime.fromisoformat(s)
        except Exception:
            # fallback: ignore TZ
            return datetime.fromisoformat(s.split("+")[0])

    curve_sorted = sorted(curve, key=lambda x: _parse_ts(x["ts"]))
    eq_vals = [c["equity"] for c in curve_sorted]

    daily = {}
    for row in curve_sorted:
        d = row["ts"][:10]
        daily[d] = row["equity"]
    dates = sorted(daily.keys())
    daily_eq = [daily[d] for d in dates]

    rets = []
    for i in range(1, len(daily_eq)):
        prev = daily_eq[i - 1]
        cur = daily_eq[i]
        if prev > 0:
            rets.append((cur - prev) / prev)

    max_eq = -math.inf
    max_dd = 0.0
    for v in eq_vals:
        if v > max_eq:
            max_eq = v
        dd = (max_eq - v) / max_eq if max_eq > 0 else 0.0
        if dd > max_dd:
            max_dd = dd

    return {
        "n_days": len(dates),
        "first_eq": daily_eq[0] if daily_eq else 0.0,
        "last_eq": daily_eq[-1] if daily_eq else 0.0,
        "total_ret": (daily_eq[-1] / daily_eq[0] - 1.0) if daily_eq and daily_eq[0] > 0 else 0.0,
        "avg_daily_ret": stats.mean(rets) if rets else 0.0,
        "vol_daily": stats.pstdev(rets) if rets else 0.0,
        "max_drawdown_pct": max_dd,
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument(
        "--base-dir",
        default=str(DEFAULT_DATA_DIR),
        help="Folder containing pnl_history.json, equity_curve.json, etc.",
    )
    ap.add_argument(
        "--pnl-file",
        default="pnl_history.json",
        help="Pnl history file name (default: pnl_history.json)",
    )
    ap.add_argument(
        "--equity-file",
        default="equity_curve.json",
        help="Equity curve file name (default: equity_curve.json)",
    )
    args = ap.parse_args()

    base_dir = args.base_dir
    pnl_path = os.path.join(base_dir, args.pnl_file)
    eq_path = os.path.join(base_dir, args.equity_file)

    pnl = _load_json(pnl_path) or []
    eq = _load_json(eq_path) or []

    if not isinstance(pnl, list):
        print("[tune] ERROR: pnl_history is not a list; cannot proceed.")
        return

    overall = _summarize_trades(pnl)
    by_score = _bucket_by_score(pnl)
    min_conf_suggestion = _suggest_min_confidence(pnl)
    eq_stats = _equity_stats(eq) if isinstance(eq, list) else {}

    print("\n================ TradeBot AI — Tuning Summary ================\n")
    print(f"Total trades:           {overall['total']}")
    print(f"Winrate:                {overall['winrate']*100:.1f}%")
    print(f"Avg PnL / trade:       ${overall['avg_pnl']:.2f}")
    print(f"Total PnL:             ${overall['pnl_sum']:.2f}")
    print(f"Wins avg:              ${overall['avg_win']:.2f}")
    print(f"Losses avg:            ${overall['avg_loss']:.2f}")
    print(f"Worst trade:           ${overall['max_dd_trade']:.2f}")

    print("\n-- By score --")
    for score in sorted(by_score.keys()):
        s = by_score[score]
        print(
            f"  Score {score}: n={s['total']}, "
            f"winrate={s['winrate']*100:.1f}%, "
            f"sum=${s['pnl_sum']:.2f}, "
            f"avg=${s['avg_pnl']:.2f}"
        )

    if eq_stats:
        print("\n-- Equity curve --")
        print(f"  Days:                {eq_stats['n_days']}")
        print(f"  Start equity:       ${eq_stats['first_eq']:.2f}")
        print(f"  End equity:         ${eq_stats['last_eq']:.2f}")
        print(f"  Total return:        {eq_stats['total_ret']*100:.2f}%")
        print(f"  Max drawdown:        {eq_stats['max_drawdown_pct']*100:.2f}%")
        print(f"  Avg daily return:    {eq_stats['avg_daily_ret']*100:.3f}%")
        print(f"  Daily vol:           {eq_stats['vol_daily']*100:.3f}%")

    # === Suggestions ===
    print("\n================ Suggested CONFIG patch ================\n")

    # 1) min_confidence_pct
    if min_conf_suggestion:
        thr = int(min_conf_suggestion["thr"])
        print("# Based on historical confidence performance:")
        print(
            f"# - Best threshold: >= {thr}% "
            f"(n={min_conf_suggestion['total']}, "
            f"sum=${min_conf_suggestion['pnl_sum']:.2f}, "
            f"winrate={min_conf_suggestion['winrate']*100:.1f}%)"
        )
        print(f'"min_confidence_pct": {thr},')
    else:
        print("# Not enough confidence data to tune precisely.")
        print('"min_confidence_pct": 55.0,  # fallback default')

    # 2) risk_by_score
    tuned_risk = _suggest_risk_by_score(by_score)
    print("\n# Risk sizing by score (auto-tuned from history):")
    print('"risk_by_score": {')
    for s in sorted(tuned_risk.keys()):
        print(f'    {s}: {tuned_risk[s]:.2f},')
    print("},")

    # 3) risk_target_daily / daily_loss_limit hints
    if eq_stats:
        dd = eq_stats["max_drawdown_pct"]
        print("\n# Risk hints from equity curve:")
        print("# If max drawdown feels too high, you can shrink these:")
        if dd > 0.15:
            print('"risk_target_daily": 0.008,   # was 0.01')
            print('"daily_loss_limit_pct": 0.025,  # was 0.03')
        else:
            print('"risk_target_daily": 0.010,   # current looks acceptable')
            print('"daily_loss_limit_pct": 0.030,')
    else:
        print('\n# Could not analyze equity curve; keep current risk_target_daily / daily_loss_limit_pct.')

    print("\n======================================================\n")
    print("# Copy the lines above into your CONFIG block in bot.py")


if __name__ == "__main__":
    main()
