from __future__ import annotations

import base64
import datetime
import hashlib
import hmac
import json
import time
from typing import Any, Dict, List, Optional, Tuple

import requests

from helpers import _dbg, _guid

_PUBLIC_BASE = "https://api.exchange.coinbase.com"
_ADVANCED_BASE = "https://api.coinbase.com"
_API_KEY = ""
_API_SECRET = ""
_API_PASSPHRASE = ""


def configure_coinbase(
    *,
    public_base: Optional[str] = None,
    advanced_base: Optional[str] = None,
    api_key: Optional[str] = None,
    api_secret: Optional[str] = None,
    passphrase: Optional[str] = None,
) -> None:
    """Configure Coinbase REST defaults for the helper module."""
    global _PUBLIC_BASE, _ADVANCED_BASE, _API_KEY, _API_SECRET, _API_PASSPHRASE
    if public_base:
        _PUBLIC_BASE = public_base
    if advanced_base:
        _ADVANCED_BASE = advanced_base
    if api_key is not None:
        _API_KEY = api_key
    if api_secret is not None:
        _API_SECRET = api_secret
    if passphrase is not None:
        _API_PASSPHRASE = passphrase


def coinbase_get(path: str, params: Optional[Dict[str, Any]] = None, timeout: int = 5) -> Dict[str, Any]:
    """Public Coinbase REST helper used for market data requests."""
    url = _PUBLIC_BASE + path
    try:
        resp = requests.get(url, params=params or {}, timeout=timeout)
        if resp.status_code != 200:
            _dbg("coinbase_get error", path=path, code=resp.status_code, text=resp.text[:200])
            return {}
        return resp.json() or {}
    except Exception as exc:
        _dbg("coinbase_get exception", path=path, err=exc)
        return {}


def _cb_headers(method: str, path: str, body: str = "") -> Dict[str, str]:
    if not (_API_SECRET and _API_KEY and _API_PASSPHRASE):
        return {}
    ts = str(int(time.time()))
    prehash = ts + method.upper() + path + body
    sig = hmac.new(
        base64.b64decode(_API_SECRET),
        prehash.encode("utf-8"),
        hashlib.sha256,
    ).digest()
    signature = base64.b64encode(sig).decode()
    return {
        "CB-ACCESS-KEY": _API_KEY,
        "CB-ACCESS-SIGN": signature,
        "CB-ACCESS-TIMESTAMP": ts,
        "CB-ACCESS-PASSPHRASE": _API_PASSPHRASE,
        "Content-Type": "application/json",
        "Accept": "application/json",
    }


def cb_last_price(symbol: str, timeout: int = 10) -> float:
    """Advanced Trade ticker fetch with credential fallback."""
    url = f"{_ADVANCED_BASE}/api/v3/brokerage/products/{symbol}/ticker"
    try:
        resp = requests.get(url, timeout=timeout)
        data = resp.json() if resp.ok else {}
        price = data.get("price") or data.get("best_ask") or data.get("best_bid")
        return float(price or 0.0)
    except Exception:
        return 0.0


def public_crypto_price(symbol: str) -> Optional[float]:
    """Resolve a tradable price using public data first, then Advanced Trade."""
    data = coinbase_get(f"/products/{symbol}/ticker") or {}
    price = float(
        data.get("price")
        or data.get("best_ask")
        or data.get("best_bid")
        or 0.0
    )
    if price > 0:
        return price
    fallback = cb_last_price(symbol)
    return fallback if fallback > 0 else None


def public_crypto_candles(
    symbol: str,
    granularity_sec: int = 60,
    count: int = 200,
) -> List[Dict[str, Any]]:
    try:
        raw = coinbase_get(
            f"/products/{symbol}/candles",
            params={"granularity": granularity_sec},
        )
        if not isinstance(raw, list):
            return []
        rows = raw[:count]
        out: List[Dict[str, Any]] = []
        for entry in rows:
            try:
                t, low, high, opn, close, vol = entry
            except ValueError:
                continue
            out.append(
                {
                    "ts": datetime.datetime.fromtimestamp(float(t), tz=datetime.timezone.utc).isoformat(),
                    "open": float(opn),
                    "high": float(high),
                    "low": float(low),
                    "close": float(close),
                    "volume": float(vol),
                }
            )
        return out
    except Exception:
        return []


def cb_place_order(
    symbol: str,
    side: str,
    qty: float,
    limit_price: Optional[float] = None,
    timeout: int = 10,
) -> Tuple[Optional[str], Optional[str]]:
    path = "/api/v3/brokerage/orders"
    order = {
        "client_order_id": _guid("CB"),
        "product_id": symbol,
        "side": side.lower(),
        "order_configuration": (
            {"market_market_ioc": {"base_size": str(qty)}}
            if not limit_price
            else {
                "limit_limit_gtc": {
                    "base_size": str(qty),
                    "limit_price": f"{limit_price:.2f}",
                }
            }
        ),
    }
    headers = _cb_headers("POST", path, json.dumps(order, separators=(",", ":")))
    if not headers:
        return None, "Coinbase credentials not configured"
    try:
        resp = requests.post(
            _ADVANCED_BASE + path,
            headers=headers,
            data=json.dumps(order, separators=(",", ":")),
            timeout=timeout,
        )
        payload = resp.json() if resp.headers.get("Content-Type", "").startswith("application/json") else {}
        success = resp.status_code // 100 == 2 and payload.get("success", False)
        oid = payload.get("order_id") or order["client_order_id"] if success else None
        err = None if success else resp.text[:200]
        return oid, err
    except Exception as exc:
        return None, str(exc)


class CryptoDataRouter:
    """Minimal data router that leans on Coinbase REST endpoints."""

    def last_price(self, symbol: str) -> Optional[Dict[str, Any]]:
        px = public_crypto_price(symbol)
        if px is None:
            return None
        return {"symbol": symbol, "last": px}

    def candles(self, symbol: str, tf: str = "1m", limit: int = 200) -> List[Dict[str, Any]]:
        tf_map = {"1m": 60, "5m": 300, "15m": 900, "1h": 3600, "4h": 14400, "1d": 86400}
        granularity = tf_map.get(tf, 60)
        return public_crypto_candles(symbol, granularity_sec=granularity, count=limit)


class CryptoBrokerRouter:
    """Very small Coinbase order router abstraction."""

    def __init__(self, sandbox: bool = False):
        self.sandbox = sandbox

    def buy(self, symbol: str, qty: float, limit: Optional[float] = None) -> Dict[str, Any]:
        oid, err = cb_place_order(symbol, "buy", qty, limit)
        status = "NEW" if oid else "REJECTED"
        return {"order_id": oid, "error": err, "status": status}

    def sell(self, symbol: str, qty: float, limit: Optional[float] = None) -> Dict[str, Any]:
        oid, err = cb_place_order(symbol, "sell", qty, limit)
        status = "NEW" if oid else "REJECTED"
        return {"order_id": oid, "error": err, "status": status}
