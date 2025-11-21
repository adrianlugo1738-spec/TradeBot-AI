from __future__ import annotations

import datetime
import random
import time
from typing import Any, Callable, Dict, List, Optional, Tuple

import requests


class TradierClient:
    """Lightweight Tradier REST wrapper for single/multi-leg orders."""

    def __init__(
        self,
        base: str,
        token: str,
        account_id: str,
        *,
        preview_default: bool = True,
        env: str = "sandbox",
        fast_mode: bool = False,
        metrics_hook: Optional[Callable[[Dict[str, Any]], None]] = None,
    ):
        self.base = base
        self.token = token
        self.acct = account_id
        self.preview_default = preview_default
        self.env = (env or "sandbox").lower()
        self.fast_mode = fast_mode
        self.metrics_hook = metrics_hook
        self._hdrs = {
            "Authorization": f"Bearer {token}",
            "Accept": "application/json",
            "Content-Type": "application/x-www-form-urlencoded",
        }

    def _ok(self) -> bool:
        return bool(self.base and self.token and self.acct)

    def _record_metric(self, payload: Dict[str, Any]) -> None:
        if not self.metrics_hook:
            return
        try:
            self.metrics_hook(payload)
        except Exception:
            pass

    def _request_json(
        self,
        method: str,
        path: str,
        *,
        params: Optional[Dict[str, Any]] = None,
        data: Optional[Dict[str, Any]] = None,
        timeout: int = 10,
    ) -> Tuple[Optional[dict], Optional[str]]:
        if not self._ok():
            return None, "Tradier not configured"

        start = time.perf_counter()

        def _emit(status: Optional[int], error: Optional[str]) -> None:
            elapsed_ms = (time.perf_counter() - start) * 1000.0
            self._record_metric(
                {
                    "method": method,
                    "path": path,
                    "status": status,
                    "latency_ms": round(elapsed_ms, 3),
                    "error": error,
                }
            )

        try:
            resp = requests.request(
                method,
                self.base + path,
                headers=self._hdrs,
                params=params,
                data=data,
                timeout=timeout,
            )
        except requests.Timeout:
            _emit(None, "timeout")
            return None, "Broker timeout"
        except Exception:
            _emit(None, "request_failed")
            return None, "Broker request failed"

        if resp.status_code >= 400:
            try:
                body = resp.json()
            except Exception:
                _emit(resp.status_code, f"HTTP {resp.status_code}")
                return None, f"HTTP {resp.status_code}"
            err = self._has_errors(body) or body.get("fault") or body.get("error")
            err_msg = err or f"HTTP {resp.status_code}"
            _emit(resp.status_code, err_msg)
            return body, err_msg

        try:
            body = resp.json()
        except Exception:
            _emit(resp.status_code, "invalid_json")
            return None, "Invalid JSON"

        err = self._has_errors(body)
        _emit(resp.status_code, err)
        return body, err

    def _post(self, path: str, payload: Dict[str, Any]) -> Tuple[Optional[dict], Optional[str]]:
        return self._request_json("POST", path, data=payload)

    def _get(self, path: str, params: Dict[str, Any]) -> Tuple[Optional[dict], Optional[str]]:
        return self._request_json("GET", path, params=params)

    def _has_errors(self, body: Optional[dict]) -> Optional[str]:
        if not body:
            return "Empty response"
        err = None
        if isinstance(body, dict):
            if body.get("errors"):
                err = str(body["errors"])
            order = body.get("order")
            if isinstance(order, dict) and order.get("errors"):
                err = str(order.get("errors"))
        return err

    def place_single_leg(
        self,
        option_symbol: str,
        side: str,
        qty: int,
        order_type: str = "limit",
        price: Optional[float] = None,
        stop: Optional[float] = None,
        duration: str = "day",
        symbol_underlying: Optional[str] = None,
        preview: Optional[bool] = None,
    ) -> Tuple[Optional[str], Optional[str], Optional[dict]]:
        if not self._ok():
            return None, "Tradier not configured", None
        use_preview = self.preview_default if preview is None else preview
        if not use_preview and self.env != "live" and not self.fast_mode:
            return None, "Live orders disabled; enable fast_mode to bypass preview", None
        payload: Dict[str, Any] = {
            "class": "option",
            "type": order_type,
            "duration": duration,
            "side": side,
            "quantity": int(qty),
            "option_symbol": option_symbol,
        }
        if symbol_underlying:
            payload["symbol"] = symbol_underlying
        if price is not None:
            payload["price"] = float(price)
        if stop is not None:
            payload["stop"] = float(stop)

        path = f"/accounts/{self.acct}/orders" + ("/preview" if use_preview else "")
        body, err = self._post(path, payload)
        if err:
            return None, err, body
        try:
            oid = str((body.get("order") or {}).get("id") or body.get("id") or "")
            return (oid or None), None, body
        except Exception:
            return None, "Could not parse order id", body

    def place_multileg_credit(
        self,
        underlying: str,
        legs: List[Dict[str, Any]],
        net_credit: float,
        duration: str = "day",
        preview: Optional[bool] = None,
    ) -> Tuple[Optional[str], Optional[str], Optional[dict]]:
        if not self._ok():
            return None, "Tradier not configured", None
        use_preview = self.preview_default if preview is None else preview
        if not use_preview and self.env != "live" and not self.fast_mode:
            return None, "Live orders disabled; enable fast_mode to bypass preview", None
        payload: Dict[str, Any] = {
            "class": "multileg",
            "symbol": underlying,
            "type": "credit",
            "duration": duration,
            "price": float(net_credit),
        }
        for idx, leg in enumerate(legs):
            payload[f"option_symbol[{idx}]"] = leg["option_symbol"]
            payload[f"side[{idx}]"] = leg["side"]
            payload[f"quantity[{idx}]"] = int(leg["quantity"])
        path = f"/accounts/{self.acct}/orders" + ("/preview" if use_preview else "")
        body, err = self._post(path, payload)
        if err:
            return None, err, body
        try:
            oid = str((body.get("order") or {}).get("id") or body.get("id") or "")
            return (oid or None), None, body
        except Exception:
            return None, "Could not parse order id", body

    def list_orders(self) -> List[Dict[str, Any]]:
        if not self._ok():
            return []
        body, err = self._get(f"/accounts/{self.acct}/orders", {})
        if err:
            return []
        orders = (body or {}).get("orders", {}).get("order") if body else None
        if not orders:
            return []
        return orders if isinstance(orders, list) else [orders]

    def get_order(self, order_id: str) -> Optional[dict]:
        if not self._ok():
            return None
        body, err = self._get(f"/accounts/{self.acct}/orders/{order_id}", {})
        if err or not body:
            return None
        return body.get("order") or body

    def cancel_order(self, order_id: str) -> bool:
        if not self._ok():
            return False

    # ============================
    # Extended account data surface
    # ============================

    def get_account_balance(self) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
        body, err = self._get(f"/accounts/{self.acct}/balances", {})
        if err:
            return None, err
        return (body or {}).get("balances") or body, None

    def get_positions(self) -> Tuple[Optional[List[Dict[str, Any]]], Optional[str]]:
        body, err = self._get(f"/accounts/{self.acct}/positions", {})
        if err:
            return None, err
        raw = (body or {}).get("positions", {}).get("position")
        if not raw:
            return [], None
        return raw if isinstance(raw, list) else [raw], None

    def get_account_history(
        self,
        *,
        start: Optional[str] = None,
        end: Optional[str] = None,
        activity_type: Optional[str] = None,
    ) -> Tuple[Optional[List[Dict[str, Any]]], Optional[str]]:
        params: Dict[str, Any] = {}
        if start:
            params["start"] = start
        if end:
            params["end"] = end
        if activity_type:
            params["type"] = activity_type
        body, err = self._get(f"/accounts/{self.acct}/history", params)
        if err:
            return None, err
        raw = (body or {}).get("history", {}).get("event")
        if not raw:
            return [], None
        return raw if isinstance(raw, list) else [raw], None

    def get_gain_loss(
        self,
        *,
        start: Optional[str] = None,
        end: Optional[str] = None,
    ) -> Tuple[Optional[List[Dict[str, Any]]], Optional[str]]:
        params: Dict[str, Any] = {}
        if start:
            params["start"] = start
        if end:
            params["end"] = end
        body, err = self._get(f"/accounts/{self.acct}/gainloss", params)
        if err:
            return None, err
        raw = (body or {}).get("gainloss", {}).get("closed_position")
        if not raw:
            return [], None
        return raw if isinstance(raw, list) else [raw], None

    def get_historical_balances(
        self,
        *,
        start: Optional[str] = None,
        end: Optional[str] = None,
    ) -> Tuple[Optional[List[Dict[str, Any]]], Optional[str]]:
        params: Dict[str, Any] = {}
        if start:
            params["start"] = start
        if end:
            params["end"] = end
        path = f"/accounts/{self.acct}/historical-balances"
        body, err = self._get(path, params)
        if err:
            return None, err
        raw = (body or {}).get("historical_balances", {}).get("balance")
        if not raw:
            return [], None
        return raw if isinstance(raw, list) else [raw], None

    # ============================
    # Market data
    # ============================

    def get_quotes(
        self,
        symbols: List[str],
    ) -> Tuple[Optional[List[Dict[str, Any]]], Optional[str]]:
        if not symbols:
            return [], None
        params = {"symbols": ",".join(symbols)}
        body, err = self._get("/markets/quotes", params)
        if err:
            return None, err
        raw = (body or {}).get("quotes", {}).get("quote")
        if not raw:
            return [], None
        return raw if isinstance(raw, list) else [raw], None

    def get_options_expirations(
        self,
        symbol: str,
        include_all_roots: bool = True,
    ) -> Tuple[Optional[List[str]], Optional[str]]:
        params = {
            "symbol": symbol,
            "includeAllRoots": str(include_all_roots).lower(),
            "strikes": "false",
        }
        body, err = self._get("/markets/options/expirations", params)
        if err:
            return None, err
        dates = (body or {}).get("expirations", {}).get("date")
        if not dates:
            return [], None
        return dates if isinstance(dates, list) else [dates], None

    def get_options_chains(
        self,
        symbol: str,
        expiration: str,
    ) -> Tuple[Optional[List[Dict[str, Any]]], Optional[str]]:
        params = {"symbol": symbol, "expiration": expiration}
        body, err = self._get("/markets/options/chains", params)
        if err:
            return None, err
        raw = (body or {}).get("options", {}).get("option")
        if not raw:
            return [], None
        return raw if isinstance(raw, list) else [raw], None

    def get_historical_pricing(
        self,
        symbol: str,
        *,
        start: str,
        end: Optional[str] = None,
        interval: str = "daily",
    ) -> Tuple[Optional[List[Dict[str, Any]]], Optional[str]]:
        params: Dict[str, Any] = {"symbol": symbol, "interval": interval, "start": start}
        if end:
            params["end"] = end
        body, err = self._get("/markets/history", params)
        if err:
            return None, err
        raw = (body or {}).get("history", {}).get("day")
        if not raw:
            return [], None
        return raw if isinstance(raw, list) else [raw], None

    def get_time_and_sales(
        self,
        symbol: str,
        *,
        interval: str = "1min",
        start: Optional[str] = None,
    ) -> Tuple[Optional[List[Dict[str, Any]]], Optional[str]]:
        params: Dict[str, Any] = {"symbol": symbol, "interval": interval}
        if start:
            params["start"] = start
        body, err = self._get("/markets/timesales", params)
        if err:
            return None, err
        raw = (body or {}).get("series", {}).get("data")
        if not raw:
            return [], None
        return raw if isinstance(raw, list) else [raw], None
        try:
            resp = requests.delete(
                self.base + f"/accounts/{self.acct}/orders/{order_id}",
                headers={
                    "Authorization": f"Bearer {self.token}",
                    "Accept": "application/json",
                },
                timeout=10,
            )
            return resp.status_code in (200, 202, 204)
        except Exception:
            return False


def tradier_get(
    base_url: str,
    token: str,
    path: str,
    params: Dict[str, Any],
    *,
    timeout: int = 10,
) -> Optional[dict]:
    if not (base_url and token):
        return None
    try:
        resp = requests.get(
            base_url + path,
            headers={
                "Authorization": f"Bearer {token}",
                "Accept": "application/json",
            },
            params=params,
            timeout=timeout,
        )
        if resp.status_code != 200:
            return None
        return resp.json()
    except Exception:
        return None


def get_nearest_chain(
    symbol: str,
    sandbox: bool,
    base_url: str,
    token: str,
) -> Tuple[str, List[Dict[str, Any]]]:
    if sandbox:
        return _sandbox_chain(symbol)

    expirations = tradier_get(
        base_url,
        token,
        "/markets/options/expirations",
        {"symbol": symbol, "includeAllRoots": "true", "strikes": "false"},
    )
    try:
        dates = expirations["expirations"]["date"]
        dates = [dates] if isinstance(dates, str) else dates
        today = datetime.date.today()
        target = None
        for raw in dates:
            dt = datetime.date.fromisoformat(raw)
            if (dt - today).days >= 7:
                target = raw
                break
        target = target or dates[0]

        chains = tradier_get(
            base_url,
            token,
            "/markets/options/chains",
            {"symbol": symbol, "expiration": target},
        )
        rows = chains["options"]["option"]
        row_list = rows if isinstance(rows, list) else [rows]

        out: List[Dict[str, Any]] = []
        for row in row_list:
            bid = float(row.get("bid") or 0)
            ask = float(row.get("ask") or 0)
            last = float(row.get("last") or 0)
            mark = (bid + ask) / 2.0 if bid > 0 and ask > 0 else (last or bid or ask)
            greeks = row.get("greeks") or {}
            delta = float(
                greeks.get("delta")
                or (0.4 if row.get("option_type") == "call" else -0.4)
            )
            iv = float(greeks.get("mid_iv") or greeks.get("iv") or 0.0)
            out.append(
                {
                    "symbol": row.get("symbol"),
                    "option_type": row.get("option_type"),
                    "strike": str(row.get("strike")),
                    "bid": bid,
                    "ask": ask,
                    "volume": int(row.get("volume") or 0),
                    "oi": int(row.get("open_interest") or 0),
                    "mark": float(mark),
                    "delta": delta,
                    "iv": iv,
                }
            )
        return target, out
    except Exception:
        return _sandbox_chain(symbol)


def _sandbox_chain(symbol: str) -> Tuple[str, List[Dict[str, Any]]]:
    strike = (
        random.choice([400, 420, 440])
        if symbol in ("SPY", "QQQ")
        else random.choice([50, 65, 100, 120])
    )

    def mk_leg(typ: str) -> Dict[str, Any]:
        bid = round(random.uniform(0.8, 1.2), 2)
        ask = round(bid + random.uniform(0.03, 0.10), 2)
        vol = random.randint(200, 2000)
        oi = random.randint(500, 10000)
        return {
            "symbol": f"{symbol}{typ}{strike:08d}",
            "option_type": "put" if typ == "P" else "call",
            "strike": f"{float(strike):.1f}",
            "bid": bid,
            "ask": ask,
            "volume": vol,
            "oi": oi,
            "mark": round((bid + ask) / 2, 2),
            "delta": -0.40 if typ == "P" else 0.40,
            "iv": random.uniform(0.15, 0.35),
        }

    expiry = (
        datetime.date.today()
        + datetime.timedelta(days=random.choice([7, 14, 21]))
    ).isoformat()
    return expiry, [mk_leg("P"), mk_leg("P"), mk_leg("C"), mk_leg("C")]
