from __future__ import annotations

import time
from typing import Any, Callable, Dict, List, Optional

import requests

from helpers import _now_utc

_LAST_BZ_PULL = 0.0
_LAST_SEC_PULL = 0.0
_SEEN_SEC: set[str] = set()


def map_benzinga_headline(headline: str) -> str:
    text = (headline or "").lower()
    if "guidance" in text and ("cut" in text or "lower" in text):
        return "guidance_cuts"
    if "downgrade" in text:
        return "major_downgrades"
    if "lawsuit" in text or "class action" in text:
        return "lawsuits"
    if any(key in text for key in ("executive", "ceo", "cfo")):
        return "exec_departure"
    return "news"


def infer_direction(headline: str) -> str:
    text = (headline or "").lower()
    bearish_keys = [
        "cut",
        "downgrade",
        "probe",
        "sues",
        "recall",
        "breach",
        "miss",
        "offering",
    ]
    bullish_keys = [
        "beat",
        "raises",
        "upgrade",
        "approval",
        "buyback",
        "dividend",
    ]
    if any(key in text for key in bearish_keys):
        return "bearish"
    if any(key in text for key in bullish_keys):
        return "bullish"
    return "neutral"


def map_sec_form_to_event(form: str) -> str:
    code = (form or "").upper()
    if code.startswith("S-") or code.startswith("424B") or code in {"F-1", "F-3"}:
        return "equity_offering"
    if code == "8-K":
        return "news"
    if code in {"10-K", "10-Q", "20-F", "6-K"}:
        return "financials"
    if code in {"SC 13D", "SC 13DA"}:
        return "activist_stake"
    if code in {"SC 13G", "SC 13GA"}:
        return "passive_stake"
    if code in {"FORM 4", "4", "3", "5"}:
        return "insider_trade"
    return "news"


def infer_direction_from_sec(form: str, title: str) -> str:
    code = (form or "").upper()
    lower_title = (title or "").lower()
    if code.startswith("S-") or code.startswith("424B") or "offering" in lower_title:
        return "bearish"
    if code in {"SC 13D", "SC 13DA"}:
        return "bullish"
    if code in {"SC 13G", "SC 13GA"}:
        return "neutral"
    if code in {"FORM 4", "4"}:
        if any(word in lower_title for word in ["acquisition", "purchase", "buy"]):
            return "bullish"
        if any(word in lower_title for word in ["disposition", "sale", "sell"]):
            return "bearish"
        return "neutral"
    return "neutral"


def fetch_benzinga_news(
    config: Dict[str, Any],
    api_key: str,
    can_poll: Callable[[], bool],
) -> List[Dict[str, Any]]:
    if not config.get("news_enable", True) or not api_key:
        return []
    if not can_poll():
        return []

    global _LAST_BZ_PULL
    now = time.time()
    throttle = float(config.get("news_throttle_seconds", 300))
    if now - _LAST_BZ_PULL < throttle:
        return []
    _LAST_BZ_PULL = now

    url = config.get("news_endpoint", "https://api.benzinga.com/api/v2/news")
    params = {"token": api_key, "pageSize": 20, "displayOutput": "full"}
    headers = {"accept": "application/json"}

    try:
        resp = requests.get(url, params=params, headers=headers, timeout=10)
        if resp.status_code != 200:
            return []
        data = resp.json()
        raw = (
            data.get("results")
            if isinstance(data, dict)
            else data
        )
        if isinstance(raw, list):
            items = raw
        else:
            items = []
    except Exception:
        return []

    events: List[Dict[str, Any]] = []
    for row in items:
        try:
            stocks = row.get("stocks") or []
            if stocks and isinstance(stocks[0], dict):
                ticker = stocks[0].get("name", "UNK")
            else:
                ticker = stocks[0] if stocks else "UNK"
            headline = row.get("title", "")
            created = row.get("created") or row.get("updated") or _now_utc().isoformat()
            events.append(
                {
                    "ticker": (ticker or "UNK").upper(),
                    "event_type": map_benzinga_headline(headline),
                    "direction": infer_direction(headline),
                    "severity": 4,
                    "source": "benzinga",
                    "timestamp": created,
                    "price_reaction_5m": "0%",
                    "liquidity_flag": True,
                    "social_sentiment": None,
                    "social_score": 0.0,
                    "social_volume": 0,
                    "title": headline,
                }
            )
        except Exception:
            continue
    return events


def fetch_sec_filings(
    config: Dict[str, Any],
    token: str,
    can_poll: Callable[[], bool],
) -> List[Dict[str, Any]]:
    if not config.get("sec_rss_enable", True) or not token:
        return []
    if not can_poll():
        return []

    global _LAST_SEC_PULL
    now = time.time()
    throttle = float(config.get("sec_throttle_seconds", 60))
    if now - _LAST_SEC_PULL < throttle:
        return []
    _LAST_SEC_PULL = now

    base = config.get("sec_rss_base", "https://api.sec-api.io")
    forms = ",".join(config.get("sec_rss_forms", []))
    max_items = config.get("sec_rss_max_items", 25)
    url = f"{base}/?forms={forms}&pageSize={max_items}"
    headers = {
        "Accept": "application/json",
        "Authorization": f"Bearer {token}",
    }
    params = {"token": token}

    try:
        resp = requests.get(url, headers=headers, params=params, timeout=10)
        if resp.status_code != 200:
            return []
        data = resp.json()
    except Exception:
        return []

    raw = data.get("filings") if isinstance(data, dict) else data
    if not isinstance(raw, list):
        return []

    events: List[Dict[str, Any]] = []
    for filing in raw:
        try:
            accession = (
                filing.get("accessionNo")
                or filing.get("accessionNumber")
                or filing.get("id")
                or ""
            )
            if accession:
                if accession in _SEEN_SEC:
                    continue
                _SEEN_SEC.add(accession)
            ticker = (filing.get("ticker") or filing.get("symbol") or "UNK").upper()
            form = filing.get("formType") or filing.get("form") or ""
            title = (
                filing.get("title")
                or filing.get("reportTitle")
                or filing.get("description")
                or f"{form} filing"
            )
            filed_at = (
                filing.get("filedAt")
                or filing.get("filedAtDatetime")
                or filing.get("publicationDate")
                or None
            )
            events.append(
                {
                    "ticker": ticker,
                    "event_type": map_sec_form_to_event(form),
                    "direction": infer_direction_from_sec(form, title),
                    "severity": 3,
                    "source": "sec_rss",
                    "timestamp": filed_at or _now_utc().isoformat(),
                    "price_reaction_5m": "0%",
                    "liquidity_flag": True,
                    "social_score": 0.0,
                    "social_volume": 0,
                    "title": f"{form}: {title}",
                    "sec_accession": accession,
                    "sec_form": form,
                }
            )
        except Exception:
            continue
    return events
