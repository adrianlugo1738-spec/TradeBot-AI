# Data & Telemetry Model

This document captures the relational skeleton the bot will populate using the expanded Tradier and market-data surface. Column types assume SQLite notation.

## equity_curve_daily
| column | type | description |
| --- | --- | --- |
| ts | TEXT (ISO date) | Trading day stamped at close. |
| net_liquidation_value | REAL | Cash + positions marked to market. |
| cash | REAL | Available cash balance. |
| margin_used | REAL | Margin debit at snapshot. |
| buying_power | REAL | Broker buying power at snapshot. |
| realized_pnl_day | REAL | Sum of realized trades for the day. |
| unrealized_pnl_day | REAL | MTM change across open positions. |
| max_intraday_drawdown | REAL | Worst % drop vs daily high (computed post-close). |
| updated_at | TEXT | UTC timestamp the snapshot row was written. |

## account_flows
| column | type | description |
| --- | --- | --- |
| id | INTEGER PRIMARY KEY | Row id. |
| ts | TEXT | Timestamp from Tradier history event. |
| flow_type | TEXT | deposit, withdrawal, fee, commission, dividend, interest. |
| amount | REAL | Signed amount (credits positive). |
| description | TEXT | Raw broker memo / description. |
| source_event | TEXT | Tradier event id for reconciliation. |

## positions_snapshot
| column | type | description |
| --- | --- | --- |
| snapshot_ts | TEXT | UTC timestamp for the snapshot. |
| symbol | TEXT | Tradable symbol (option symbol for derivatives). |
| underlying | TEXT | Underlier ticker if applicable. |
| qty | REAL | Signed quantity. |
| avg_price | REAL | Broker-reported average cost. |
| market_price | REAL | L1 mark used for MTM. |
| market_value | REAL | qty * market_price. |
| delta | REAL | Option delta if provided. |
| gamma | REAL | Option gamma. |
| vega | REAL | Option vega. |
| theta | REAL | Option theta. |
| sleeve | TEXT | Strategy tag (event_long, vrp, crypto, etc.). |
| source | TEXT | 'tradier' or other venue for crypto legs. |

## orders
| column | type | description |
| --- | --- | --- |
| order_id | TEXT PRIMARY KEY | Tradier order id. |
| ts_create | TEXT | Created timestamp (from response or local clock). |
| ts_last_update | TEXT | Most recent status update. |
| asset_class | TEXT | equity, option, multileg. |
| side | TEXT | buy_to_open, sell_to_close, etc. |
| order_type | TEXT | limit, market, stop, stop_limit. |
| duration | TEXT | day, gtc, etc. |
| limit_price | REAL | Limit price when present. |
| stop_price | REAL | Stop trigger when present. |
| quantity | REAL | Submitted size. |
| executed_qty | REAL | Filled size. |
| status | TEXT | open, filled, canceled, rejected, expired. |
| preview_flag | INTEGER | 1 if the request was run in preview mode first. |
| source_sleeve | TEXT | Strategy that spawned the order. |
| request_payload | TEXT | Sanitized JSON of what we sent. |
| response_payload | TEXT | Broker response payload. |
| latency_ms | REAL | Round-trip latency recorded in TradierClient. |
| venue | TEXT | Reported route/venue if available. |

## fills
| column | type | description |
| --- | --- | --- |
| fill_id | TEXT PRIMARY KEY | Locally generated id. |
| order_id | TEXT | FK -> orders.order_id. |
| ts_fill | TEXT | Fill timestamp from broker or local clock. |
| price | REAL | Execution price. |
| quantity | REAL | Quantity filled in this event. |
| commission | REAL | Commission charged. |
| fees | REAL | Regulatory/clearing fees. |
| route | TEXT | Reported route/venue. |
| slippage_vs_mid | REAL | Midpoint slippage computed at fill time. |

## trade_ledger
| column | type | description |
| --- | --- | --- |
| trade_id | TEXT PRIMARY KEY | Logical trade grouping id. |
| symbol | TEXT | Underlier symbol. |
| direction | TEXT | long_call, short_put_spread, etc. |
| size | REAL | Contracts or notional. |
| entry_ts | TEXT | Timestamp of first fill. |
| exit_ts | TEXT | Timestamp of closing fill. |
| entry_price | REAL | Weighted average entry. |
| exit_price | REAL | Weighted average exit. |
| realized_pnl | REAL | Realized outcome. |
| mae | REAL | Max adverse excursion recorded. |
| mfe | REAL | Max favorable excursion recorded. |
| holding_period_min | REAL | Minutes held. |
| return_pct | REAL | PnL as % of capital at risk. |
| sleeve | TEXT | Strategy attribution.

## option_entry_snapshot / option_exit_snapshot
| column | type | description |
| --- | --- | --- |
| snapshot_id | TEXT PRIMARY KEY | GUID per snapshot. |
| trade_id | TEXT | Links back to trade_ledger. |
| ts | TEXT | Timestamp captured. |
| symbol | TEXT | Underlier symbol. |
| underlier_price | REAL | Spot at snapshot. |
| underlier_return_1d | REAL | Prior 1-day return. |
| underlier_return_5d | REAL | Prior 5-day return. |
| realized_vol_10d | REAL | 10-day realized sigma. |
| realized_vol_20d | REAL | 20-day realized sigma. |
| option_rows | TEXT | JSON blob of near-money strikes with IV/Greeks. |
| skew_richness | REAL | IV diff between put/call wings. |
| expected_move_pct | REAL | Straddle-implied move.

## http_metrics
| column | type | description |
| --- | --- | --- |
| id | INTEGER PRIMARY KEY | Row id. |
| ts | TEXT | When the call finished. |
| method | TEXT | HTTP verb. |
| path | TEXT | Tradier endpoint path. |
| status | INTEGER | HTTP status code (NULL on exception). |
| latency_ms | REAL | Round-trip latency captured in TradierClient. |
| error | TEXT | Error string, if any. |
| retries | INTEGER | How many retries were attempted. |

These tables give the analytics/learning layer a consistent source of truth for equity curve stats, risk gates, execution quality, and option-structure context.
