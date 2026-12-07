from contextlib import closing
from decimal import Decimal, DecimalException, ROUND_UP
import hashlib
import logging
import sqlite3
from threading import Event
import time

from .ai_decision import format_ai_decision
from .binance import Futures, MODE_LABELS, as_decimal, rounded
from .clients import BinanceAPIError, Model, ServiceError, Signal
from .prior import prior_context
from .store import LEAD_OPEN_TIME_TOLERANCE_MS, Store, now_ms, utc_day


ZERO = Decimal(0)
ONE = Decimal(1)
FINAL = {"FILLED", "CANCELED", "EXPIRED", "EXPIRED_IN_MATCH", "REJECTED"}
TRADFI_AGREEMENT_REQUIRED = -4411
WAITING_FOR_MODEL = object()


def mode_status(store, accounts, *, paper_enabled=True):
    selected = store.get("execution.mode", "paper")
    mode = "仅监控" if selected == "paper" and not paper_enabled else MODE_LABELS.get(selected, selected)
    lines = [f"新开仓去向：{mode}"]
    for account in accounts:
        count = store.db.execute("SELECT COUNT(*) FROM exchange_positions WHERE mode=?", (account.mode,)).fetchone()[0]
        state = store.get(f"execution.health.{account.mode}", "等待检查")
        funds = "按子账户 USDT 权益" if account.budget is None else f"预算 {account.budget:f} USDT"
        deviation = f" · 入场价差上限 {account.entry_deviation:.2%}" if account.entry_deviation is not None else ""
        lines.append(f"{MODE_LABELS[account.mode]} · {account.strategy} · {funds}{deviation} · Bot 记录 {count} 个仓位 · {state}")
    return "\n".join(lines)


def format_exchange_order(row):
    return (f"[{MODE_LABELS[row['mode']]}] {row['symbol']} {row['side']} · {row['status']}\n"
            f"委托 {row['quantity']} · 成交 {row['executed']} @ {row['price']}\n"
            f"{row['failure'] or row['client_id']}")


def format_entry_skip(reason):
    if reason == "price moved past entry limit":
        return "价格超出入场范围"
    if reason == "target reached or below Binance minimum":
        return "已达旧版仓位目标，或本单低于币安最小下单量"
    if reason == "model deadline exceeded":
        return "AI 判决超时"
    if reason in ("entry expired, feed unavailable or route changed", "entry expired or route changed"):
        return "入场时效、信号源或交易账户检查未通过（旧版记录）"
    if reason == "lead position closed or stale entry after exit":
        return "带单员仓位已平，或该信号早于后续减仓"
    if reason == "execution route changed":
        return "执行账户已切换"
    if reason in ("trader switch pending", "trader switched"):
        return "带单员正在切换或已切换"
    if reason.startswith("AI skip:"):
        return "AI 建议跳过 · " + reason.removeprefix("AI skip:").strip()
    return reason


def choose_mode(store, accounts, mode, *, paper_enabled=True):
    if mode != "paper" and not any(account.mode == mode for account in accounts):
        return f"{MODE_LABELS[mode]}需要先在 VPS 录入密钥并验证交易权限。"
    with store.transaction():
        if store.get("execution.mode", "paper") != mode:
            store.put("execution.mode", mode)
            store.put("execution.selected_at", now_ms())
            store.db.execute("UPDATE jobs SET result='execution route changed' WHERE account IN ('demo','mainnet') "
                             "AND result IS NULL AND signal IN (SELECT identity FROM signals WHERE action='increase') "
                             "AND NOT EXISTS (SELECT 1 FROM exchange_orders o WHERE o.mode=jobs.account AND o.signal=jobs.signal)")
    if mode == "paper" and not paper_enabled:
        return "已暂停这个带单员的新开仓。已有委托和仓位继续处理。"
    return f"新开仓切换至{MODE_LABELS[mode]}。已提交委托和持仓留在原账户处理。"


class ExchangeAccount:
    def __init__(self, config, account, model_pool=None):
        self.config, self.account = config, account
        self.mode = account.mode
        self.client = Futures(self.mode, account.key, account.secret)
        self.model_pool = model_pool
        self.wake = Event()
        self.ai_task = None
        self.ai_result = None

    def _report_ai(self, store, signal, equity, decision, *, error=None, elapsed):
        if self.config.telegram:
            message = format_ai_decision(self.mode, signal, equity, decision, error, elapsed,
                                         trader=store.trader_label(signal.portfolio))
            with store.transaction():
                store.queue_ai_decision(self.mode, signal, message)

    def _model_decision(self, signal, context):
        if self.ai_result is not None and self.ai_result[0] == signal.identity:
            _, decision, error = self.ai_result
            self.ai_result = None
            if error is not None:
                raise error
            return decision
        if self.ai_task is None and self.ai_result is None:
            started = time.monotonic()
            task = self.model_pool.submit(Model(self.config.ai).decide, context)
            self.ai_task = signal, task, started, context["account_equity_usdt"]
            task.add_done_callback(lambda _: self.wake.set())
        return WAITING_FOR_MODEL

    def _check_ai_deadline(self, store, pending):
        if self.ai_result is not None and not any(s.identity == self.ai_result[0] for s, _ in pending):
            self.ai_result = None
        if self.ai_task is None:
            return pending
        signal, task, started, equity = self.ai_task
        elapsed = time.monotonic() - started
        if elapsed >= self.config.ai.timeout:
            with store.transaction():
                updated = store.db.execute("UPDATE jobs SET result=? WHERE account=? AND signal=? AND result IS NULL",
                                           ("model deadline exceeded", self.mode, signal.identity))
                if self.config.telegram and updated.rowcount:
                    message = format_ai_decision(self.mode, signal, equity, None, "模型响应超时", elapsed,
                                                 trader=store.trader_label(signal.portfolio))
                    store.queue_ai_decision(self.mode, signal, message)
            if updated.rowcount:
                logging.warning("AI deadline exceeded mode=%s symbol=%s signal=%s elapsed_seconds=%.3f task_done=%s",
                                self.mode, signal.symbol, signal.identity, elapsed, task.done())
            if task.done():
                self.ai_task = None
            return [(s, seen) for s, seen in pending if s.identity != signal.identity]
        if task.done():
            self.ai_task = None
            still_pending = any(s.identity == signal.identity for s, _ in pending)
            try:
                decision = task.result()
            except ServiceError as error:
                self._report_ai(store, signal, equity, None, error=str(error), elapsed=elapsed)
                if still_pending:
                    self.ai_result = signal.identity, None, error
            else:
                self._report_ai(store, signal, equity, decision, elapsed=elapsed)
                if still_pending:
                    self.ai_result = signal.identity, decision, None
        return pending

    def entry_blocker(self, store, signal):
        cfg = self.config
        now = now_ms()
        age = now - signal.time
        if (signal.portfolio is not None and store.active_trader() != signal.portfolio) or store.get("trader.pending"):
            return "带单员正在切换或已切换"
        if store.get("execution.mode") != self.mode or signal.time < int(store.get("execution.selected_at", 0)):
            return "执行账户已切换，或信号早于切换时间"
        if age < -5000:
            return "带单成交时间晚于服务器时间"
        if age >= cfg.max_age * 1000:
            return f"入场信号已过期 · 成交后 {age / 1000:.1f} 秒 · 上限 {cfg.max_age} 秒"
        if store.get("orders.gap"):
            return "带单成交流水存在轮询缺口"
        last_poll = int(store.get("orders.last_end", 0))
        if now - last_poll > cfg.poll_seconds * 2_000 + 15_000 or not store.get("feed_status", "").startswith("正常"):
            return "带单成交源暂不可用或最近一次轮询已过期"
        return None

    def owned(self, store):
        return {row["symbol"]: row for row in store.db.execute(
            "SELECT * FROM exchange_positions WHERE mode=?", (self.mode,))}

    def _verify_manual_reduction(self, store, position, remaining):
        symbol = position["symbol"]
        last_order = store.db.execute(
            "SELECT o.client_id,o.side,o.executed FROM exchange_orders o JOIN signals s ON s.identity=o.signal "
            "WHERE o.mode=? AND s.symbol=? AND o.time>=? AND CAST(o.executed AS REAL)>0 "
            "ORDER BY o.time DESC,o.rowid DESC LIMIT 1",
            (self.mode, symbol, position["opened"]),
        ).fetchone()
        if not last_order:
            raise ServiceError(f"{symbol} 仓位不一致，缺少可核对的 Bot 成交")
        order = self.client.signed("/fapi/v1/order", symbol=symbol, origClientOrderId=last_order["client_id"])
        if (not isinstance(order, dict) or order.get("clientOrderId") != last_order["client_id"]
                or order.get("symbol") != symbol or order.get("side") != last_order["side"]
                or order.get("positionSide") != "BOTH" or order.get("status") not in FINAL
                or type(order.get("orderId")) is not int or order["orderId"] <= 0
                or as_decimal(order.get("executedQty")) != Decimal(last_order["executed"])
                or type(order.get("updateTime")) is not int or order["updateTime"] <= 0):
            raise ServiceError(f"{symbol} 仓位不一致，最近的 Bot 委托无法核对")
        previous = store.db.execute(
            "SELECT trade_time,last_trade_id FROM exchange_manual_reductions WHERE mode=? AND symbol=? "
            "ORDER BY trade_time DESC,last_trade_id DESC LIMIT 1", (self.mode, symbol)
        ).fetchone()
        after = max((order["updateTime"], 0), tuple(previous) if previous else (0, 0))
        side = "SELL" if position["leg"] == "LONG" else "BUY"
        trades, reductions = set(), {}
        latest = after
        for trade in self.client.trades_between(symbol, after[0], now_ms()):
            cursor = trade["time"], trade["id"]
            if cursor <= after or trade["orderId"] == order["orderId"]:
                continue
            quantity = as_decimal(trade.get("qty"))
            if trade["id"] in trades or trade.get("positionSide") != "BOTH" or trade.get("side") != side or quantity <= 0:
                raise ServiceError(f"{symbol} 仓位不一致，期间存在无法归属的成交")
            trades.add(trade["id"])
            order_id = trade["orderId"]
            reductions[order_id] = reductions.get(order_id, ZERO) + quantity
            latest = max(latest, cursor)
        if sum(reductions.values(), ZERO) != Decimal(position["quantity"]) - remaining:
            raise ServiceError(f"{symbol} 仓位不一致，成交数量无法解释实际差额")
        for order_id, quantity in reductions.items():
            external = self.client.signed("/fapi/v1/order", symbol=symbol, orderId=order_id)
            client_id = external.get("clientOrderId") if isinstance(external, dict) else None
            reduce_only = external.get("reduceOnly") if isinstance(external, dict) else None
            if (not isinstance(client_id, str) or not client_id or client_id.startswith("ft-")
                    or external.get("orderId") != order_id or external.get("symbol") != symbol
                    or external.get("side") != side or external.get("positionSide") != "BOTH"
                    or (reduce_only is not True and reduce_only != "true")
                    or as_decimal(external.get("executedQty")) < quantity):
                raise ServiceError(f"{symbol} 仓位不一致，无法确认外部委托仅减仓")
        return (*latest, ",".join(map(str, sorted(reductions))))

    def _reconcile_positions(self, store, owned, positions):
        for symbol, pos in positions.items():
            position = owned.get(symbol)
            signed_qty = as_decimal(pos["positionAmt"])
            if (not position or pos.get("positionSide") != "BOTH" or abs(signed_qty) > Decimal(position["quantity"])
                    or (signed_qty > 0) != (position["leg"] == "LONG")):
                raise ServiceError(f"{symbol} 币安仓位与 Bot 记录不一致，请检查账户")

        adjustments = []
        for symbol, position in owned.items():
            remaining = abs(as_decimal(positions[symbol]["positionAmt"])) if symbol in positions else ZERO
            if remaining < Decimal(position["quantity"]):
                evidence = self._verify_manual_reduction(store, position, remaining)
                adjustments.append((position, remaining, evidence))
        if not adjustments:
            return owned
        refreshed = {row["symbol"]: (row.get("positionSide"), as_decimal(row["positionAmt"]))
                     for row in self.client.position_risk() if as_decimal(row["positionAmt"])}
        if refreshed != {symbol: (row.get("positionSide"), as_decimal(row["positionAmt"]))
                         for symbol, row in positions.items()}:
            raise ServiceError("核对外部减仓期间币安仓位发生变化，稍后重试")
        with store.transaction():
            current = self.owned(store)
            for position, remaining, (trade_time, trade_id, order_ids) in adjustments:
                symbol = position["symbol"]
                if current.get(symbol) != position:
                    raise ServiceError(f"{symbol} 账本在核对期间发生变化，稍后重试")
                store.db.execute("INSERT INTO exchange_manual_reductions VALUES (?,?,?,?,?,?,?,?)",
                                 (self.mode, symbol, trade_id, trade_time, position["quantity"], str(remaining),
                                  order_ids, now_ms()))
                if remaining:
                    store.db.execute("UPDATE exchange_positions SET quantity=? WHERE mode=? AND symbol=?",
                                     (str(remaining), self.mode, symbol))
                else:
                    store.db.execute("DELETE FROM exchange_positions WHERE mode=? AND symbol=?", (self.mode, symbol))
        for position, remaining, _ in adjustments:
            logging.info("External reduction reconciled mode=%s symbol=%s before=%s after=%s",
                         self.mode, position["symbol"], position["quantity"], remaining)
        return self.owned(store)

    def _complete(self, store, order, response):
        state = response["status"]
        if state not in FINAL:
            return False
        if (response.get("clientOrderId") != order["client_id"] or response.get("symbol") != order["symbol"]
                or response.get("side") != order["side"]):
            raise ServiceError("Binance order response does not match the submitted order")
        qty, price = as_decimal(response["executedQty"]), as_decimal(response["avgPrice"])
        if (not 0 <= qty <= Decimal(order["quantity"]) or (qty > 0 and price <= 0)
                or (state == "FILLED" and qty != Decimal(order["quantity"]))):
            raise ServiceError("Binance order returned an invalid executed quantity or price")
        with store.transaction():
            result = store.db.execute("UPDATE exchange_orders SET status=?,executed=?,price=?,failure=NULL "
                                      "WHERE client_id=? AND status='CHECKING'", (state, str(qty), str(price), order["client_id"]))
            if not result.rowcount:
                return True
            owned = self.owned(store).get(order["symbol"])
            if qty and order["action"] == "increase":
                old_qty = Decimal(owned["quantity"]) if owned else ZERO
                lead_qty = Decimal(owned["lead_quantity"]) if owned else ZERO
                store.db.execute("INSERT OR REPLACE INTO exchange_positions VALUES (?,?,?,?,?,?,?,?)", (
                    self.mode, order["symbol"], order["leg"], str(old_qty + qty),
                    owned["opened"] if owned else order["signal_time"], order["signal_time"],
                    order["signal"], str(lead_qty + Decimal(order["lead_qty"])),
                ))
            elif qty and owned:
                remaining = Decimal(owned["quantity"]) - qty
                if remaining > 0:
                    lead_qty = Decimal(owned["lead_quantity"])
                    if order["action"] == "decrease":
                        lead_qty = max(ZERO, lead_qty - Decimal(order["lead_qty"]) * qty / Decimal(order["quantity"]))
                    store.db.execute("UPDATE exchange_positions SET quantity=?,lead_quantity=? WHERE mode=? AND symbol=?",
                                     (str(remaining), str(lead_qty), self.mode, order["symbol"]))
                else:
                    store.db.execute("DELETE FROM exchange_positions WHERE mode=? AND symbol=?", (self.mode, order["symbol"]))
            if order["action"] != "close" or not owned or qty == Decimal(owned["quantity"]):
                store.db.execute("UPDATE jobs SET result=? WHERE account=? AND signal=?",
                                 (f"Binance {state} · {qty:f}", self.mode, order["signal"]))
        return True

    def reconcile(self, store):
        orders = store.db.execute(
            "SELECT o.*, s.symbol,s.leg,s.time AS signal_time,s.quantity AS lead_qty "
            "FROM exchange_orders o JOIN signals s ON s.identity=o.signal "
            "WHERE o.mode=? AND o.status='CHECKING' ORDER BY o.time", (self.mode,),
        ).fetchall()
        for order in orders:
            try:
                response = self.client.signed("/fapi/v1/order", symbol=order["symbol"], origClientOrderId=order["client_id"])
            except BinanceAPIError as error:
                if error.code == -2013:
                    raise ServiceError(f"等待核对委托 {order['client_id']}，此账户暂停提交新委托") from None
                raise
            if not self._complete(store, order, response):
                raise ServiceError(f"等待币安确认委托 {order['client_id']}")

    def _submit(self, store, signal, quantity, leverage, price=None):
        action = signal.action
        entry = action == "increase"
        side = "BUY" if (signal.leg == "LONG") == entry else "SELL"
        with store.transaction():
            if entry:
                job = store.db.execute("SELECT result FROM jobs WHERE account=? AND signal=?",
                                       (self.mode, signal.identity)).fetchone()
                if not job or job[0] is not None:
                    return
                if blocker := self.entry_blocker(store, signal):
                    store.done(self.mode, signal, blocker)
                    return
            attempt = store.db.execute("SELECT COUNT(*) FROM exchange_orders WHERE mode=? AND signal=?",
                                       (self.mode, signal.identity)).fetchone()[0]
            identity = hashlib.sha256(f"{self.mode}:{signal.identity}:{action}:{attempt}".encode()).hexdigest()
            client_id = "ft-" + identity[:30]
            store.db.execute("INSERT INTO exchange_orders(client_id,mode,signal,side,quantity,leverage,time,action) "
                             "VALUES (?,?,?,?,?,?,?,?)",
                             (client_id, self.mode, signal.identity, side, str(quantity), leverage, now_ms(), action))
        params = {"symbol": signal.symbol, "side": side, "type": "LIMIT" if entry else "MARKET",
                  "quantity": format(quantity, "f"), "newClientOrderId": client_id, "newOrderRespType": "RESULT"}
        if entry:
            params.update(price=format(price, "f"), timeInForce="IOC")
        else:
            params["reduceOnly"] = "true"
        try:
            response = self.client.signed("/fapi/v1/order", "POST", **params)
        except BinanceAPIError as error:
            # A generic timeout, duplicate ID, or upstream failure needs an order lookup.
            if error.code not in {-1013, -1021, -1022, -1100, -1102, -1111, -1116, -1121, -2014, -2015,
                                  -2019, -2022, -2027, -4003, -4004, -4005, -4014, -4023, -4061, -4164,
                                  TRADFI_AGREEMENT_REQUIRED}:
                raise
            failure = str(error)
            if error.code == TRADFI_AGREEMENT_REQUIRED:
                failure += " · 请在下单账户接受币安 TradFi 永续合约协议"
            with store.transaction():
                store.db.execute("UPDATE exchange_orders SET status='REJECTED',failure=? WHERE client_id=?",
                                 (failure, client_id))
                if action != "close":
                    store.done(self.mode, signal, failure)
            if not entry:
                raise ServiceError(f"退出委托被拒绝，稍后重试。{failure}") from None
            return
        self._complete(store, {"client_id": client_id, "signal": signal.identity, "symbol": signal.symbol,
                               "leg": signal.leg, "lead_qty": signal.quantity, "signal_time": signal.time,
                               "side": side, "quantity": quantity, "action": action}, response)

    def _stop_signal(self, store, position, action, when):
        identity = f"{action}:{self.mode}:{position['entry_signal']}:{when}"
        signal = Signal(identity, when, position["symbol"], position["leg"], action, ZERO, ZERO)
        store.ingest([signal], (), when)
        return signal

    def _exit(self, store, signal, position, rules, fraction, leverage):
        lot = rules["MARKET_LOT_SIZE"]
        step = as_decimal(lot["stepSize"]) or as_decimal(rules["LOT_SIZE"]["stepSize"])
        quantity = rounded(min(Decimal(position["quantity"]) * fraction, as_decimal(lot["maxQty"])),
                           step)
        if quantity <= 0 or quantity < as_decimal(lot["minQty"]):
            return "exit quantity below Binance minimum"
        self._submit(store, signal, quantity, leverage)
        return None

    def _entry(self, store, signal, asset, positions, owned, wallet, equity, daily):
        cfg = self.config
        limited = cfg.position_limits_enabled(self.account.strategy)
        bid, ask = self.client.quote(signal.symbol)
        is_long = signal.leg == "LONG"
        rules = self.client.filters(signal.symbol)
        tick = as_decimal(rules["PRICE_FILTER"]["tickSize"])
        deviation = self.account.entry_deviation
        if deviation is None:
            deviation = cfg.deviation
        limit = signal.price * (ONE + deviation if is_long else ONE - deviation)
        limit = rounded(limit, tick) if is_long else rounded(limit, tick, ROUND_UP)
        if not limit or (is_long and ask > limit) or (not is_long and bid < limit):
            return (f"价格超出入场范围 · 带单成交价 {signal.price:f} · "
                    f"可成交报价 {ask if is_long else bid:f} · 限价 {limit:f}")
        current = positions.get(signal.symbol)
        if current and (signal.symbol not in owned or owned[signal.symbol]["leg"] != signal.leg):
            return "existing opposite or unowned position"
        gross = sum((abs(as_decimal(row["notional"])) for row in positions.values()), ZERO)
        margin = sum((as_decimal(row["initialMargin"]) for row in positions.values()), ZERO)
        notional = abs(as_decimal(current["notional"])) if current else ZERO
        if equity <= 0:
            return "account equity not positive"
        if daily and cfg.protective_exits_enabled:
            return "daily loss guard"
        exchange_floor = as_decimal(rules["MIN_NOTIONAL"]["notional"])
        floor = max(cfg.minimum, exchange_floor)
        available = as_decimal(asset["availableBalance"])
        maximum = cfg.max_leverage
        account_maximum = self.account.max_initial_leverage if not current else None
        if self.account.strategy == "ai":
            sizing = cfg.sizing_context("ai")
            if not limited or account_maximum is not None:
                exchange_rules = self.client.leverage_brackets(signal.symbol)
                bracket_maximum = max(row["initialLeverage"] for row in exchange_rules["brackets"])
                maximum = min(maximum, bracket_maximum) if limited else bracket_maximum
                sizing.update(max_leverage_source="Binance account/symbol leverage brackets",
                              exchange_notional_leverage_brackets=exchange_rules)
            if account_maximum is not None:
                maximum = min(maximum, account_maximum)
                sizing.update(account_max_initial_leverage=account_maximum,
                              max_leverage_source="account cap and any stricter symbol or strategy limit")
            sizing["max_leverage"] = maximum
            context = {**cfg.ai_trader_context(signal.portfolio),
                       **prior_context(store, signal.portfolio or store.active_trader(), now_ms(), symbol=signal.symbol),
                       **sizing,
                       "symbol": signal.symbol, "direction": signal.leg, "lead_reported_qty": signal.quantity,
                       "lead_execution_price": signal.price, "signal_age_seconds": (now_ms() - signal.time) // 1000,
                       "bid": bid, "ask": ask, "account_equity_usdt": equity, "current_side_notional_usdt": notional,
                       "minimum_order_notional_usdt": floor,
                       "gross_notional_usdt": gross, "estimated_margin_usdt": margin,
                       "available_balance_usdt": available,
                       "exit_policy": cfg.exit_policy,
                       "existing_leverage_policy": "retain the existing contract leverage for additions"}
            decision = self._model_decision(signal, context)
            if decision is WAITING_FOR_MODEL:
                return WAITING_FOR_MODEL
            fraction, leverage, reason = decision
            if not fraction:
                return f"AI skip: {reason}"
        else:
            fraction, leverage = cfg.fixed_margin * cfg.fixed_leverage, cfg.fixed_leverage
            if account_maximum is not None:
                maximum = min(maximum, account_maximum)
        if limited:
            fraction = min(fraction, cfg.order_limit)
        exchange_cap = None
        if current:
            info = self.client.signed("/fapi/v1/symbolConfig", symbol=signal.symbol)
            info = next(row for row in info if row["symbol"] == signal.symbol)
            leverage = int(info["leverage"])
            if not limited:
                exchange_cap = as_decimal(info.get("maxNotionalValue"))
                if exchange_cap <= 0:
                    raise ServiceError("Binance contract notional limit unavailable")
        leverage = min(leverage, maximum) if limited and not current else leverage
        if not 1 <= leverage <= maximum:
            if account_maximum is not None:
                return f"新仓杠杆 {leverage} 倍超出允许范围 1–{maximum} 倍"
            return "existing contract leverage exceeds cap" if limited else "杠杆超出币安合约允许范围"
        lot = rules["LOT_SIZE"]
        risk_price = max(limit, ask)
        if limited:
            desired = min(equity * fraction, equity * cfg.symbol_limit - notional,
                          equity * cfg.gross_limit - gross, (equity * cfg.margin_limit - margin) * leverage,
                          min(wallet, available) * leverage)
        else:
            desired = min(equity * fraction, available / (ONE / leverage + cfg.fee))
            if exchange_cap is not None:
                desired = min(desired, exchange_cap - notional)
        quantity = rounded(min(desired / risk_price, as_decimal(lot["maxQty"])), as_decimal(lot["stepSize"]))
        estimated = quantity * min(limit, bid)
        if quantity < as_decimal(lot["minQty"]) or estimated < floor:
            return (f"本单金额或数量低于门槛 · 可用余额 {available:.4f} USDT · 本单约 {max(ZERO, estimated):.4f} USDT"
                    f" · Bot 门槛 {cfg.minimum:f} USDT · 币安门槛 {exchange_floor:f} USDT"
                    f" · 本单数量 {max(ZERO, quantity):f} · 币安最小数量 {lot['minQty']}")
        if not current:
            if blocker := self.entry_blocker(store, signal):
                return blocker
            result = self.client.signed("/fapi/v1/leverage", "POST", symbol=signal.symbol, leverage=leverage)
            if int(result["leverage"]) != leverage:
                return "Binance leverage or notional limit"
            exchange_cap = as_decimal(result["maxNotionalValue"])
            if exchange_cap <= 0:
                raise ServiceError("Binance contract notional limit unavailable")
            if limited and quantity * risk_price > exchange_cap:
                return "Binance leverage or notional limit"
            if not limited:
                quantity = min(quantity, rounded(exchange_cap / risk_price, as_decimal(lot["stepSize"])))
                if quantity < as_decimal(lot["minQty"]) or quantity * min(limit, bid) < floor:
                    return "Binance notional headroom below minimum order"
        self._submit(store, signal, quantity, leverage, limit)
        return None

    def tick(self, store):
        self.reconcile(store)
        pending, owned = store.pending(self.mode), self.owned(store)
        pending = self._check_ai_deadline(store, pending)
        if not self.config.protective_exits_enabled:
            with store.transaction():
                for signal, _ in pending:
                    if signal.action not in ("increase", "decrease", "close"):
                        store.done(self.mode, signal, "autonomous exit disabled by leader-only policy")
            pending = [(signal, seen) for signal, seen in pending if signal.action in ("increase", "decrease", "close")]
        if not pending and not owned:
            return
        if not owned:
            with store.transaction():
                for signal, _seen in pending:
                    if signal.action != "increase":
                        store.done(self.mode, signal, "no owned position")
            pending = [(signal, seen) for signal, seen in pending if signal.action == "increase"]
            if not pending:
                return
        self.client.check_mode()
        asset, raw_positions = self.client.account()
        positions = {row["symbol"]: row for row in raw_positions if as_decimal(row["positionAmt"])}
        owned = self._reconcile_positions(store, owned, positions)
        wallet = as_decimal(asset["walletBalance"])
        equity = wallet + as_decimal(asset["unrealizedProfit"])
        budget = self.account.budget
        with store.transaction():
            if budget is not None:
                basis_key = f"execution.wallet_basis.{self.mode}"
                if store.get(basis_key) is None:
                    store.put(basis_key, max(ZERO, wallet - budget))
                equity = min(budget, equity - Decimal(store.get(basis_key)))
            daily = False
            if self.config.protective_exits_enabled:
                # Keep full-wallet and older budget-based loss baselines separate.
                basis = self.mode if budget is not None else f"{self.mode}.wallet"
                daily_key = f"execution.daily.{basis}.{utc_day(now_ms())}"
                day_start = Decimal(store.get(daily_key, equity))
                if store.get(daily_key) is None:
                    store.put(daily_key, equity)
                guard_key = daily_key + ".tripped"
                daily = store.get(guard_key) is not None or equity <= day_start * (ONE - self.config.daily_loss)
                if daily:
                    store.put(guard_key, 1)
        if self.config.protective_exits_enabled:
            for symbol, position in owned.items():
                pos = positions[symbol]
                entry = as_decimal(pos["entryPrice"])
                mark = as_decimal(pos["markPrice"])
                if mark <= 0 or entry <= 0:
                    raise ServiceError(f"Binance position mark or entry price invalid for {symbol}")
                adverse = (entry - mark if position["leg"] == "LONG" else mark - entry) / entry
                if daily or adverse >= self.config.position_stop:
                    signal = self._stop_signal(store, position, "daily_stop" if daily else "position_stop", now_ms())
                    self._exit(store, signal, position, self.client.filters(symbol), ONE, 0)
                    return
        awaiting_reductions = set()
        for signal, seen in pending:
            position = owned.get(signal.symbol)
            if signal.action == "increase":
                blocker = self.entry_blocker(store, signal)
                if (signal.symbol, signal.leg) in awaiting_reductions and blocker is None:
                    continue
                closed = store.has_source_close(signal)
                source_exits = " AND o.action IN ('decrease','close')" if not self.config.protective_exits_enabled else ""
                newest = store.db.execute("SELECT MAX(s.time) FROM exchange_orders o JOIN signals s ON s.identity=o.signal "
                                          "WHERE o.mode=? AND s.portfolio=? AND s.symbol=? "
                                          "AND o.action<>'increase' AND o.executed<>'0'" + source_exits,
                                          (self.mode, signal.portfolio or store.active_trader(), signal.symbol)).fetchone()[0]
                if blocker:
                    result = blocker
                elif closed or (newest is not None and signal.time <= newest):
                    result = "lead position closed or stale entry after exit"
                else:
                    try:
                        result = self._entry(store, signal, asset, positions, owned, wallet, equity, daily)
                    except ServiceError as error:
                        # If submission was reserved, its exchange state must be checked before any other order.
                        if store.db.execute("SELECT 1 FROM exchange_orders WHERE mode=? AND signal=? AND status='CHECKING'",
                                            (self.mode, signal.identity)).fetchone():
                            raise
                        result = str(error)
            elif (not position or position["leg"] != signal.leg or signal.time < position["last_entry"]
                  or (signal.action == "close" and signal.opened > position["opened"] + LEAD_OPEN_TIME_TOLERANCE_MS)):
                result = "no matching Binance position"
            else:
                if signal.action == "close":
                    fraction = ONE
                elif store.has_source_close(signal):
                    with store.transaction():
                        store.done(self.mode, signal, "superseded by confirmed leader close")
                    continue
                else:
                    fraction = store.source_reduction_fraction(signal, position["opened"])
                    if fraction is None or (signal.symbol, signal.leg) in awaiting_reductions:
                        awaiting_reductions.add((signal.symbol, signal.leg))
                        continue
                result = self._exit(store, signal, position, self.client.filters(signal.symbol), fraction, 0)
            if result is WAITING_FOR_MODEL:
                continue
            if result is None:
                return
            if signal.action == "increase":
                logging.info("Follow skipped mode=%s symbol=%s side=%s order_update_ms=%d "
                             "after_detection_ms=%d reason=%s",
                             self.mode, signal.symbol, signal.leg, signal.time, now_ms() - seen, result)
            with store.transaction():
                store.done(self.mode, signal, result)
            if self.ai_result is not None and self.ai_result[0] == signal.identity:
                self.ai_result = None


    def serve(self, stop):
        cfg = self.config
        store = Store(cfg.database, cfg.portfolio, cfg.starting, ())
        with closing(store.db):
            while not stop.is_set():
                state, delay = "就绪", 5
                self.wake.clear()
                try:
                    self.tick(store)
                except (ServiceError, ValueError, KeyError, TypeError, DecimalException, StopIteration, sqlite3.Error) as error:
                    state = str(error) if isinstance(error, ServiceError) else "暂时无法核对账户或委托数据"
                    delay = 15
                try:
                    key = f"execution.health.{self.mode}"
                    if store.get(key) != state:
                        with store.transaction():
                            store.put(key, state)
                        if delay == 15:
                            logging.warning("Binance %s execution: %s", self.mode, state)
                except sqlite3.OperationalError:
                    logging.warning("Could not update Binance %s execution status", self.mode)
                if not stop.is_set():
                    if delay == 5:
                        self.wake.wait(delay)
                    else:
                        stop.wait(delay)
