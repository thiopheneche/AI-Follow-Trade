from argparse import ArgumentTypeError
from contextlib import ExitStack
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import logging
import sqlite3
import time

from probe import ProbeError, portfolio_id

from .binance import BASE_URLS, Futures, MODE_LABELS, as_decimal
from .clients import BinanceFeed, ServiceError, request_json
from .execution import choose_mode, format_entry_skip, format_exchange_order, mode_status
from .history import trade_history
from .pnl import pnl_report
from .store import Store, now_ms


UTC_PLUS_8 = timezone(timedelta(hours=8))
PUSH_BATCH_SIZE = 12
COMMAND_MAX_AGE_MS = 300_000
TRADER_PREVIEW_MS = 300_000
MODE_COMMANDS = {"/paper": "paper", "/demo": "demo", "/live": "mainnet"}
FOLLOWER_COMMANDS = {"/status", "/mode", "/positions", "/pnl", "/history", "/orders", *MODE_COMMANDS}
COMMAND_HELP = (
    "Bot 操作指令\n"
    "/func · /help · /start  查看指令列表\n"
    "/status  查看运行状态和币安 Demo／实盘仓位\n"
    "/pnl  查看币安账户权益、浮动盈亏和今日净盈亏 · /pnl paper 查本地盘\n"
    "/history [exchange|all|paper|demo|live] [页码]  查看逐单成交和盈亏\n"
    "/positions  查看币安仓位 · /positions paper 查本地盘\n"
    "/trades  查看最近的本地模拟成交\n"
    "/orders  查看最近的币安委托及跟单跳过原因\n"
    "/trader  查看或切换目标带单员 · /trader <ID> · /trader cancel\n"
    "/followers  查看并行跟踪的带单员 · /status @名称 查看指定账户\n"
    "/mode  查看新开仓去向和已绑定的币安账户\n\n"
    "切换新开仓去向\n"
    "/paper  本地模拟\n"
    "/demo  币安 Demo（虚拟资金）\n"
    "/live  币安正式账户（真实资金）\n"
    "/live @名称  开启该带单员的实盘 · /demo @名称 开启该带单员的 Demo\n"
    "/paper @名称  暂停该带单员新开仓\n\n"
    "已提交委托和已有持仓继续在原账户处理。"
)


def format_fill(row):
    return (
        f"[模拟/{row['account']}] {row['symbol']} {row['leg']} {row['action']} "
        f"{Decimal(row['qty']):.8g} @ {Decimal(row['price']):.8g}\n"
        f"{row['leverage']}x · 手续费 {Decimal(row['fee']):.4f} USDT · "
        f"平仓盈亏 {Decimal(row['realized']):+.2f} USDT\n{row['reason']}"
    )


def format_lead_fill(row, trader):
    direction = {"LONG": "多头", "SHORT": "空头"}[row["leg"]]
    action = {"increase": "开仓/加仓", "decrease": "减仓/平仓"}[row["action"]]
    updated, seen = (datetime.fromtimestamp(row[key] / 1000, UTC_PLUS_8).strftime("%m-%d %H:%M:%S")
                     for key in ("time", "first_seen"))
    return (
        f"[带单员成交] {row['symbol']} {direction}{action}\n"
        f"带单员 {trader}\n"
        f"成交数量 {row['quantity']} · 均价 {row['price']}\n"
        f"订单更新 {updated} · 检测到 {seen}（UTC+8）"
    )


def format_skipped_entry(row):
    label = MODE_LABELS[row["account"]]
    direction = {"LONG": "做多", "SHORT": "做空"}[row["leg"]]
    updated, seen = (datetime.fromtimestamp(row[key] / 1000, UTC_PLUS_8).strftime("%m-%d %H:%M:%S")
                     for key in ("time", "first_seen"))
    return (f"[{label}] {row['symbol']} {direction} · 未下单\n"
            f"带单成交 {updated} · 检测 {seen}（UTC+8）\n{format_entry_skip(row['result'])}")


def recent_exchange_results(store):
    orders = store.db.execute(
        "SELECT o.*,s.symbol FROM exchange_orders o JOIN signals s ON s.identity=o.signal "
        "ORDER BY o.time DESC, o.rowid DESC LIMIT 8",
    )
    results = [(row["time"], format_exchange_order(row)) for row in orders]
    skipped = store.db.execute(
        "SELECT j.account,j.result,s.symbol,s.leg,s.time,s.first_seen FROM jobs j JOIN signals s ON s.identity=j.signal "
        "WHERE j.account IN ('demo','mainnet') AND j.result IS NOT NULL AND s.action='increase' "
        "AND NOT EXISTS (SELECT 1 FROM exchange_orders o WHERE o.mode=j.account AND o.signal=j.signal) "
        "ORDER BY s.first_seen DESC, s.time DESC LIMIT 8"
    )
    results.extend((row["first_seen"], format_skipped_entry(row)) for row in skipped)
    return "\n\n".join(msg for _, msg in sorted(results, key=lambda item: item[0], reverse=True)[:8]) or "暂无币安委托"


def format_binance_position(row, quantity, side, tracked):
    symbol = row["symbol"]
    direction = "多" if side == "LONG" else "空"
    record = tracked.get(symbol)
    if record is None:
        match = "无 Bot 跟单记录"
    elif row["positionSide"] == "BOTH" and side == record["leg"] and abs(quantity) == as_decimal(record["quantity"]):
        match = "与 Bot 记录一致"
    else:
        match = "与 Bot 记录有差异"
    values = []
    for key, label in (("entryPrice", "均价"), ("markPrice", "标记价")):
        if row.get(key) is not None:
            values.append(f"{label} {as_decimal(row[key]):.8g}")
    if row.get("unRealizedProfit") is not None:
        asset = row.get("marginAsset") or ""
        values.append(f"浮盈亏 {as_decimal(row['unRealizedProfit']):+.4f} {asset}".rstrip())
    return " · ".join([f"{symbol} {direction} 数量 {abs(quantity):.8g}", *values, match])


def binance_position_status(store, accounts):
    configured = {account.mode: account for account in accounts}
    sections = []
    for mode in BASE_URLS:
        label = f"【{MODE_LABELS[mode]}仓位】"
        account = configured.get(mode)
        if account is None:
            sections.append(f"{label} 未绑定")
            continue
        tracked = {row["symbol"]: row for row in store.db.execute(
            "SELECT symbol, leg, quantity FROM exchange_positions WHERE mode=? ORDER BY symbol", (mode,),
        )}
        rows = []
        actual_symbols = set()
        try:
            for position in Futures(mode, account.key, account.secret).position_risk():
                quantity = as_decimal(position["positionAmt"])
                if not quantity:
                    continue
                side = position["positionSide"]
                if side == "BOTH":
                    side = "LONG" if quantity > 0 else "SHORT"
                symbol = position["symbol"]
                if side not in ("LONG", "SHORT") or not isinstance(symbol, str) or not symbol:
                    raise ServiceError("币安返回了无效的仓位数据")
                rows.append(format_binance_position(position, quantity, side, tracked))
                actual_symbols.add(symbol)
        except (ServiceError, TypeError, KeyError) as error:
            detail = str(error) if isinstance(error, ServiceError) else "币安返回了无效的仓位数据"
            sections.append(f"{label} 查询失败 · {detail}\nBot 记录 {len(tracked)} 个仓位")
            continue
        lines = [f"{label} 币安返回 {len(rows)} 个持仓，Bot 记录 {len(tracked)} 个",
                 *(sorted(rows) or ["空仓"])]
        lines.extend(f"{symbol} · Bot 有跟单记录，币安未返回持仓" for symbol in sorted(tracked.keys() - actual_symbols))
        sections.append("\n".join(lines))
    return "\n\n".join(sections)


class Telegram:
    def __init__(self, config, *, risk_config=None):
        self.config = config
        self.risk_config = risk_config
        self.next_send = 0

    def call(self, method, body, timeout=8):
        result = request_json("Telegram", f"https://api.telegram.org/bot{self.config.token}/{method}",
                              body=body, timeout=timeout)
        if not isinstance(result, dict) or result.get("ok") is not True:
            raise ServiceError("Telegram: API rejected request")
        return result.get("result")

    def send(self, message):
        time.sleep(max(0, self.next_send - time.monotonic()))
        self.next_send = time.monotonic() + 1
        self.call("sendMessage", {"chat_id": self.config.chat_id, "text": message[:4000]})

    def send_reply(self, message):
        # Each Python character can take two UTF-16 units in Telegram.
        limit = 2000
        while len(message) > limit:
            split = message.rfind("\n", 0, limit)
            split = split if split > 0 else limit
            self.send(message[:split])
            message = message[split:].lstrip("\n")
        if message:
            self.send(message)

    def push_lead_fills(self, store, stop):
        pending = store.db.execute(
            "SELECT s.* FROM telegram_lead_fills q JOIN signals s ON s.identity = q.signal "
            "ORDER BY q.rowid LIMIT ?", (PUSH_BATCH_SIZE,),
        ).fetchall()
        for row in pending:
            if stop.is_set():
                break
            portfolio = row["portfolio"]
            label = self.resolve_trader_label(store, portfolio)
            self.send(format_lead_fill(row, label))
            with store.transaction():
                store.db.execute("DELETE FROM telegram_lead_fills WHERE signal = ?", (row["identity"],))
        return len(pending) == PUSH_BATCH_SIZE

    def push_exchange_orders(self, store, stop, prefix=""):
        pending = store.db.execute(
            "SELECT o.*,s.symbol,s.portfolio FROM exchange_orders o JOIN signals s ON s.identity=o.signal "
            "WHERE o.notified=0 AND o.status<>'CHECKING' ORDER BY o.rowid LIMIT ?", (PUSH_BATCH_SIZE,),
        ).fetchall()
        for row in pending:
            if stop.is_set():
                return False
            trader = f"{store.trader_label(row['portfolio'])}\n" if prefix and row["portfolio"] else ""
            self.send(prefix + trader + format_exchange_order(row))
            with store.transaction():
                store.db.execute("UPDATE exchange_orders SET notified=1 WHERE client_id=?", (row["client_id"],))
        return len(pending) == PUSH_BATCH_SIZE

    def push_entry_skips(self, store, stop, prefix=""):
        pending = store.db.execute(
            "SELECT q.account,q.signal,j.result,s.symbol,s.leg,s.time,s.first_seen,s.portfolio FROM telegram_entry_skips q "
            "JOIN jobs j ON j.account=q.account AND j.signal=q.signal JOIN signals s ON s.identity=q.signal "
            "ORDER BY q.rowid LIMIT ?", (PUSH_BATCH_SIZE,),
        ).fetchall()
        for row in pending:
            if stop.is_set():
                return False
            trader = f"{store.trader_label(row['portfolio'])}\n" if prefix and row["portfolio"] else ""
            self.send(prefix + trader + format_skipped_entry(row))
            with store.transaction():
                store.db.execute("DELETE FROM telegram_entry_skips WHERE account=? AND signal=?",
                                 (row["account"], row["signal"]))
        return len(pending) == PUSH_BATCH_SIZE

    def push_ai_decisions(self, store, stop, prefix=""):
        pending = store.db.execute("SELECT account,signal,message FROM telegram_ai_decisions "
                                   "WHERE account IN ('demo','mainnet') ORDER BY rowid LIMIT ?",
                                   (PUSH_BATCH_SIZE,)).fetchall()
        for row in pending:
            if stop.is_set():
                break
            self.send(prefix + row["message"])
            with store.transaction():
                store.db.execute("DELETE FROM telegram_ai_decisions WHERE account=? AND signal=?",
                                 (row["account"], row["signal"]))
        return len(pending) == PUSH_BATCH_SIZE

    def push_trader_notification(self, store):
        message = store.get("trader.notification")
        if message:
            self.send(message)
            with store.transaction():
                store.db.execute("DELETE FROM settings WHERE key='trader.notification' AND value=?", (message,))

    @staticmethod
    def resolve_trader_label(store, portfolio):
        if portfolio is None:
            return None
        if not store.trader_name(portfolio):
            retry_key = f"trader.name_retry.{portfolio}"
            now = now_ms()
            if now < int(store.get(retry_key, 0)):
                return store.trader_label(portfolio)
            try:
                name = BinanceFeed(portfolio).trader_name()
            except ProbeError:
                name = None
            with store.transaction():
                if name and name != portfolio:
                    store.put(f"trader.name.{portfolio}", name)
                    store.db.execute("DELETE FROM settings WHERE key=?", (retry_key,))
                else:
                    store.put(retry_key, now + COMMAND_MAX_AGE_MS)
        return store.trader_label(portfolio)

    @staticmethod
    def trader_status(store):
        current = store.active_trader()
        label = Telegram.resolve_trader_label(store, current)
        if current != store.active_trader():
            current = store.active_trader()
            label = store.trader_label(current)
        lines = [f"目标带单员 {label}" if label != current else f"目标带单员 · 昵称暂不可用（{current}）"]
        if pending := store.get("trader.pending"):
            target = store.get("trader.pending_name", pending)
            paper, exchange, checking = store.trader_switch_blockers()
            lines.append(f"待切换至 {target}（{pending}）")
            lines.append(f"旧仓位 · 本地 {paper} · 币安 {exchange} · 待核对委托 {checking}")
        return "\n".join(lines)

    @staticmethod
    def request_trader(store, target):
        if target == store.active_trader():
            return Telegram.trader_status(store)
        if target == store.get("trader.pending"):
            return Telegram.trader_status(store)
        feed = BinanceFeed(target)
        try:
            name = feed.trader_name(require_active=True)
            end = now_ms()
            recent = feed.orders(end - TRADER_PREVIEW_MS, end)
            list(feed.closures())
        except ProbeError as error:
            return f"币安暂无法验证该组合或公开交易记录 · {error}"
        if not store.request_trader(target, name):
            return Telegram.trader_status(store)
        queued = (f"已提交切换 · {name}（{target}）\n"
                  "旧仓位结清且委托核对完后会自动切换，再开始跟踪新成交。可用 /trader cancel 取消等待。")
        if not recent:
            queued += "\n币安未返回该组合最近 5 分钟的成交。"
        return queued

    def handle_message(self, store, accounts, execution, text, sent_at, *, follower=None, reserved_traders=None):
        parts = text.split(maxsplit=1)
        command = parts[0].split("@", 1)[0].lower() if parts else ""
        argument = parts[1].strip() if len(parts) == 2 else ""
        now = now_ms()
        waiting = follower is None and now <= int(store.get("telegram.trader_input_until", 0))
        taking_input = waiting and bool(text.strip()) and not command.startswith("/")
        if (command in MODE_COMMANDS or command == "/trader" or taking_input) and now - sent_at * 1000 > COMMAND_MAX_AGE_MS:
            return "切换指令已过期，请重新发送。"
        if command == "/trader" and not argument:
            with store.transaction():
                store.put("telegram.trader_input_until", now + COMMAND_MAX_AGE_MS)
            return self.trader_status(store) + "\n请在 5 分钟内发送组合 ID 或带单详情链接。也可以直接发送 /trader <ID>。"
        if command != "/trader" and not taking_input:
            reply = self.reply(store, accounts, command, execution, argument=argument, follower=follower)
            if command in ("/mode", "/status") and self.risk_config is not None:
                cfg = self.risk_config
                if any(account.strategy == "ai" and not cfg.position_limits_enabled("ai") for account in execution):
                    reply += "\nAI 仓位与杠杆由模型判断，受币安档位、账户杠杆上限、可用保证金和价格保护约束"
                if any(cfg.position_limits_enabled(account.strategy) for account in execution):
                    reply += (f"\n启用限额的币安策略（名义金额／权益）· 单笔 {cfg.order_limit:.0%} · "
                              f"单标的 {cfg.symbol_limit:.0%} · 全账户 {cfg.gross_limit:.0%}"
                              f" · 保证金占用上限 {cfg.margin_limit:.0%}")
                if cfg.exit_policy == "leader_only":
                    reply += "\n退出：只跟随带单员减仓／全平"
                else:
                    reply += f"\n退出：带单员信号及本地保护 · 单仓价格止损 {cfg.position_stop:.0%} · 日亏损保护 {cfg.daily_loss:.0%}"
            return reply
        value = text.strip() if taking_input else argument
        cancel = value.lower() == "cancel"
        if not cancel:
            try:
                target = portfolio_id(value)
            except ArgumentTypeError:
                return "请输入币安合约带单组合 ID 或带单详情链接。"
            if reserved_traders and target in reserved_traders:
                return f"该带单员已在 @{reserved_traders[target]} 中跟踪。"
        with store.transaction():
            store.db.execute("DELETE FROM settings WHERE key='telegram.trader_input_until'")
        if cancel:
            if store.cancel_trader_request():
                return "已取消切换，当前带单员恢复接收新入场信号。"
            return "没有待处理的切换。"
        return self.request_trader(store, target)

    def dispatch(self, store, accounts, execution, followers, text, sent_at):
        parts = text.split(maxsplit=2)
        command = parts[0].split("@", 1)[0].lower() if parts else ""
        if command in MODE_COMMANDS and len(parts) > 1 and (len(parts) != 2 or not parts[1].startswith("@")):
            return f"用法 {command} 或 {command} @名称"
        if command == "/followers":
            lines = [f"主带单员 · {self.resolve_trader_label(store, store.active_trader())}"]
            for name, (source, profile) in followers.items():
                trader = self.resolve_trader_label(source, profile.portfolio)
                route = {"mainnet": "实盘", "demo": "币安 Demo"}.get(source.get("execution.mode"), "仅监控")
                lines.append(f"@{name} · {trader} · {route} · /status @{name}")
            return "\n".join(lines)
        if command in FOLLOWER_COMMANDS and len(parts) >= 2 and parts[1].startswith("@"):
            name = parts[1][1:].lower()
            if name not in followers:
                return f"未找到 @{name}。可用 /followers 查看名单。"
            source, profile = followers[name]
            scoped_text = " ".join([parts[0], *parts[2:]])
            reply = self.handle_message(source, (), profile.execution, scoped_text, sent_at, follower=name)
            return f"@{name} · {source.trader_label(profile.portfolio)}\n{reply}"
        if command == "/demo" and not any(account.mode == "demo" for account in execution):
            for name, (_, profile) in followers.items():
                if any(account.mode == "demo" for account in profile.execution):
                    return f"币安 Demo 已分配给 @{name}，请用 /demo @{name}。"
        reply = self.handle_message(store, accounts, execution, text, sent_at,
                                    reserved_traders={profile.portfolio: name for name, (_, profile) in followers.items()})
        return reply + "\n其他带单员用 /followers 查看。" if command == "/status" and followers else reply

    def serve(self, config, accounts, stop):
        with ExitStack() as connections:
            store = Store(config.database, config.portfolio, config.starting, accounts)
            connections.callback(store.db.close)
            followers = {}
            for name, profile in config.followers:
                source = Store(profile.database, profile.portfolio, profile.starting, ())
                connections.callback(source.db.close)
                followers[name] = source, profile
            cursor = int(store.get("telegram.next_update", 0))
            sources = [("primary", store), *((name, source) for name, (source, _) in followers.items())]
            while not stop.is_set():
                try:
                    self.push_trader_notification(store)
                    has_backlog = False
                    for name, source in sources:
                        if self.config.push_fills:
                            has_backlog = self.push_lead_fills(source, stop) or has_backlog
                        prefix = f"[{name}]\n" if followers else ""
                        has_backlog = self.push_ai_decisions(source, stop, prefix) or has_backlog
                        if self.config.push_fills:
                            has_backlog = self.push_exchange_orders(source, stop, prefix) or has_backlog
                            has_backlog = self.push_entry_skips(source, stop, prefix) or has_backlog
                    if stop.is_set():
                        break
                    updates = self.call("getUpdates", {"offset": cursor, "timeout": 0 if has_backlog else 8, "limit": 20,
                                                       "allowed_updates": ["message"]}, timeout=12)
                    if not isinstance(updates, list):
                        raise ServiceError("Telegram: malformed updates")
                    for update in updates:
                        message = update.get("message", {})
                        chat = message.get("chat", {})
                        text = message.get("text")
                        if chat.get("type") == "private" and chat.get("id") == self.config.chat_id and isinstance(text, str):
                            self.send_reply(
                                self.dispatch(store, accounts, config.execution, followers, text, message.get("date", 0))
                            )
                        cursor = update["update_id"] + 1
                        with store.transaction():
                            store.put("telegram.next_update", cursor)
                except (ServiceError, sqlite3.OperationalError):
                    logging.warning("Telegram temporarily unavailable")
                    stop.wait(12)
    @staticmethod
    def reply(store, accounts, command, execution=(), *, argument="", follower=None):
        if command in ("/func", "/help", "/start"):
            return COMMAND_HELP
        if command == "/trader":
            return Telegram.trader_status(store)
        if command in MODE_COMMANDS:
            return choose_mode(store, execution, MODE_COMMANDS[command], paper_enabled=follower is None)
        if command == "/mode":
            if follower:
                actions = [f"/paper @{follower} 暂停新开仓"]
                actions.extend(f"{cmd} @{follower} {MODE_LABELS[mode]}" for cmd, mode in MODE_COMMANDS.items()
                               if any(account.mode == mode for account in execution))
            else:
                actions = ["/paper 本地模拟", "/demo 币安 Demo", "/live 币安正式账户"]
            return mode_status(store, execution, paper_enabled=follower is None) + "\n" + " · ".join(actions)
        if command == "/orders":
            return recent_exchange_results(store)
        if command == "/pnl":
            selected = argument.lower()
            if selected not in ("", "paper", "all"):
                return "用法 /pnl [paper|all]"
            return pnl_report(store, accounts if selected else (), execution, now_ms(), UTC_PLUS_8,
                              include_exchange=selected != "paper")
        if command == "/history":
            return trade_history(store, execution, argument, UTC_PLUS_8,
                                 command=f"/history @{follower}" if follower else "/history")
        if command == "/status":
            source = store.get("feed_status", "等待轮询")
            close = store.get("close_status", "等待轮询")
            lines = [Telegram.trader_status(store), mode_status(store, execution, paper_enabled=follower is None),
                     f"信号源 {source}", f"全平 {close}"]
            signal = store.db.execute("SELECT time, first_seen FROM signals "
                                      "WHERE action='increase' AND portfolio=? AND time>=? "
                                      "ORDER BY first_seen DESC, time DESC LIMIT 1",
                                      (store.active_trader(), int(store.get("trader.cutoff", 0)))).fetchone()
            if signal:
                age = (signal["first_seen"] - signal["time"]) // 1000
                lines.append(f"最近入场信号首次观测时距订单更新 {age} 秒（含冷启动）")
            lines.extend(["", binance_position_status(store, execution)])
            return "\n".join(lines)
        if command == "/positions":
            if argument.lower() != "paper":
                return binance_position_status(store, execution)
            if not accounts:
                return "此带单员未配置本地模拟盘"
            lines = ["模拟持仓"]
            for account in accounts:
                *_, positions = store.snapshot(account)
                if not positions:
                    lines.append(f"{account} 空仓")
                for position, quantity, entry, mark, observed, pnl in positions:
                    stamp = datetime.fromtimestamp(observed / 1000, timezone.utc).strftime("%m-%d %H:%M UTC") if observed else "暂无"
                    lines.append(f"{account} {position['symbol']} {position['leg']} {position['leverage']}x "
                                 f"数量 {quantity:.8g} 均价 {entry:.7g} 报价 {mark:.7g} "
                                 f"浮盈亏 {pnl:+.2f} USDT（{stamp}）")
            return "\n".join(lines)
        if command == "/trades":
            rows = store.db.execute("SELECT * FROM fills ORDER BY id DESC LIMIT 8").fetchall()
            return "\n\n".join(format_fill(r) for r in rows) or "暂无模拟成交"
        return COMMAND_HELP
