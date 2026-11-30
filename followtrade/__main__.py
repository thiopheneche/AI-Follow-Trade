import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import logging
import os
from pathlib import Path
import signal as process_signal
import threading
import time

from probe import AccessStopped, ProbeError

from .binance import Futures
from .clients import BinanceFeed, BinanceMarket, Model, ServiceError, check_binance_account
from .config import load_config
from .execution import ExchangeAccount
from .paper import PaperEngine, current_quote
from .store import Store, now_ms
from .telegram import Telegram


OVERLAP_MS = 300_000
MAX_LOOKBACK_MS = 1_800_000


def collect(feed, last_end, end, *, include_head=False):
    start = max(end - MAX_LOOKBACK_MS, min(end - OVERLAP_MS, last_end - OVERLAP_MS))
    orders = feed.orders(start, end)
    orders_seen = now_ms()
    supplemental = []
    if include_head:
        try:
            known = {signal.identity for signal in orders}
            supplemental = [signal for signal in feed.head() if signal.time <= end and signal.identity not in known]
        except AccessStopped:
            raise
        except ProbeError as error:
            logging.warning("Recent order head poll failed: %s", error)
    return orders, orders_seen, start, supplemental


def close_batch(feed):
    signals, partials = feed.position_events()
    return signals, partials, now_ms()


class Runner:
    def __init__(self, config, store, pool, model_pool=None, *, exchange_workers=()):
        self.config, self.store, self.pool = config, store, pool
        self.model_pool = model_pool if model_pool is not None else pool
        self.accounts = config.paper_accounts
        self.execution_modes = tuple(account.mode for account in config.execution)
        self.exchange_workers = exchange_workers
        self.engine = PaperEngine(store, config)
        self.feed = BinanceFeed(store.active_trader())
        self.market = BinanceMarket()
        self.model = Model(config.ai) if "ai" in self.accounts else None
        self.quote_data = {}
        self.order_task = self.close_task = self.quote_task = self.ai_task = None
        self.next_poll = self.next_quote = self.next_close = self.next_head = 0
        self.poll_failures = 0
        self.access_stopped = False

    def update(self, key, text):
        with self.store.transaction():
            self.store.put(key, text)

    def _wake_execution(self):
        for worker in self.exchange_workers:
            worker.wake.set()

    def _read_orders(self, monotonic):
        if not self.order_task or not self.order_task.done():
            return
        task, end = self.order_task.future, self.order_task.end
        self.order_task = None
        try:
            signals, seen, start, supplemental = task.result()
        except AccessStopped as error:
            self.access_stopped = True
            self.update("feed_status", "访问被拒绝，等待人工检查后重启")
            logging.warning("Order poll stopped portfolio=%s started_ms=%d elapsed_ms=%d error=%s",
                            self.feed.portfolio, end, now_ms() - end, error)
        except ProbeError as error:
            self.poll_failures += 1
            self.next_poll = monotonic + self.config.poll_seconds
            self.update("feed_status", f"订单源本轮失败，{self.config.poll_seconds} 秒后重试")
            logging.warning("Order poll failed portfolio=%s started_ms=%d elapsed_ms=%d retry_seconds=%d error=%s",
                            self.feed.portfolio, end, now_ms() - end, self.config.poll_seconds, error)
        else:
            self.poll_failures = 0
            previous = self.store.get("orders.last_end")
            progress = {"orders.last_end": end}
            if previous is not None and start > int(previous):
                progress["orders.gap"] = f"{previous}–{start}"
                logging.warning("Unobserved order interval; new entries paused")
            gap = progress.get("orders.gap") or self.store.get("orders.gap")
            progress["feed_status"] = ("检测到轮询缺口，暂停新增敞口" if gap
                                       else f"正常，最近一轮 {len(signals)} 条成交（含重复）")
            notify = self.config.telegram is not None and self.config.telegram.push_fills
            finished = now_ms()
            observed_times = {signal.identity: finished for signal in supplemental}
            collected = sorted([*signals, *supplemental], key=lambda signal: signal.time)
            added = self.store.ingest(
                collected, self.accounts, seen, baseline=previous is None, progress=progress,
                notify_lead_fills=notify, execution_modes=self.execution_modes, source=self.feed.portfolio,
                observed_times=observed_times,
            )
            if previous is not None and added:
                self._wake_execution()
            latest = max((signal.time for signal in signals), default=None)
            supplemental_new = sum(signal.identity in observed_times for signal in added)
            logging.info("Order poll ok portfolio=%s window_start_ms=%d started_ms=%d window_elapsed_ms=%d "
                         "elapsed_ms=%d signals=%d latest_update_ms=%s new=%d supplemental_new=%d",
                         self.feed.portfolio, start, end, seen - end, finished - end, len(signals), latest,
                         len(added), supplemental_new)
            if previous is not None:
                for signal in added:
                    observed = observed_times.get(signal.identity, seen)
                    source = "recent_page" if signal.identity in observed_times else "window"
                    logging.info("Lead fill detected portfolio=%s symbol=%s side=%s action=%s source=%s order_update_ms=%d "
                                 "first_seen_ms=%d age_ms=%d",
                                 self.feed.portfolio, signal.symbol, signal.leg, signal.action, source,
                                 signal.time, observed, observed - signal.time)

    def _read_closes(self, monotonic):
        if not self.close_task or not self.close_task.done():
            return
        task, self.close_task = self.close_task, None
        try:
            signals, partials, seen = task.result()
        except AccessStopped as error:
            self.access_stopped = True
            self.update("feed_status", "访问被拒绝，等待人工检查后重启")
            logging.warning("Binance public feed stopped: %s", error)
        except ProbeError as error:
            self.update("close_status", "全平记录暂不可读")
            self.next_close = monotonic + self.config.poll_seconds
            logging.warning("Binance close poll failed, retry in %d seconds: %s", self.config.poll_seconds, error)
        else:
            # A paper position can't predate bootstrap for the selected account.
            baseline = int(self.store.get("service.first_start", seen))
            added = self.store.ingest((s for s in signals if s.time >= baseline), self.accounts, seen,
                                      execution_modes=self.execution_modes, source=self.feed.portfolio,
                                      partial_positions=partials)
            if added or partials:
                self._wake_execution()
            self.update("close_status", "全平记录正常")
            self.next_close = monotonic + self.config.poll_seconds

    def _read_quotes(self, monotonic):
        if not self.quote_task or not self.quote_task.done():
            return
        task, self.quote_task = self.quote_task, None
        try:
            quotes = task.result()
            now = now_ms()
            self.quote_data = {s: q for s, q in quotes.items() if current_quote(quotes, s, now)}
            if not self.quote_data:
                raise ServiceError("no timely futures quotes")
        except ServiceError as error:
            self.quote_data = {}
            self.update("quote_status", str(error))
            logging.warning("Quotes unavailable: %s", error)
            self.next_quote = monotonic + 30
        else:
            required = {p["symbol"] for account in self.accounts for p in self.store.positions(account)}
            self.engine.protect(self.accounts, {s: q for s, q in self.quote_data.items() if s in required}, now)
            self.update("quote_status", f"可用 · {time.strftime('%H:%M:%S UTC', time.gmtime())}")
            self.next_quote = monotonic + 12

    def _ready_ai(self):
        if not self.ai_task or not self.ai_task[1].done():
            return
        signal, task, _deadline = self.ai_task
        self.ai_task = None
        now = now_ms()
        try:
            decision = task.result()
        except ServiceError as error:
            self.engine.process("ai", signal, self.quote_data, None, now, dead_reason=str(error))
        else:
            reason = "feed unavailable" if self.store.get("orders.gap") or self.access_stopped or self.poll_failures else None
            self.engine.process("ai", signal, self.quote_data, decision, now, dead_reason=reason)

    def _jobs(self, now):
        opening_disabled = self.store.get("orders.gap") or self.access_stopped or self.poll_failures
        decision = (self.config.fixed_margin * self.config.fixed_leverage,
                    self.config.fixed_leverage, "固定仓位目标")
        for account in self.accounts:
            for signal, _seen in self.store.pending(account):
                if signal.action != "increase":
                    self.engine.process(account, signal, self.quote_data, None, now)
                    continue
                if now - signal.time >= self.config.max_age * 1000 or opening_disabled:
                    self.engine.process(account, signal, self.quote_data, None, now, dead_reason="feed unavailable")
                    continue
                if signal.time > now + 5000 or not current_quote(self.quote_data, signal.symbol, now):
                    continue
                if account == "fixed":
                    self.engine.process(account, signal, self.quote_data, decision, now)
                elif self.ai_task is None:
                    context = self.engine.ai_context(signal, self.quote_data[signal.symbol], now)
                    self.ai_task = signal, self.model_pool.submit(self.model.decide, context), now + self.config.ai.timeout * 1000

    def _expire_ai(self, now):
        if self.ai_task and now >= self.ai_task[2]:
            signal, _task, _deadline = self.ai_task
            # Keep a single in-flight request until its transport finishes.
            self.engine.process("ai", signal, self.quote_data, None, now, dead_reason="model deadline exceeded")

    def _switch_trader(self):
        if self.access_stopped or self.order_task is not None or self.close_task is not None:
            return
        if not self.store.get("trader.pending"):
            return
        portfolio = self.store.activate_requested_trader()
        if portfolio is not None:
            self.feed = BinanceFeed(portfolio)
            self.next_poll = self.next_close = self.next_head = 0
            self.poll_failures = 0
            logging.info("Switched lead portfolio to %s", portfolio)

    def tick(self, stop):
        monotonic = time.monotonic()
        self._read_orders(monotonic)
        self._read_closes(monotonic)
        self._read_quotes(monotonic)
        now = now_ms()
        self._expire_ai(now)
        self._ready_ai()
        self._jobs(now)
        self._switch_trader()
        if self.accounts and self.quote_task is None and monotonic >= self.next_quote:
            self.quote_task = self.pool.submit(self.market.quotes)
        if not self.access_stopped and self.order_task is None and self.close_task is None:
            if monotonic >= self.next_poll:
                previous = int(self.store.get("orders.last_end", now))
                include_head = monotonic >= self.next_head
                if include_head:
                    self.next_head = monotonic + 180
                self.order_task = OrderTask(
                    self.pool.submit(collect, self.feed, previous, now, include_head=include_head), now)
                self.next_poll = monotonic + self.config.poll_seconds
            elif monotonic >= self.next_close:
                self.close_task = self.pool.submit(close_batch, self.feed)
        stop.wait(1)


class OrderTask:
    def __init__(self, future, end):
        self.future, self.end = future, end

    def done(self):
        return self.future.done()


def validate_followers(config):
    if not config.followers:
        return
    profiles = (("primary", config), *config.followers)
    followers = {profile.portfolio for _, profile in config.followers}
    delegated_demo = any(account.mode == "demo" for _, profile in config.followers for account in profile.execution)
    mainnet = {}
    for name, profile in profiles:
        with closing(Store(profile.database, profile.portfolio, profile.starting, ()).db) as db:
            settings = dict(db.execute(
                "SELECT key,value FROM settings WHERE key IN ('trader.active','trader.pending','execution.mode')"
            ))
            active = settings.get("trader.active", profile.portfolio)
            pending = settings.get("trader.pending")
            if name == "primary":
                if active in followers or pending in followers:
                    raise ValueError("主带单员与新增带单员重复")
            elif active != profile.portfolio or pending:
                raise ValueError(f"{name} 的数据库已有不同的带单员")
            account = next((account for account in profile.execution if account.mode == "mainnet"), None)
            if account is not None:
                mainnet[name] = account
            guarded = ("demo", "mainnet") if name != "primary" else (("demo",) if delegated_demo else ())
            for mode in guarded:
                if any(account.mode == mode for account in profile.execution):
                    continue
                if settings.get("execution.mode") == mode or db.execute(
                    "SELECT 1 FROM exchange_positions WHERE mode=? UNION ALL "
                    "SELECT 1 FROM exchange_orders WHERE mode=? AND status='CHECKING' LIMIT 1", (mode, mode)
                ).fetchone():
                    raise ValueError(f"{name} 仍在使用 {mode} 账户，请先处理仓位和委托")
    if len(mainnet) > 1:
        seen = {}
        for name, account in mainnet.items():
            try:
                uid = Futures("mainnet", account.key, account.secret).account_uid()
            except ServiceError as error:
                raise ValueError(f"{name} 的币安账户 UID 校验失败 · {error}") from None
            if uid in seen:
                raise ValueError(f"{name} 与 {seen[uid]} 绑定了同一个币安子账户")
            seen[uid] = name


def run_profile(config, stop):
    accounts = config.paper_accounts
    store = Store(config.database, config.portfolio, config.starting, accounts)
    with closing(store.db):
        model_workers = int("ai" in accounts) + sum(account.strategy == "ai" for account in config.execution)
        model_pool = ThreadPoolExecutor(max_workers=model_workers) if model_workers else None
        workers = tuple(ExchangeAccount(config, account, model_pool) for account in config.execution)
        execution = [threading.Thread(target=worker.serve, args=(stop,), daemon=True) for worker in workers]
        for thread in execution:
            thread.start()
        if accounts:
            logging.info("Paper accounts %s for portfolio %s", ", ".join(accounts), store.active_trader())
        logging.info("Order poll interval: %d seconds for portfolio %s", config.poll_seconds, store.active_trader())
        try:
            with ThreadPoolExecutor(max_workers=3 if accounts else 1) as pool:
                runner = Runner(config, store, pool, model_pool, exchange_workers=workers)
                while not stop.is_set():
                    runner.tick(stop)
        finally:
            stop.set()
            for worker in workers:
                worker.wake.set()
            for thread in execution:
                thread.join(timeout=6)
            if model_pool:
                model_pool.shutdown(wait=False, cancel_futures=True)


def main():
    parser = argparse.ArgumentParser(description="Binance USD-M paper copy-trading monitor")
    parser.add_argument("--config", type=Path, default=Path("config.json"))
    action = parser.add_mutually_exclusive_group()
    action.add_argument("--once", action="store_true", help="check the source and quotes without starting the bot")
    action.add_argument("--check-account", choices=("demo", "mainnet"), help="check signed, read-only Futures account access")
    action.add_argument("--close-paper", choices=("fixed", "ai", "all"), help="close positions in the local paper ledger")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    if args.check_account:
        key, secret = os.getenv("FOLLOWTRADE_BINANCE_KEY"), os.getenv("FOLLOWTRADE_BINANCE_SECRET")
        if not key or not secret:
            parser.error("--check-account requires FOLLOWTRADE_BINANCE_KEY and FOLLOWTRADE_BINANCE_SECRET")
        try:
            has_usdt = check_binance_account(key, secret, demo=args.check_account == "demo")
        except ServiceError as error:
            print(error)
            return 1
        print(f"Signed {args.check_account} Futures account read: OK (USDT row present: {has_usdt})")
        return 0
    try:
        cfg = load_config(args.config)
    except (OSError, ValueError, TypeError) as error:
        parser.error(str(error))
    if args.close_paper:
        accounts = ("fixed", "ai") if args.close_paper == "all" else (args.close_paper,)
        store = Store(cfg.database, cfg.portfolio, cfg.starting, ())
        try:
            quotes = BinanceMarket().quotes() if any(store.positions(account) for account in accounts) else {}
            closed = PaperEngine(store, cfg).close_paper(accounts, quotes, now_ms())
            print(f"Local paper positions closed: {closed}")
        except ServiceError as error:
            print(error)
            return 1
        finally:
            store.db.close()
        return 0
    if args.once:
        failures = 0
        for name, profile in (("primary", cfg), *cfg.followers):
            try:
                end = now_ms()
                orders, _, _, _ = collect(BinanceFeed(profile.portfolio), end, end)
                print(f"{name} order feed: OK ({len(orders)} recent signals)")
            except ProbeError as error:
                print(f"{name} order feed: {error}")
                failures += 1
        try:
            print(f"futures quotes: OK ({len(BinanceMarket().quotes())} symbols)")
        except ServiceError as error:
            print(f"futures quotes: {error}")
            failures += 1
        return int(failures > 0)
    stop = threading.Event()
    process_signal.signal(process_signal.SIGTERM, lambda *_: stop.set())
    try:
        validate_followers(cfg)
        for profile in (cfg, *(profile for _, profile in cfg.followers)):
            store = Store(profile.database, profile.portfolio, profile.starting, profile.paper_accounts)
            with closing(store.db), store.transaction():
                if store.get("service.first_start") is None:
                    store.put("service.first_start", now_ms())
    except (OSError, ValueError) as error:
        parser.error(str(error))
    failures = []

    def run_follower(name, profile):
        try:
            run_profile(profile, stop)
        except Exception:
            failures.append(name)
            logging.exception("Follower %s stopped unexpectedly", name)
            stop.set()

    telegram = None
    if cfg.telegram:
        telegram = threading.Thread(target=Telegram(cfg.telegram, risk_config=cfg).serve,
                                    args=(cfg, cfg.paper_accounts, stop), daemon=True)
        telegram.start()
    followers = [threading.Thread(target=run_follower, args=(name, profile), daemon=True)
                 for name, profile in cfg.followers]
    for thread in followers:
        thread.start()
    try:
        run_profile(cfg, stop)
    except KeyboardInterrupt:
        pass
    finally:
        stop.set()
        if telegram:
            telegram.join(timeout=14)
        for thread in followers:
            thread.join(timeout=20)
    return int(bool(failures))


if __name__ == "__main__":
    raise SystemExit(main())
