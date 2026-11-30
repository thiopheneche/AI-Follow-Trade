from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from decimal import Decimal as D
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event, Lock
from unittest import TestCase
from unittest.mock import Mock, patch

from followtrade.__main__ import run_profile, validate_followers
from followtrade.binance import Futures
from followtrade.clients import Signal
from followtrade.config import ConfigError, TelegramConfig, load_config
from followtrade.execution import ExchangeAccount
from followtrade.store import Store, now_ms
from followtrade.telegram import Telegram


class FollowerTest(TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "config.json"
        self.raw = {"portfolio_id": "123", "exit_policy": "leader_only",
                    "execution": {"mainnet": {"max_initial_leverage": 5}},
                    "followers": {"second": {"portfolio_id": "456", "execution": {"mainnet": {}}}}}
        self.env = {"FOLLOWTRADE_BINANCE_MAINNET_KEY": "primary-key",
                    "FOLLOWTRADE_BINANCE_MAINNET_SECRET": "primary-secret",
                    "FOLLOWTRADE_BINANCE_MAINNET_SECOND_KEY": "second-key",
                    "FOLLOWTRADE_BINANCE_MAINNET_SECOND_SECRET": "second-secret"}

    def config(self):
        self.path.write_text(json.dumps(self.raw), encoding="utf-8")
        with patch.dict("os.environ", self.env):
            return load_config(self.path)

    def store(self, cfg):
        store = Store(cfg.database, cfg.portfolio, cfg.starting, cfg.paper_accounts)
        self.addCleanup(store.db.close)
        return store

    def test_profiles_do_not_share_database_or_api_credentials(self):
        self.raw["followers"]["watch"] = {"portfolio_id": "789"}
        cfg = self.config()
        second, watch = dict(cfg.followers).values()
        self.assertNotEqual(cfg.database, second.database)
        self.assertEqual(second.paper_accounts, ())
        self.assertEqual(watch.execution, ())
        self.assertEqual(second.execution[0].key, "second-key")
        self.assertEqual(second.execution[0].max_initial_leverage, 5)
        with patch.object(Futures, "account_uid", side_effect=(7, 7)):
            with self.assertRaisesRegex(ValueError, "同一个币安子账户"):
                validate_followers(cfg)
        with patch.object(Futures, "account_uid", side_effect=(7, 8)):
            validate_followers(cfg)

        self.raw["followers"]["second"]["database"] = "state/paper.sqlite3"
        with self.assertRaisesRegex(ConfigError, "duplicate database"):
            self.config()

    def test_switching_follower_route_keeps_positions_and_closes_separate(self):
        cfg = self.config()
        secondary = dict(cfg.followers)["second"]
        root, child = self.store(cfg), self.store(secondary)
        bot = Telegram(TelegramConfig("123:fake", 1, True))
        profiles = {"second": (child, secondary)}
        args = root, cfg.paper_accounts, cfg.execution, profiles
        self.assertIn("币安正式账户", bot.dispatch(*args, "/live", now_ms() // 1000))
        self.assertIsNone(child.get("execution.mode"))
        self.assertIn("币安正式账户", bot.dispatch(*args, "/live @second", now_ms() // 1000))
        self.assertIn("已在 @second", bot.dispatch(*args, "/trader 456", now_ms() // 1000))
        self.assertIn("需要先在 VPS", bot.dispatch(*args, "/demo @second", now_ms() // 1000))
        self.assertIn("用法", bot.dispatch(*args, "/paper second", now_ms() // 1000))
        self.assertEqual(root.get("execution.mode"), "mainnet")

        def filled(route, method, **order):
            self.assertEqual((route, method), ("/fapi/v1/order", "POST"))
            return {"status": "FILLED", "executedQty": order["quantity"], "avgPrice": "150",
                    "symbol": order["symbol"], "side": order["side"], "clientOrderId": order["newClientOrderId"]}

        engines = []
        for profile, store, direction in ((cfg, root, "LONG"), (secondary, child, "SHORT")):
            stamp = now_ms()
            signal = Signal("same-source-id", stamp, "NVDAUSDT", direction, "increase", D(100), D(150))
            store.ingest([signal], profile.paper_accounts, stamp, source=profile.portfolio,
                         execution_modes=("mainnet",), progress={"orders.last_end": stamp, "feed_status": "正常"})
            worker = ExchangeAccount(profile, profile.execution[0])
            worker.client = Mock()
            side = "BUY" if direction == "LONG" else "SELL"
            worker.client.signed.side_effect = filled
            worker._submit(store, store.pending("mainnet")[0][0], D(1), 3, D(150))
            self.assertEqual(worker.owned(store)["NVDAUSDT"]["leg"], direction)
            self.assertEqual(worker.client.signed.call_args.kwargs["side"], side)
            engines.append((worker, signal))

        self.assertIn("已暂停", bot.dispatch(*args, "/paper @second", now_ms() // 1000))
        self.assertEqual(root.get("execution.mode"), "mainnet")
        self.assertEqual(child.get("execution.mode"), "paper")
        worker, original = engines[1]
        close = replace(original, identity="close", time=now_ms() + 1, action="close", opened=original.time)
        child.ingest([close], (), close.time, source=secondary.portfolio, execution_modes=("mainnet",))
        worker._submit(child, child.pending("mainnet")[0][0], D(1), 0)
        self.assertEqual(worker.client.signed.call_args.kwargs["reduceOnly"], "true")
        self.assertFalse(worker.owned(child))
        self.assertEqual(engines[0][0].owned(root)["NVDAUSDT"]["leg"], "LONG")

    def test_delegated_demo_changes_only_its_follower_execution(self):
        self.raw["execution"]["demo"] = {"budget_usdt": None}
        self.raw["demo_follower"] = "second"
        self.env.update({"FOLLOWTRADE_BINANCE_DEMO_KEY": "demo-key", "FOLLOWTRADE_BINANCE_DEMO_SECRET": "demo-secret"})
        cfg = self.config()
        second = dict(cfg.followers)["second"]
        self.assertEqual([account.mode for account in cfg.execution], ["mainnet"])
        self.assertEqual([account.mode for account in second.execution], ["mainnet", "demo"])
        self.assertEqual(second.execution[-1].key, "demo-key")
        root, child = self.store(cfg), self.store(second)
        with root.transaction():
            root.put("execution.mode", "demo")
        with self.assertRaisesRegex(ValueError, "primary 仍在使用 demo"):
            validate_followers(cfg)
        with root.transaction():
            root.put("execution.mode", "mainnet")
        with patch.object(Futures, "account_uid", side_effect=(1, 2)):
            validate_followers(cfg)
        bot = Telegram(TelegramConfig("123:fake", 1, True))
        profiles = {"second": (child, second)}
        reply = bot.dispatch(root, cfg.paper_accounts, cfg.execution, profiles, "/demo @second", now_ms() // 1000)
        self.assertIn("币安 Demo", reply)
        self.assertEqual(child.get("execution.mode"), "demo")
        self.assertEqual(root.get("execution.mode"), "mainnet")

    def test_two_profiles_poll_in_parallel(self):
        self.raw["execution"] = {}
        self.raw["followers"]["second"]["execution"] = {}
        cfg = self.config()
        secondary = dict(cfg.followers)["second"]
        stop, ready = Event(), Event()
        lock, portfolios = Lock(), set()

        def collect(feed, previous, end, *, include_head):
            with lock:
                portfolios.add(feed.portfolio)
                if portfolios == {"123", "456"}:
                    ready.set()
            return [], end, previous, []

        with patch("followtrade.__main__.collect", side_effect=collect), ThreadPoolExecutor(max_workers=2) as pool:
            tasks = [pool.submit(run_profile, profile, stop)
                     for profile in (replace(cfg, paper_enabled=False), secondary)]
            try:
                self.assertTrue(ready.wait(3), "Both portfolios must poll independently")
            finally:
                stop.set()
            for task in tasks:
                task.result()

    def test_one_telegram_bot_sends_exchange_updates_and_keeps_local_ledger_quiet(self):
        cfg = self.config()
        child_cfg = dict(cfg.followers)["second"]
        root, child = self.store(cfg), self.store(child_cfg)
        stamp = now_ms()
        signal = Signal("open", stamp, "ETHUSDT", "LONG", "increase", D(10), D(10))
        root.ingest([signal], ("fixed",), stamp)
        child.ingest([signal], (), stamp)
        with root.transaction():
            root.queue_ai_decision("ai", signal, "本地 AI 决策")
            root.queue_ai_decision("mainnet", signal, "主实盘 AI 决策")
            root.db.execute("INSERT INTO fills VALUES (NULL,'fixed',?,'ETHUSDT','LONG','开仓','1','10',3,'0','0',?,?)",
                            (stamp, signal.identity, "本地成交"))
        with child.transaction():
            child.queue_ai_decision("mainnet", signal, "第二实盘 AI 决策")
        bot = Telegram(TelegramConfig("123:fake", 1, True))
        bot.send = Mock()
        stop = Event()
        def end_poll(*args, **kwargs):
            stop.set()
            return []
        bot.call = Mock(side_effect=end_poll)
        bot.serve(cfg, cfg.paper_accounts, stop)
        sent = [call.args[0] for call in bot.send.call_args_list]
        self.assertEqual(sent, ["[primary]\n主实盘 AI 决策", "[second]\n第二实盘 AI 决策"])
        self.assertIn("本地成交", bot.reply(root, ("fixed",), "/trades"))
        self.assertIn("ETHUSDT", bot.reply(root, ("fixed",), "/history", argument="paper"))
        self.assertNotIn("ETHUSDT", bot.reply(root, ("fixed",), "/history"))
