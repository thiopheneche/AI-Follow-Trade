#!/usr/bin/env python3
"""Validate and save credentials for one Binance Futures environment."""

import argparse
from contextlib import contextmanager
from decimal import Decimal, InvalidOperation
import getpass
import json
import os
from pathlib import Path
import re
import sqlite3
import subprocess
import sys
import time
import warnings

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from followtrade.binance import BASE_URLS, Futures, credentials_prefix
from followtrade.clients import BinanceAPIError, BinanceFeed, ServiceError
from followtrade.config import FOLLOWER_NAME
from private_config import with_environment, write_private
from probe import ProbeError, portfolio_id


SERVICE = ["systemctl", "--user"]
UNIT = "ai-follow-trade.service"


def secret(prompt):
    with warnings.catch_warnings():
        warnings.simplefilter("error", getpass.GetPassWarning)
        value = getpass.getpass(prompt).strip()
    if not re.fullmatch(r"[A-Za-z0-9_-]+", value):
        raise SystemExit("请输入币安生成的 HMAC 凭据。")
    return value


def restart():
    subprocess.run([*SERVICE, "restart", UNIT], check=True)
    for _ in range(25):
        pid = subprocess.check_output([*SERVICE, "show", UNIT, "-p", "MainPID", "--value"], text=True).strip()
        if pid != "0":
            log = subprocess.check_output(["journalctl", "--user", "-u", UNIT, f"_PID={pid}",
                                           "-n", "30", "--no-pager", "-o", "cat"], text=True)
            if "Order poll interval:" in log:
                subprocess.run([*SERVICE, "is-active", "--quiet", UNIT], check=True)
                return
        time.sleep(1)
    raise subprocess.TimeoutExpired(UNIT, 25)


@contextmanager
def validation_step(label, rejected_key_hint):
    try:
        yield
    except ServiceError as error:
        hint = f"\n{rejected_key_hint}" if isinstance(error, BinanceAPIError) and error.code == -2015 else ""
        raise SystemExit(f"币安验证失败（{label}）。{error}{hint}") from None


def validate(client, mode):
    read_hint = (f"请核对密钥是否为该 {mode} 环境的子账户 HMAC 密钥、读取权限是否已开启，"
                 "以及 API 白名单是否包含运行此命令的服务器出口 IP。")
    with validation_step("读取 U 本位合约账户配置", read_hint):
        client.check_mode()
    with validation_step("读取 U 本位合约账户和持仓", read_hint):
        _, positions = client.account()
        if any(Decimal(row["positionAmt"]) for row in positions):
            raise SystemExit("初次接入请使用空仓的专用合约账户。")
    with validation_step("查询普通和条件委托", read_hint):
        if client.signed("/fapi/v1/openOrders") or client.signed("/fapi/v1/openAlgoOrders"):
            raise SystemExit("请先处理专用账户已有的普通和条件委托。")
    print("账户读取通过。正在验证合约下单权限……", flush=True)
    with validation_step("测试下单 /fapi/v1/order/test", "账户读取已通过，请确认这把 Key 已开启「启用合约」。"):
        client.test_order()


def configure(mode, follower=None, target=None):
    if not sys.stdin.isatty():
        raise SystemExit("请通过 ssh -t 在交互终端中运行。")
    root = Path.home() / ".config" / "ai-follow-trade"
    settings_path, env_path = root / "config.json", root / "secrets.env"
    original_settings = settings_path.read_text(encoding="utf-8-sig")
    settings = json.loads(original_settings)
    demo_follower = settings.get("demo_follower") if mode == "demo" else None
    if follower:
        profiles = settings.setdefault("followers", {})
        profile = profiles.setdefault(follower, {})
        existing_target = profile.get("portfolio_id")
        if existing_target and target and portfolio_id(existing_target) != target:
            raise SystemExit("该名称已有固定带单员，请为新的带单员使用另一个名称。")
        target = target or existing_target
        if target is None:
            raise SystemExit("首次添加带单员，请提供 --portfolio-id。")
        target = portfolio_id(target)
        configured = [settings.get("portfolio_id", "5075281354358777856")]
        configured.extend(other["portfolio_id"] for name, other in profiles.items() if name != follower)
        if target in map(portfolio_id, configured):
            raise SystemExit("该带单员已经配置。")
        try:
            name = BinanceFeed(target).trader_name(require_active=True)
        except ProbeError as error:
            raise SystemExit(f"币安暂无法验证该带单员 · {error}") from None
        print(f"带单员 {name}（{target}）", flush=True)
        profile["portfolio_id"] = target
        database = Path(profile.get("database", f"state/followers/{follower}.sqlite3"))
    else:
        profile = settings
        if demo_follower:
            owner = settings["followers"][demo_follower]
            database = Path(owner.get("database", f"state/followers/{demo_follower}.sqlite3"))
        else:
            database = Path(settings.get("database", "state/paper.sqlite3"))
    if not database.is_absolute():
        database = root / database
    if database.exists():
        with sqlite3.connect(database.as_uri() + "?mode=ro", uri=True) as db:
            route = db.execute("SELECT value FROM settings WHERE key='execution.mode'").fetchone()
            if route and route[0] == mode:
                owner = follower or demo_follower
                command = f"/paper @{owner}" if owner else "/paper"
                raise SystemExit(f"请先在 Telegram 发送 {command}，再更新此账户密钥。")
            for table, extra in (("exchange_positions", ""), ("exchange_orders", " AND status='CHECKING'")):
                if (db.execute("SELECT 1 FROM sqlite_master WHERE name=?", (table,)).fetchone()
                        and db.execute(f"SELECT 1 FROM {table} WHERE mode=?" + extra, (mode,)).fetchone()):
                    raise SystemExit("此账户仍有仓位或待核对委托，请先处理完毕再更新密钥。")
    print(f"配置币安 {mode} 账户。")
    key, password = secret("Binance API Key: "), secret("Binance API Secret: ")
    validate(Futures(mode, key, password), mode)
    print("账户读取和币安测试下单接口均通过。", flush=True)
    default = "ai" if settings.get("ai", {}).get("enabled") else "fixed"
    strategy = input(f"执行策略（ai/fixed，默认 {default}）: ").strip().lower() or default
    if strategy not in ("ai", "fixed") or (strategy == "ai" and default != "ai"):
        raise SystemExit("请填写已启用的 ai 或 fixed 策略。")
    route_config = {"strategy": strategy}
    existing = profile.get("execution", {}).get(mode, {})
    for name in ("max_entry_deviation_fraction", "max_initial_leverage"):
        if name in existing:
            route_config[name] = existing[name]
    if mode == "demo":
        try:
            value = input("Demo 策略预算（USDT，留空使用全账户权益）: ").strip()
            budget = Decimal(value) if value else None
            if budget is not None and (not budget.is_finite() or not 1 <= budget <= 10_000_000):
                raise InvalidOperation
        except InvalidOperation:
            raise SystemExit("预算须为 1 到 10,000,000 USDT。") from None
        route_config["budget_usdt"] = str(budget) if budget is not None else None
    original_env = env_path.read_text(encoding="utf-8") if env_path.exists() else None
    prefix = credentials_prefix(mode, follower)
    values = {prefix + "KEY": key, prefix + "SECRET": password}
    profile.setdefault("execution", {})[mode] = route_config
    try:
        write_private(env_path, with_environment(original_env, values))
        write_private(settings_path, json.dumps(settings, ensure_ascii=False, indent=2) + "\n")
        restart()
    except (OSError, subprocess.SubprocessError, KeyboardInterrupt):
        write_private(settings_path, original_settings)
        if original_env is None:
            env_path.unlink(missing_ok=True)
        else:
            write_private(env_path, original_env)
        restored = subprocess.run([*SERVICE, "restart", UNIT], check=False)
        raise SystemExit("已恢复原配置。" if restored.returncode == 0 else "已恢复原配置，请检查服务状态。") from None
    command = f"/live @{follower}" if follower else ("/demo" if mode == "demo" else "/live")
    if demo_follower:
        command += f" @{demo_follower}"
    print(f"{mode} 已绑定。去 Telegram 发送 {command} 选择此账户。")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=BASE_URLS)
    parser.add_argument("--follower", help="name of the additional trader")
    parser.add_argument("--portfolio-id", type=portfolio_id, help="Binance lead portfolio for a new follower")
    args = parser.parse_args()
    if args.follower is not None:
        if args.mode != "mainnet" or args.follower == "primary" or not FOLLOWER_NAME.fullmatch(args.follower):
            parser.error("--follower requires mainnet and a lowercase name starting with a letter")
    elif args.portfolio_id is not None:
        parser.error("--portfolio-id requires --follower")
    try:
        configure(args.mode, args.follower, args.portfolio_id)
    except (getpass.GetPassWarning, EOFError, KeyboardInterrupt):
        raise SystemExit("录入已中止，请使用 SSH 交互终端重试。") from None
