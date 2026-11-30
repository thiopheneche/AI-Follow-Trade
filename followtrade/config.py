import argparse
from dataclasses import dataclass, replace
from decimal import Decimal, InvalidOperation
import json
import os
from pathlib import Path
import re
from typing import Optional
from urllib.parse import urlsplit

from probe import portfolio_id
from .binance import BASE_URLS, ExecutionAccount, credentials_prefix


class ConfigError(ValueError):
    pass


FOLLOWER_NAME = re.compile(r"[a-z][a-z0-9_]{0,23}")
GENERAL_TRADER_PROFILE = "根据已观察到的带单成交、报价和本账户的交易限制判断仓位。带单员实际仓位和杠杆未知。"


@dataclass(frozen=True)
class AIConfig:
    base_url: str
    model: str
    token: str
    timeout: int
    profile: str
    position_limits_enabled: bool = True
    reasoning_effort: Optional[str] = None


@dataclass(frozen=True)
class TelegramConfig:
    token: str
    chat_id: int
    push_fills: bool


@dataclass(frozen=True)
class Config:
    portfolio: str
    database: Path
    starting: Decimal
    poll_seconds: int
    max_age: int
    fixed_margin: Decimal
    fixed_leverage: int
    max_leverage: int
    symbol_limit: Decimal
    gross_limit: Decimal
    margin_limit: Decimal
    deviation: Decimal
    fee: Decimal
    slip: Decimal
    minimum: Decimal
    daily_loss: Decimal
    position_stop: Decimal
    ai: AIConfig = None
    telegram: TelegramConfig = None
    execution: tuple = ()
    local_ai_enabled: bool = True
    order_limit: Decimal = Decimal("0.15")
    exit_policy: str = "protected"
    paper_enabled: bool = True
    followers: tuple = ()

    @property
    def protective_exits_enabled(self):
        return self.exit_policy == "protected"

    @property
    def paper_accounts(self):
        if not self.paper_enabled:
            return ()
        return ("fixed", "ai") if self.ai and self.local_ai_enabled else ("fixed",)

    def ai_trader_context(self, portfolio):
        if portfolio in (None, self.portfolio):
            return {}
        return {
            "lead_portfolio_id": portfolio,
            "trader_profile": "暂无这个交易员的专属画像。根据已观察成交、报价和账户限额判断。"
                              "带单员的实际仓位、保证金和设定杠杆未知。",
        }

    def position_limits_enabled(self, strategy):
        return not (strategy == "ai" and self.ai is not None and not self.ai.position_limits_enabled)

    def sizing_context(self, strategy):
        limited = self.position_limits_enabled(strategy)
        return {
            "position_limits_enabled": limited,
            "order_notional_fraction_limit": self.order_limit if limited else None,
            "symbol_notional_fraction_limit": self.symbol_limit if limited else None,
            "gross_notional_fraction_limit": self.gross_limit if limited else None,
            "margin_fraction_limit": self.margin_limit if limited else None,
            "max_leverage": self.max_leverage if limited else None,
        }


def decimal_setting(raw, key, default, low, high):
    try:
        value = Decimal(str(raw.get(key, default)))
    except InvalidOperation:
        raise ConfigError(f"invalid number for {key}") from None
    if not value.is_finite() or not Decimal(low) <= value <= Decimal(high):
        raise ConfigError(f"{key} must be between {low} and {high}")
    return value


def integer_setting(raw, key, default, low, high):
    value = raw.get(key, default)
    if type(value) is not int or not low <= value <= high:
        raise ConfigError(f"{key} must be an integer between {low} and {high}")
    return value


def enabled(raw, key, default=False):
    value = raw.get(key, default)
    if type(value) is not bool:
        raise ConfigError(f"{key} must be true or false")
    return value


def load_execution(routes, ai, deviation, *, follower=None):
    allowed = {"mainnet"} if follower else BASE_URLS.keys()
    if not isinstance(routes, dict) or routes.keys() - allowed:
        raise ConfigError("additional traders support mainnet only" if follower else
                          "execution must contain only demo and mainnet settings")
    execution = []
    for mode, route in routes.items():
        if not isinstance(route, dict):
            raise ConfigError(f"invalid {mode} execution settings")
        prefix = credentials_prefix(mode, follower)
        key, secret = os.getenv(prefix + "KEY"), os.getenv(prefix + "SECRET")
        if not key or not secret:
            raise ConfigError(f"{prefix}KEY and {prefix}SECRET are required")
        strategy = route.get("strategy", "ai" if ai else "fixed")
        if strategy not in ("fixed", "ai") or (strategy == "ai" and ai is None):
            raise ConfigError(f"invalid {mode} execution strategy")
        budget = (decimal_setting(route, "budget_usdt", "0", "1", "10000000")
                  if mode == "demo" and route.get("budget_usdt", "missing") is not None else None)
        entry_deviation = decimal_setting(route, "max_entry_deviation_fraction", deviation, "0", "0.25")
        max_initial_leverage = (integer_setting(route, "max_initial_leverage", None, 1, 150)
                                if "max_initial_leverage" in route else None)
        execution.append(ExecutionAccount(mode, key, secret, budget, strategy, entry_deviation, max_initial_leverage))
    return tuple(execution)


def load_followers(config, raw, directory):
    if not isinstance(raw, dict):
        raise ConfigError("followers must be an object keyed by follower name")
    followers = []
    portfolios = {config.portfolio}
    databases = {config.database.resolve()}
    mainnet = next((account for account in config.execution if account.mode == "mainnet"), None)
    keys = {mainnet.key} if mainnet else set()
    for name, settings in raw.items():
        if name == "primary" or not FOLLOWER_NAME.fullmatch(name) or not isinstance(settings, dict):
            raise ConfigError("invalid follower name or settings")
        if settings.keys() - {"portfolio_id", "database", "trader_profile", "execution"}:
            raise ConfigError(f"unsupported follower settings for {name}")
        try:
            portfolio = portfolio_id(settings.get("portfolio_id"))
        except (argparse.ArgumentTypeError, TypeError):
            raise ConfigError(f"invalid portfolio_id for follower {name}") from None
        if portfolio in portfolios:
            raise ConfigError(f"duplicate lead trader for follower {name}")
        database = (directory / settings.get("database", f"state/followers/{name}.sqlite3")).resolve()
        if database in databases:
            raise ConfigError(f"duplicate database for follower {name}")
        profile = settings.get("trader_profile", GENERAL_TRADER_PROFILE)
        if not isinstance(profile, str) or not profile.strip():
            raise ConfigError(f"invalid trader_profile for follower {name}")
        ai = replace(config.ai, profile=profile) if config.ai else None
        routes = settings.get("execution", {})
        if mainnet and isinstance(routes, dict) and isinstance(routes.get("mainnet"), dict):
            route = dict(routes["mainnet"])
            if mainnet.max_initial_leverage is not None:
                route.setdefault("max_initial_leverage", mainnet.max_initial_leverage)
            routes = {**routes, "mainnet": route}
        deviation = mainnet.entry_deviation if mainnet else config.deviation
        execution = load_execution(routes, ai, deviation, follower=name)
        for account in execution:
            if account.key in keys:
                raise ConfigError(f"follower {name} needs a different Binance account")
            keys.add(account.key)
        portfolios.add(portfolio)
        databases.add(database)
        followers.append((name, replace(config, portfolio=portfolio, database=database, ai=ai,
                                         execution=execution, paper_enabled=False)))
    return tuple(followers)


def load_config(path):
    raw = json.loads(path.read_text(encoding="utf-8-sig"))
    if not isinstance(raw, dict):
        raise ConfigError("configuration must be a JSON object")
    try:
        portfolio = portfolio_id(raw.get("portfolio_id", "5075281354358777856"))
    except (argparse.ArgumentTypeError, TypeError):
        raise ConfigError("invalid portfolio_id") from None
    ai, telegram = None, None
    ai_raw, tg_raw = raw.get("ai", {}), raw.get("telegram", {})
    if not isinstance(ai_raw, dict) or not isinstance(tg_raw, dict):
        raise ConfigError("ai and telegram must be JSON objects")
    if enabled(ai_raw, "enabled"):
        base_url, model, profile = (ai_raw.get(k, "") for k in ("base_url", "model", "trader_profile"))
        token = os.getenv("FOLLOWTRADE_AI_KEY", "")
        if not all(isinstance(value, str) and value.strip() for value in (base_url, model, profile, token)):
            raise ConfigError("AI requires base_url, model, trader_profile and FOLLOWTRADE_AI_KEY")
        url = urlsplit(base_url)
        if url.scheme != "https" or not url.hostname or url.username or url.password or url.query or url.fragment:
            raise ConfigError("ai.base_url must be an HTTPS API base URL")
        effort = ai_raw.get("reasoning_effort")
        if effort is not None and effort not in ("none", "low", "high", "max"):
            raise ConfigError("ai.reasoning_effort must be null, none, low, high or max")
        ai = AIConfig(base_url.rstrip("/"), model, token,
                      integer_setting(ai_raw, "timeout_seconds", 60, 1, 180), profile,
                      enabled(ai_raw, "position_limits_enabled", True), effort)
    chat = tg_raw.get("chat_id")
    if chat is not None:
        token = os.getenv("FOLLOWTRADE_TELEGRAM_TOKEN", "")
        if type(chat) is not int or chat <= 0 or not token:
            raise ConfigError("Telegram requires a positive private chat_id and FOLLOWTRADE_TELEGRAM_TOKEN")
        if not re.fullmatch(r"[0-9]+:[A-Za-z0-9_-]+", token):
            raise ConfigError("invalid Telegram token format")
        telegram = TelegramConfig(token, chat, enabled(tg_raw, "push_fills", True))
    database = Path(raw.get("database", "state/paper.sqlite3"))
    if not database.is_absolute():
        database = path.parent / database
    fixed = integer_setting(raw, "fixed_leverage", 3, 1, 125)
    ceiling = integer_setting(raw, "max_leverage", 10, 1, 125)
    if fixed > ceiling:
        raise ConfigError("fixed_leverage exceeds max_leverage")
    exit_policy = raw.get("exit_policy", "protected")
    if exit_policy not in ("protected", "leader_only"):
        raise ConfigError("exit_policy must be protected or leader_only")
    slip = decimal_setting(raw, "extra_slippage_fraction", "0.0005", "0", "0.1")
    deviation = decimal_setting(raw, "max_entry_deviation_fraction", "0.005", "0", "0.25")
    execution = load_execution(raw.get("execution", {}), ai, deviation)
    config = Config(
        portfolio, database, decimal_setting(raw, "starting_usdt", "1000", "1", "10000000"),
        integer_setting(raw, "poll_seconds", 30, 5, 300),
        integer_setting(raw, "max_signal_age_seconds", 300, 15, 300),
        decimal_setting(raw, "fixed_margin_fraction", "0.05", "0.0001", "1"), fixed, ceiling,
        decimal_setting(raw, "symbol_notional_fraction", "0.60", "0.0001", "20"),
        decimal_setting(raw, "gross_notional_fraction", "3.00", "0.0001", "20"),
        decimal_setting(raw, "margin_fraction", "0.40", "0.0001", "1"),
        deviation,
        decimal_setting(raw, "estimated_taker_fee_fraction", "0.0005", "0", "0.05"), slip,
        decimal_setting(raw, "minimum_notional_usdt", "10", "0.01", "100000"),
        decimal_setting(raw, "daily_loss_fraction", "0.05", "0.0001", "1"),
        decimal_setting(raw, "position_stop_fraction", "0.05", "0.0001", "0.99"), ai, telegram, execution,
        local_ai_enabled=enabled(ai_raw, "local_paper_enabled", True),
        order_limit=decimal_setting(raw, "order_notional_fraction", "0.15", "0.0001", "20"),
        exit_policy=exit_policy,
    )
    followers = load_followers(config, raw.get("followers", {}), path.parent)
    demo_follower = raw.get("demo_follower")
    if demo_follower is None:
        return replace(config, followers=followers)
    if not isinstance(demo_follower, str) or not any(name == demo_follower for name, _ in followers):
        raise ConfigError("demo_follower must name a configured follower")
    demo = next((account for account in execution if account.mode == "demo"), None)
    if demo is None:
        raise ConfigError("demo_follower requires execution.demo")
    followers = tuple((name, replace(profile, execution=(*profile.execution, demo)) if name == demo_follower else profile)
                      for name, profile in followers)
    return replace(config, execution=tuple(account for account in execution if account.mode != "demo"), followers=followers)
