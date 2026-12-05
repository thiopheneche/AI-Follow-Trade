# AI Follow Trade

自托管的币安 U 本位合约跟单机器人。监控带单员的公开成交，按固定规则或 AI 策略决定跟单仓位和杠杆，支持本地模拟、币安 Demo 和实盘。

## 快速开始

需要 Python 3.9+。程序使用 Python 标准库和 SQLite，可在本机或 Linux VPS 上运行。

1. 将 `config.example.json` 复制为 `config.json`。
2. 在 `config.json` 中填写要跟踪的 `portfolio_id`，并设置预算、仓位和杠杆上限。
3. 检查成交源和行情，再启动本地模拟。

   ```sh
   python -m followtrade --config config.json --once
   python -m followtrade --config config.json
   ```

成交默认每 30 秒查询一次。首次采集建立基线，后续新成交才进入跟单流程。跟单受敞口、保证金和杠杆上限约束。信号、策略结果和成交记录保存在 SQLite。

## Telegram

用 BotFather 创建机器人并向它发送一条私聊消息。将 `getUpdates` 返回的 `message.chat.id` 填入 `telegram.chat_id`，通过环境变量 `FOLLOWTRADE_TELEGRAM_TOKEN` 提供 Bot Token。绑定后可接收成交、AI 决策、委托回报和未下单原因。

本地模拟继续记账，成交和 AI 决策不主动推送。用 `/positions paper`、`/pnl paper`、`/history paper` 或 `/trades` 查询本地模拟。

| 指令 | 用途 |
| --- | --- |
| `/status`、`/positions` | 查看运行状态和币安 Demo／实盘持仓 |
| `/pnl` | 查看币安账户权益、浮动盈亏及今日已实现净额，按北京时间统计 |
| `/history [exchange\|all\|paper\|demo\|live] [页码]` | 查看逐单成交量、均价、已实现盈亏和手续费，默认只看币安账户 |
| `/orders` | 查看币安委托和跟单跳过原因 |
| `/trader <ID>` | 切换带单员，也支持币安带单详情链接 |
| `/followers` | 查看并行跟踪的带单员和账户 |
| `/paper`、`/demo`、`/live` | 选择新开仓使用本地模拟、币安 Demo 或实盘 |
| `/help` | 查看全部指令 |

切换带单员会等待旧仓位和委托处理完毕。切换执行账户只影响新开仓。

手动减仓后，Bot 会核对币安的只减仓成交。成交完全解释数量差额后，Bot 会更新账本并继续跟单。

## 并行跟单

每位新增带单员使用独立的币安实盘子账户和 SQLite 数据库。要先监控成交，在 `config.json` 添加一条 `followers` 配置，例如 `"followers": {"second": {"portfolio_id": "1234567890"}}`。

在 VPS 的交互式终端绑定新建子账户，将组合 ID 换成实际值。在提示时录入该子账户的 API Key 和 Secret。

```sh
python3 deploy/configure-binance.py mainnet --follower second --portfolio-id 1234567890
```

账户验证通过后，用 `/live @second` 开启新开仓，`/paper @second` 暂停新开仓并继续处理已有仓位。用 `/status @second`、`/pnl @second`、`/history @second` 和 `/orders @second` 查看该账户。删除带单员配置前，先暂停新开仓并确认仓位和委托已经结清。

Demo 空仓且待核对委托结清后，可将 `demo_follower` 设为带单员名称，例如 `"demo_follower": "second"`。重新启动后用 `/demo @second` 开启该带单员的 Demo 跟单。

## 可选配置

- **AI 策略** · 设置 `ai.enabled`、`ai.base_url`、`ai.model`、`ai.trader_profile`，并通过 `FOLLOWTRADE_AI_KEY` 提供模型密钥。只在币安账户使用 AI 时，将 `ai.local_paper_enabled` 设为 `false`。
- **币安账户** · 在已配置 `ai-follow-trade.service` 的 VPS 上运行 `python3 deploy/configure-binance.py demo` 或 `python3 deploy/configure-binance.py mainnet`，录入并验证对应的 HMAC 凭据。实盘使用真实资金。
- **只读查询** · 运行 `python -m followtrade.trader PORTFOLIO_ID --history-page 1` 查看带单账户保证金、公开持仓和历史仓位。

`max_entry_deviation_fraction` 设置相对带单成交价的不利入场价差上限。可在 `execution.demo` 或 `execution.mainnet` 下单独设置。用 `/mode` 查看各币安账户的生效值。

DeepSeek 可设置 `ai.reasoning_effort` 为 `low`，减少思考耗时；`null` 使用服务商默认值，官方 DeepSeek 默认为 `high`。该参数直接传给 API，无需给模型名添加 `-fast`。程序记录请求开始、响应耗时和失败原因。

AI 的 `ai.position_limits_enabled` 设为 `false` 时，开仓金额和新仓杠杆由模型判断，取消额外的单笔、单标的、总敞口、保证金占用及杠杆上限。程序读取币安合约档位，按实际可用保证金和交易规则执行；已有仓位加仓沿用当前合约杠杆，价格保护继续生效。

币安子账户有单独的杠杆限制时，可设置 `execution.mainnet.max_initial_leverage`。例如设为 `5`，模型会在 1 至 5 倍之间选择，并遵守更低的合约档位上限。

`exit_policy` 设为 `leader_only` 时，币安跟单和本地模拟只跟随带单员减仓、全平，不按自身浮亏或日亏损主动退出。设为 `protected` 则额外启用 `position_stop_fraction` 和 `daily_loss_fraction`。用 `/mode` 查看当前退出策略；币安强平不受该配置控制。

固定策略仍使用 `order_notional_fraction` 等限额：单笔 15%、单标的 60%、全账户 300%、保证金 40%。将 `ai.position_limits_enabled` 设为 `true` 可让 AI 同样使用这些限额。Demo 的 `execution.demo.budget_usdt` 设为 `null` 时按账户实际权益计算。

AI 可读取按交易员 ID 缓存的历史仓位先验，包括历史杠杆、首仓和加仓占该轮峰值数量的比例。先验缺失或超过 7 天时不使用，历史数据不会替代现有仓位限制。采集并写入正在使用的数据库：

```sh
python -m followtrade.prior <portfolioId> --database /path/to/state.sqlite3 --raw public-evidence.json --output sizing-prior.json
```

只有数量能够完整对齐的已平仓轮次参与首仓和加仓统计。缺少同期权益时，账户仓位比例保持未知。
可通过 `--assumed-capital-usdt 3000000` 额外按用户估计的资金基数计算仓位和单笔成交比例；AI 会将其作为假设情景读取，与币安实测字段分开标注。

## 测试

```sh
python -m unittest discover -s tests
```

`compare_reasoning.py --cases CASES.json --output RESULTS.json` 可对固定输入比较 `low`、`high`，每档重复两次。只使用 `FOLLOWTRADE_AI_KEY` 调用模型，不提交交易。
