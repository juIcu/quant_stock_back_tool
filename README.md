# 量化选股工具 · 后端

基于 **FastAPI** 的 A 股 / ETF 量化选股与回测服务：多数据源行情采集、技术指标计算、条件选股、综合评分、板块/赛道标注、vectorbt 回测、定时增量更新。

> **本项目只做数据分析与回测，不包含任何自动实盘交易能力，不构成投资建议。**
>
> 配套前端仓库：[quant_stock_front_tool](https://github.com/juIcu/quant_stock_front_tool)

---

## 一、功能特性

- **行情采集**：股票 + ETF 日线（前复权），支持腾讯、东方财富、新浪、baostock 多数据源自动切换。
- **稳定性**：并发抓取、失败重试、连续失败熔断切源、断点续跑；某个源被限流时已入库数据不会丢失。
- **指标计算**：MA、MACD、RSI、ATR、量能、MACD 背离、趋势判定（上升 / 震荡 / 下降）。
- **条件选股**：支持技术面 + 基本面条件、AND / OR 组合、自定义趋势均线、权重覆盖。
- **综合评分**：条件匹配度、价格位置、量能、背离、趋势五项加权，输出 S / A / B / C 信号等级。
- **标的搜索**：按代码或名称搜索个股 / ETF，并按当前策略返回同一套评分（不要求满足筛选条件）。
- **板块 / 赛道**：行业板块 + 概念板块（创新药、半导体、机器人等），东方财富优先、新浪兜底，结果缓存 7 天。
- **回测**：基于 vectorbt，无未来函数（信号 `shift(1)`，次日开盘成交），股票 / ETF 费用区分。
- **定时任务**：APScheduler 每个交易日 15:30（Asia/Shanghai）自动增量更新并重算评分。
- **零外部数据库**：SQLite（WAL 模式），开箱即用。

## 二、技术栈

| 层 | 技术 |
| --- | --- |
| Web 框架 | FastAPI + Uvicorn |
| ORM / 存储 | SQLAlchemy + SQLite（WAL） |
| 数据采集 | akshare、baostock |
| 数据计算 | pandas、numpy |
| 回测 | vectorbt |
| 定时任务 | APScheduler |
| 配置 | PyYAML（`config.yaml`） |

Python 版本：**3.11**（已验证）。

## 三、目录结构

```text
tool-back/
├── app/
│   ├── main.py                 # FastAPI 入口：建表、启停调度器、板块数据后台预热
│   ├── config.py               # 配置加载（config.yaml + 默认值兜底）
│   ├── database.py             # SQLite 引擎 / 会话 / WAL
│   ├── models.py               # 数据表模型
│   ├── schemas.py              # Pydantic 请求模型
│   ├── utils.py                # JSON 安全转换等工具
│   ├── api/
│   │   ├── strategy.py         # 选股方案保存 / 列表
│   │   ├── stock.py            # 选股 / 搜索 / 标的详情
│   │   ├── backtest.py         # vectorbt 回测
│   │   └── data.py             # 手动刷新 / 任务状态
│   └── services/
│       ├── crawler.py          # 多数据源并发增量爬虫（腾讯/东财/新浪/baostock）
│       ├── indicators.py       # 指标 / 趋势 / 背离 / 打分 / 条件评估
│       ├── screener.py         # 选股主流程 + 全市场重算 + 指标缓存
│       ├── boards.py           # 板块 / 赛道采集与标注
│       ├── backtester.py       # vectorbt 回测封装
│       ├── scheduler.py        # APScheduler 定时任务
│       ├── tasks.py            # 抓取 → 板块更新 → 重算 流水线
│       └── task_state.py       # 任务进度 / 上次更新时间
├── config.yaml                 # 所有可调参数集中在这里
├── requirements.txt
├── run.py                      # 启动入口
└── data/                       # 本地生成：quant.db / 日志 / 任务状态（已 gitignore）
```

## 四、快速开始

### 1. 环境要求

- Python 3.11（3.10+ 理论可用）
- 可访问腾讯 / 东方财富 / 新浪等行情接口的网络

### 2. 安装依赖

```bash
cd tool-back
python -m venv .venv
# Windows
.venv\Scripts\activate
# macOS / Linux
# source .venv/bin/activate

pip install -r requirements.txt
```

### 3. 启动服务

```bash
python run.py
```

- 服务地址：<http://127.0.0.1:8000>
- 接口文档：<http://127.0.0.1:8000/docs>
- 首次启动会自动创建 `data/quant.db` 和所有数据表。

也可以直接使用虚拟环境解释器，避免忘记激活：

```powershell
cd E:\path\to\tool-back
.\.venv\Scripts\python.exe run.py
```

### 4. 首次拉取数据

数据库初始为空，需要先抓取一次行情。两种方式任选：

- 打开前端点【手动刷新行情数据】；
- 或调用接口：

```bash
curl -X POST http://127.0.0.1:8000/api/data/refresh \
  -H "Content-Type: application/json" \
  -d "{}"
```

首次全量回补（默认从 `20200101` 开始）耗时较长，可先在 `config.yaml` 把
`crawler.max_symbols` 改成 `200` 做小范围验证，确认没问题后再改回 `0`（全市场）。

全量重建（分红除权后建议定期执行）：

```json
{ "full": true, "recompute": true }
```

## 五、配置说明（`config.yaml`）

所有可调参数集中在 `config.yaml`，代码中不硬编码；修改后重启服务或触发一次刷新即可生效。
也可以通过环境变量 `QUANT_CONFIG` 指定其它配置文件路径。

| 配置段 | 关键项 | 说明 |
| --- | --- | --- |
| `app` | `host` / `port` / `cors_origins` | 服务监听地址与跨域 |
| `database` | `path` / `timeout` | SQLite 路径与写锁超时 |
| `crawler` | `max_workers` / `batch_size` / `delay_*` | 并发数与请求节奏，过高容易触发限流 |
| `crawler` | `stock_history_sources` / `etf_history_sources` | 日线数据源优先级 |
| `crawler` | `stock_spot_sources` / `etf_spot_sources` | 标的池快照数据源优先级 |
| `crawler` | `max_consecutive_failures` / `retry_*` | 熔断阈值与重试退避 |
| `crawler` | `history_start` / `max_symbols` | 首次回补起点 / 调试数量限制（0 = 全市场） |
| `crawler` | `exclude_st` / `exclude_bj` / `min_price` | 标的过滤；低价过滤**仅对股票生效**，ETF 不受 1 元限制 |
| `crawler` | `fetch_fundamental` | 是否抓取 PE / PB / ROE / 营收增速 |
| `scheduler` | `enabled` / `hour` / `minute` / `timezone` | 交易日定时任务 |
| `indicator` | `ma_windows` / `macd` / `rsi` / `atr` | 指标参数 |
| `trend` | `short_ma` / `medium_ma` / `long_ma` | 趋势判定均线，策略可覆盖 |
| `score` | `weights` / `level_thresholds` | 综合评分权重与 S/A/B/C 阈值 |
| `screener` | `min_bars` / `min_avg_amount` | 标的池过滤与计算量控制 |
| `screener` | `cache_enabled` / `cache_bars` | 指标缓存（同一交易日重复筛选直接复用） |
| `boards` | `refresh_days` / `prefer_em` / `*_keywords` | 板块数据刷新周期、数据源优先级与关键词 |
| `backtest` | `commission` / `slippage` / `stamp_duty` / `transfer_fee` | 回测费用参数 |
| `logging` | `level` / `file` | 日志级别与文件 |

## 六、API 一览

统一响应体：

```json
{ "code": 0, "message": "ok", "data": {} }
```

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/api/strategy/save` | 保存 / 覆盖选股方案 |
| GET | `/api/strategy/list` | 选股方案列表 |
| POST | `/api/stock/filter` | 执行选股，返回 TOP 榜、趋势、评分、等级、板块 |
| POST | `/api/stock/search` | 按代码/名称搜索个股或 ETF，按当前策略返回评分 |
| GET | `/api/stock/detail` | 单标的 K 线、指标、信号与回测摘要 |
| POST | `/api/backtest/run` | 运行 vectorbt 回测 |
| POST | `/api/data/refresh` | 手动刷新行情（增量 / 全量）并自动重算 |
| GET | `/api/data/task-status` | 定时任务状态、刷新进度、数据库统计 |

搜索示例：

```bash
curl -X POST http://127.0.0.1:8000/api/stock/search \
  -H "Content-Type: application/json" \
  -d '{
    "keyword": "恒瑞",
    "limit": 10,
    "logic": "AND",
    "conditions": [{"field": "close", "op": "above", "target": "ma20"}],
    "trend_params": {"short_ma": 5, "medium_ma": 20, "long_ma": 60}
  }'
```

## 七、数据库表

| 表 | 说明 |
| --- | --- |
| `kline_daily` | 行情 K 线（股票 + ETF，前复权），`(symbol, trade_date)` 唯一 |
| `strategy_config` | 选股方案（条件 JSON、AND/OR、趋势参数、权重覆盖） |
| `daily_pick_result` | 每日选股结果（`strategy_id=0` 为全市场评分快照） |
| `stock_info` | 标的基础信息 + 基本面快照（PE / PB / ROE / 营收增速） |
| `board_member` | 板块 / 赛道成分（行业 + 概念），由 `services/boards.py` 定期刷新 |

## 八、数据源与稳定性说明

- 股票日线：腾讯 → 东方财富 → 新浪 → baostock
- ETF 日线：东方财富 → 新浪 → baostock
- 股票快照：腾讯 → 东方财富 → 新浪；ETF 快照：东方财富 → 新浪
- 连续失败达到 `max_consecutive_failures` 次自动熔断并切换下一个源；全部熔断才中止任务，已入库数据保留，下次可续跑。
- 东方财富 `push2` 接口在频繁请求后可能临时限流；板块数据会自动切换新浪兜底，此时行业分类会略粗（例如“电子/通信”），恢复后自动更新为更细的行业（例如“半导体”）。
- akshare 接口字段与可用性可能随上游变化，代码已做列名兼容与单标的容错，但无法保证第三方接口永久稳定。

## 九、开发约定

- **无未来函数**：指标只使用当日及历史数据；回测信号必须 `shift(1)` 后按次日开盘成交，禁止 `shift(-n)`。
- **前复权**：抓取使用前复权；`full=true` 会先删除该标的旧数据再重写，避免复权因子变化导致历史价格错位。
- **费用区分**：佣金 / 过户费双边；印花税仅股票卖出收取，ETF 自动置零。
- **参数集中**：新增可调参数请加到 `config.yaml` 并通过 `settings.get("a.b.c", default)` 读取。
- **注释**：复杂逻辑（熔断、缓存、评分、板块匹配）需保留说明性注释。

## 十、免责声明

本项目仅用于个人学习、研究与数据分析，**不构成任何投资建议**，也不提供任何自动下单能力。
历史回测表现不代表未来收益，请自行承担使用风险。
