> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# live_room_rerank — 直播带货流精排与品类打散开播时效重排

面向直播电商推荐流的纯 Python 3.11 标准库后端引擎（零第三方依赖），涵盖首屏位置偏置 IPS 纠偏、点击/停留/成交多目标精排、开播时长半衰期衰减、主播滑动曝光窗频控、冷启新主播坑位配额保量、品类滑动窗类 DPP 多样性重排、**断流重连场次归属裁定（同场续场 vs 换品类新场，热度/保量/频控/终排同口径）**以及终排落单对账审计。

## 核心业务流与跨模块状态传播

```
M8 session_attribution (场次归属裁定: 同场/新场边界 + 报告与整屏重试幂等)
        ↓ (SessionAttributionReceipt 统一 session_id 口径)
M1 position_ips_debiaser  (IPS 逆倾向加权 + 多通道分位数校准)
        ↓
M2 gmv_watch_ranker       (LogSumExp/Softmax 稳定多目标融合 + Welford 标准化 + Batch 不变性)
        ↓
M3 stream_freshness_decay (开播半衰期衰减 + 防未来成交穿越过滤 → 写入 SQLite WAL freshness_epochs;
                           同场续用原始场次时钟不重领预热, 新场用新段时钟且不背旧场热度)
        ↓
M4 host_window_limiter    (半开区间 [start, end) 滑动频控与冷却过滤 ←→ SQLite WAL host_exposure_windows;
                           (host,viewer,room,ts) 唯一索引硬去重)
        ↓
M6 newcomer_slot_booster  (最大余额法守恒分配新主播保量配额 ←→ SQLite WAL newcomer_quota_ledgers;
                           同 (session,host) 保量只结算一次 ←→ session_quota_settlements)
        ↓
M5 category_dpp_reranker  (品类滑动窗类 DPP 边际增益打散重排 + 空正样本安全指标)
        ↓
M7 live_slate_ledger      (扣减新主播配额 + 回写主播曝光记录 + 守恒对账 + SHA-256 回放审计 + 原子 JSON 导出;
                           幂等键 slate_idempotency_keys 保证重连重复上报/整屏重试不重复扣量、不重复记曝光;
                           旧终排 payload/digest 原样保留, 加表迁移不失效)
```

### 场次归属边界（M8 裁定口径）

- **同场续场 `same_session`**：同一主播、同一品类（可选子品类）、断流缺口 ≤ `reconnect_gap_seconds`（默认 300s，无时长证据的 `reconnect` 事件按短暂重连采信）、无显式重开标记；**换房不换品类且缺口短**仍算同场，逻辑 `session_id` 跨段稳定，M3 沿用首场开播时钟（不重拿预热）、跨房成交热度并入同场动量，M6 同 `(session_id, host_id)` 保量只扣一次，M4 曝光按真实印象逐次记录但回执挂同一 session。
- **新场 `new_session`**：显式重开、主播变更、**品类变更（换品类重开的热度硬隔离边界）**、子品类策略开启时的子品类变更、禁止换房策略下的换房、缺口超阈、场次时长超限，或无重连语义且无缺口证据的新段开始；新场使用新段时钟（合法重享预热）且不继承上一场成交热度。
- **幂等**：同一 `report_id`（或同一 `segment_id` 换报）重复上报返回原裁定并标 `duplicate_report`；整屏重试/重复落单按 `idempotency_key`（默认由 `request_id|viewer_id|request_ts` 派生的 slate 身份）返回原终排回执，不重跑配额扣减与曝光写入；曝光表另有唯一索引兜底。
- **兼容性**：规则升级只新增表/索引，不改写 `slate_commit_records` 旧行与 canonical payload；旧终排 SHA-256 回放与守恒审计继续通过。

## 快速启动（本地与 Docker）

### 1. 运行单元测试（纯标准库 `unittest`）

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
```

### 2. CLI 命令

```bash
# 运行标准两轮拉流示例（演示跨请求时效 epoch 递增、主播冷却频控与新主播配额扣减）
PYTHONPATH=src python3 -m live_room_rerank.cli demo

# 运行脏数据压力批次（±400 极端 logit、1e9 大偏置/常数列、未来成交时间穿越、全零正样本、batch=1 与 padding batch=6 不变性）
PYTHONPATH=src python3 -m live_room_rerank.cli degraded

# 运行断流重连场次归属五幕场景（同场续场/换房携热/重试幂等/重复上报/换品类新场），输出 12 项同口径不变式检查
PYTHONPATH=src python3 -m live_room_rerank.cli session scenario

# 仅裁定一份重连分段报告（回执写清两段是否同场）
PYTHONPATH=src python3 -m live_room_rerank.cli session attribute --input sample_data/session_report_example.json

# 执行单次重排并原子导出审计 JSON
PYTHONPATH=src python3 -m live_room_rerank.cli rerank --db-path data/live_room_rerank.sqlite3 --export-path exports/latest_slate.json

# 预览最大余额法配额或查询已持久化账本
PYTHONPATH=src python3 -m live_room_rerank.cli quota --preview --total-slots 7
PYTHONPATH=src python3 -m live_room_rerank.cli ledger --db-path data/live_room_rerank.sqlite3
```

### 3. 启动 HTTP 服务（`ThreadingHTTPServer`）

```bash
PYTHONPATH=src LIVE_RERANK_PORT=8000 python3 -m live_room_rerank.api
```

或使用 Docker Compose（宿主端口 `18210` 映射容器端口 `8000`，原生兼容 Apple Silicon arm64 与 x86_64）：

```bash
docker compose up --build -d
curl http://127.0.0.1:18210/healthz
curl http://127.0.0.1:18210/routes
```

## 目录结构

- `configs/live_rerank_policy.json`：位置纠偏、多目标权重、半衰期曲线、滑动频控、**场次归属边界**、配额与多样性策略配置
- `src/live_room_rerank/core/slate_store_db.py`：SQLite WAL 事务存储与原子 JSON 写入器（含场次注册表/分段报告/场次保量/幂等键表的加表迁移）
- `src/live_room_rerank/<domain_module>/`：8 个物理独立领域子包（M1..M7 + `session_attribution` M8），跨模块仅通过公开 `contracts.py` 与 `service.py` 衔接（另提供 `session_resolver.py`、`reconnect_session/` 兼容别名入口）
- `src/live_room_rerank/cli.py` 与 `api.py`：CLI 命令行与纯标准库 HTTP 调度接口（含 `session` 子命令与 `/api/v1/session/*` 路由）
- `sample_data/`：标准候选池、多轮观众请求、历史曝光与成交反馈、新主播配额计划、脏数据压力样本以及 `session_reconnect_scenario.json` 重连场次场景
