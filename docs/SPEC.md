# 契约规范与架构设计（SPEC）

## 1. 系统边界与运行环境

- **运行时**：Python 3.11 纯标准库（无任何第三方依赖，支持 `python:3.11-slim` 跨架构镜像秒级构建）
- **持久化**：SQLite 3 WAL 模式（`PRAGMA journal_mode = WAL`, `PRAGMA synchronous = NORMAL`）与同目录临时文件 `os.replace` 原子 JSON 导出
- **服务接口**：CLI（`python3 -m live_room_rerank.cli`）与 HTTP JSON API（`python3 -m live_room_rerank.api`，容器端口 `8000`，宿主端口 `18210`）

## 2. 模块依赖 DAG（严格无环）

```
session_attribution (M8)     ──→ core.slate_store_db
        ↓ (contracts: SessionAttributionReceipt)
position_ips_debiaser (M1)
        ↓ (contracts)
gmv_watch_ranker (M2)
        ↓ (contracts)
stream_freshness_decay (M3) ──→ core.slate_store_db
        ↓ (contracts)
host_window_limiter (M4)    ──→ core.slate_store_db
        ↓ (contracts)
newcomer_slot_booster (M6)  ──→ core.slate_store_db
        ↓ (contracts)
category_dpp_reranker (M5)
        ↓ (contracts & services)
live_slate_ledger (M7)      ──→ M1..M6 + M8 public facades + core.slate_store_db
```

M8 `session_attribution` 是横切的场次归属裁定子系统：它只依赖标准库与 `core.slate_store_db`，由 M7 在流水线最前端调用；M1..M6 不反向依赖 M8，场次口径通过 M7 编排时对候选时钟/反馈事件/配额用量的统一作用域注入生效。

所有跨模块调用仅允许导入目标模块的 `__init__.py`、`contracts.py` 或 `service.py`，禁止访问内部算法引擎文件（M7 编排器调用 M8 的纯引擎 helper 属于同一编排层，与既有调用各模块引擎函数的方式一致）。

## 3. 核心数据表结构（SQLite WAL）

| 表名 | 所属写入模块 | 主键 / 索引 | 核心字段与状态传播含义 |
| --- | --- | --- | --- |
| `freshness_epochs` | M3 `stream_freshness_decay` | `room_id` | 记录 `stream_start_ts`、`freshness_factor`、`valid_deal_count`、`leaked_future_events` 与递增 `epoch_version` |
| `host_exposure_windows` | M4 `host_window_limiter` | `exposure_id` + `(host_id, viewer_id, exposed_ts)` | 记录 `[window_start_ts, window_end_ts)` 半开窗曝光与 `window_version`，供下一轮请求执行频控和冷却 |
| `newcomer_quota_ledgers` | M6 `newcomer_slot_booster` | `(plan_id, bucket_key)` | 记录 `allocated_slots`、`consumed_slots`、`remaining_slots` 与 `quota_version`，严格保证 `allocated = consumed + remaining` |
| `slate_commit_records` | M7 `live_slate_ledger` | `slate_id` | 记录跨模块版本号、守恒审计结论 `conservation_passed`、`digest_sha256` 与完整回放 JSON（M8 后 payload 内新增 `session_attribution`/`session_quota_dedup` 键；旧行无此键但摘要仍可重算） |
| `stream_session_registry` | M8 `session_attribution` | `session_id` | 逻辑场次注册表：`host_id`、当前 `category`、首段/末段 segment 与 room、`session_start_ts`（同场连续时钟）、`segment_count`、规则版本 |
| `stream_session_segments` | M8 `session_attribution` | `report_id`（`segment_id` 唯一） | 每个分段上报：归属裁定 `attribution`（`first_segment`/`same_session`/`new_session`）、边界原因 `boundary_reason`、断流缺口、回执 JSON、关联 `settled_slate_id`；重复 `report_id`/`segment_id` 直接返回原裁定 |
| `session_quota_settlements` | M8 + M6 口径 | `(session_id, host_id, bucket_key)` | 同一场次同一主播的保量坑位只结算一次；`INSERT OR IGNORE` 使重复结算幂等 |
| `slate_idempotency_keys` | M7 | `idempotency_key` | 整屏重试/重复落单幂等映射 `key → slate_id`；默认键为 `slate:{deterministic_slate_id}` |

`host_exposure_windows` 另建唯一索引 `ux_host_exposure_dedup (host_id, viewer_id, room_id, exposed_ts)` 作为曝光硬去重兜底（旧库若已有重复行则跳过该唯一索引，由应用层幂等保证）；所有新表均以 `CREATE TABLE IF NOT EXISTS`  additive 迁移，不修改旧表与旧终排行。

## 4. 核心算法规则与守恒不变式

1. **IPS 位置纠偏（M1）**：倾向分数截断于 `[min_propensity, max_propensity]`，逆倾向权重上限 `max_weight_clip`，分通道计算 Kish 有效样本量 `ESS` 与分段线性分位数对齐。
2. **多目标精排稳定与批不变性（M2）**：
   - `stable_sigmoid`、`stable_logsumexp` 与 `stable_softmax` 全部执行最大值平移，支持 `±400` 极端 logit 无溢出。
   - `compute_welford_stats` 采用单遍 Welford 递推计算方差，零方差常量列标准化输出 `0.0`。
   - 单条打分仅依赖自身特征与固定参考统计量，显式剔除 `is_padding=True` 槽位，保证 `batch=1` 与 `padded batch=N` 得分绝对差为 `0.0`。
3. **开播半衰期与防穿越（M3）**：新开播 `warmup_grace_minutes` 内应用平滑预热增益，此后按 `0.5^((age - grace) / half_life)` 指数衰减并受底线 `min_decay_floor` 保护；成交动量事件强制校验 `event_ts <= request_ts`，拒绝任何未来事件。
4. **半开滑动窗频控（M4）**：时间归属统一采用左闭右开 `[window_start, window_end)`，精确右端点不计入前序窗口；同时校验冷却窗口 `[request_ts - cooldown_seconds, request_ts)`。
5. **最大余额法保量配额（M6）**：基于 `Decimal` 精确计算每档理论份额与小数余数，按余数降序补齐整数坑位并尊重上下限约束，事务扣减时禁止透支剩余配额。
6. **品类滑动窗打散与安全指标（M5）**：贪心类 DPP 边际增益在滑动窗上限与禁止相邻同品类约束下选排，并保护新主播剩余保量坑位；无正样本或空候选池时 `NDCG@K / Recall@K / Precision@K / MRR / MAP` 安全返回 `0.0` 并标记 `has_positive_labels=False`。
7. **账本守恒与回放（M7）**：每次落单强制核对 `len(slate) == sum(category_counts)`、单页主播唯一、配额扣减账实一致，并基于规范化 JSON 计算 SHA-256 摘要供事后回放验真。
8. **场次归属边界与同口径结算（M8）**：
   - 裁定输入为分段上报 `StreamSegmentReport`（`report_id`/`segment_id`/`host_id`/`room_id`/`category`/`segment_start_ts`/`event_kind`/`gap_seconds`/前驱段引用/显式重开标记）与持久化的场次注册表；输出 `SessionAttributionReceipt`，回执显式给出 `same_session` 布尔、两段描述、`session_id`、`boundary_reason`、连续时钟起点与去重标记。
   - **同场（续场）**：同主播 + 同品类（`require_same_subcategory` 开启时还需同子品类）+ 缺口 ≤ `reconnect_gap_seconds`（有缺口证据时；无证据的 `reconnect` 事件按短暂重连采信）+ 未超 `max_session_duration_seconds` + 无显式重开；`allow_room_migration=true` 时换房不切断场次。同场 M3 使用首场 `session_start_ts` 计算年龄/预热（重连不重领 `warmup_boost`），前驱房间成交事件重键到当前房并计入同场动量；M6 对 `(session_id, host_id)` 已结算的保量坑位在本次用量中豁免并重建 slate 使 `usage == receipt.delta` 守恒；M4 仍按真实印象记录曝光但所有回执共享同一 `session_id`。
   - **新场**：显式重开 / 主播变更 / 品类变更 / 可选子品类变更 / 禁止换房下换房 / 缺口超阈 / 时长超限 / 无重连语义且无缺口证据的新段；新场使用当前段起点作为时钟，M3 的 `stream_start_ts` 截断天然隔离上一场（含同房换品类）成交热度，新场次可独立结算保量。
   - **幂等**：重复 `report_id` 或同一 `segment_id` 的重复上报返回原裁定并置 `duplicate_report=true`，不新增分段行；整屏重试按 `idempotency_key`/确定性 `slate_id` 在任何副作用前返回已落单记录（`idempotent_replay=true`），不新增配额扣减与曝光行；曝光表唯一索引与 `INSERT OR IGNORE` 提供存储层兜底。
   - **向后兼容**：规则升级仅 additive 建表/索引；旧 `slate_commit_records` 行的 payload 与 digest 不被重写，`replay` 仍 `digest_match=true`；旧请求不带 `session_report` 时流水线行为与升级前完全一致。

## 5. HTTP API 路由清单

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `GET` | `/healthz` | 服务存活检查与当前策略版本 |
| `GET` | `/routes` | 返回完整路由清单 |
| `POST` | `/api/v1/rerank` | 执行 M1..M7 完整精排重排并落单（payload 可携带 `session_report`/`idempotency_key` 触发 M8 同口径场次结算与幂等） |
| `POST` | `/api/v1/session/settle` | 重连感知终排结算：先裁定场次归属，再执行 M1..M7（`/api/v1/rerank` 的语义别名） |
| `POST` | `/api/v1/session/attribute` | 仅裁定一份分段重连报告，返回两段是否同场的 `SessionAttributionReceipt`（重复报告幂等） |
| `POST` | `/api/v1/reconnect/attribute` | `/api/v1/session/attribute` 的兼容别名 |
| `GET` | `/api/v1/sessions/<session_id>` | 查询逻辑场次注册表与其全部分段裁定/关联终排 |
| `POST` | `/api/v1/debias/diagnose` | 执行 M1 位置偏置纠偏与通道分位数诊断 |
| `POST` | `/api/v1/rank/invariance` | 校验 M2 单条与拼批打分不变性 |
| `POST` | `/api/v1/quota/preview` | 预览 M6 最大余额法新主播配额分配 |
| `GET` | `/api/v1/quota/<plan_id>` | 查询已持久化的新主播配额账本 |
| `GET` | `/api/v1/ledger` | 列出最近落单的直播流终排记录 |
| `GET` | `/api/v1/ledger/<slate_id>` | 查看单条落单详情 |
| `POST` | `/api/v1/ledger/<slate_id>/replay` | 回放并验证 SHA-256 摘要与配额守恒 |
