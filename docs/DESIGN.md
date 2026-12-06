# 系统设计文档 · 直播带货流精排与品类打散开播时效重排（`live_room_rerank`）

## 1. 系统定位与架构概览

- 项目：4910 `live_room_rerank`（直播带货流精排与品类打散开播时效重排）
- 领域：AI/ML - 搜索与推荐
- 形态：纯后端（CLI/API，零第三方依赖，Python 3.11 标准库 + SQLite WAL）
- **业务对象与输出**：对象：直播间精排候选与开播热度/主播频控状态；结果：满足品类滑动窗打散与半衰期衰减的直播流终排单
- **运行与存储基线**：零第三方运行时依赖；持久化采用本地 SQLite WAL 事务与原子 JSON 快照写入，支持只读目录挂载下自动回退临时运行目录。

## 2. 子系统职责与模块边界

各功能子系统采用物理子包隔离，仅通过公开契约（`contracts.py` / `service.py` / `__init__.py`）交互，模块依赖保持严格有向无环图（DAG）。

| 子系统 | 核心职责 | 调用入口 | 关键源码 | 对应测试 |
| --- | --- | --- | --- | --- |
| `position_ips_debiaser` | 首屏位置曝光偏置 IPS/SNIPS 逆倾向加权纠偏与多通道分位数校准 | 模块门面 `service.py` | `src/live_room_rerank/position_ips_debiaser/contracts.py` `src/live_room_rerank/position_ips_debiaser/ips_calibrator.py` `src/live_room_rerank/position_ips_debiaser/service.py` | `tests/test_position_ips_debiaser.py` |
| `gmv_watch_ranker` | 点击/停留/下单多目标精排融合（LogSumExp/Softmax 稳定缩放、Welford 标准化、单条与拼批不变性） | 模块门面 `service.py` | `src/live_room_rerank/gmv_watch_ranker/contracts.py` `src/live_room_rerank/gmv_watch_ranker/fusion_scorer.py` `src/live_room_rerank/gmv_watch_ranker/service.py` | `tests/test_gmv_watch_ranker.py` |
| `stream_freshness_decay` | 开播时长半衰期指数衰减曲线、成交动量防未来时间穿越过滤与 SQLite WAL 时效 epoch 持久化 | 模块门面 `service.py` | `src/live_room_rerank/stream_freshness_decay/contracts.py` `src/live_room_rerank/stream_freshness_decay/half_life_engine.py` `src/live_room_rerank/stream_freshness_decay/service.py` | `tests/test_stream_freshness_decay.py` |
| `host_window_limiter` | 主播滑动曝光窗频控状态管理、冷却过滤与半开时段 `[start, end)` 严格归属校验 | 模块门面 `service.py` | `src/live_room_rerank/host_window_limiter/contracts.py` `src/live_room_rerank/host_window_limiter/exposure_guard.py` `src/live_room_rerank/host_window_limiter/service.py` | `tests/test_host_window_limiter.py` |
| `category_dpp_reranker` | 品类滑动窗多样性打散重排（贪心类 DPP 边际增益）与空正样本安全排序指标计算 | 模块门面 `service.py` | `src/live_room_rerank/category_dpp_reranker/contracts.py` `src/live_room_rerank/category_dpp_reranker/slate_optimizer.py` `src/live_room_rerank/category_dpp_reranker/service.py` | `tests/test_category_dpp_reranker.py` |
| `newcomer_slot_booster` | 冷启新主播坑位保量配额最大余额法守恒分配、候选提权与 SQLite WAL 事务配额扣减 | 模块门面 `service.py` | `src/live_room_rerank/newcomer_slot_booster/contracts.py` `src/live_room_rerank/newcomer_slot_booster/quota_allocator.py` `src/live_room_rerank/newcomer_slot_booster/service.py` | `tests/test_newcomer_slot_booster.py` |
| `live_slate_ledger` | 跨模块直播流终排编排、坑位与配额守恒对账、SHA-256 审计回放与原子 JSON 导出、落单幂等 | 模块门面 `service.py` | `src/live_room_rerank/live_slate_ledger/contracts.py` `src/live_room_rerank/live_slate_ledger/audit_reconciler.py` `src/live_room_rerank/live_slate_ledger/service.py` | `tests/test_live_slate_ledger.py` |
| `session_attribution` (M8) | 断流重连场次归属边界裁定（同场续场/新场）、报告与整屏重试幂等去重、统一 `session_id` 口径向热度/保量/频控/终排传播、场次注册表与兼容迁移 | 模块门面 `service.py` | `src/live_room_rerank/session_attribution/contracts.py` `src/live_room_rerank/session_attribution/attribution_engine.py` `src/live_room_rerank/session_attribution/service.py` `src/live_room_rerank/session_attribution/scenario.py` | `tests/test_session_attribution.py` |

## 3. 边界条件与可靠性设计

下表汇总系统在数值计算、时间窗口、并发版本、数据隔离及状态同步等关键边界上的工程保护策略：

| 边界场景 | 异常风险与背景 | 工程实现方案 | 代码位置 | 验证测试 |
| --- | --- | --- | --- | --- |
| 半开时间与数值区间边界 | M4 `host_window_limiter` | 滑动曝光窗与对齐时段边界采用闭区间会导致端点事件重复计数或遗漏；严格采用半开区间 `[window_start, window_end)` 判定归属 | `src/live_room_rerank/host_window_limiter/exposure_guard.py:19` | `tests/test_host_window_limiter.py::TestHostWindowLimiter::test_half_open_window_start_inclusive_and_end_exclusive` |
| 离散配额舍入守恒分配 | M6 `newcomer_slot_booster` | 新主播保量坑位按浮点比例直接四舍五入易产生总额漂移；使用基于 `Decimal` 的最大余额法（Hamilton）分配并校验总和守恒 | `src/live_room_rerank/newcomer_slot_booster/quota_allocator.py:24` | `tests/test_newcomer_slot_booster.py::TestNewcomerSlotBooster::test_largest_remainder_exact_conservation_with_equal_fractional_weights` |
| 极端得分数值溢出稳定性 | M2 `gmv_watch_ranker` | 极端 logit（如 `±400`）直接计算 `exp` 触发浮点溢出或 `NaN`；实现最大值平移 LogSumExp、稳定 Softmax 与分段安全 Sigmoid | `src/live_room_rerank/gmv_watch_ranker/fusion_scorer.py:29` | `tests/test_gmv_watch_ranker.py::TestGmvWatchRanker::test_extreme_logits_logsumexp_softmax_sigmoid_no_overflow` |
| 单趟方差归约与零方差保护 | M2 `gmv_watch_ranker` | 大偏置特征（`1e9 + delta`）朴素方差出现灾难性抵消、常数列标准化触发除零；采用单遍 Welford 递推与零方差安全置零 | `src/live_room_rerank/gmv_watch_ranker/fusion_scorer.py:64` | `tests/test_gmv_watch_ranker.py::TestGmvWatchRanker::test_welford_large_offset_avoids_catastrophic_cancellation` |
| 时序防穿越与折外隔离 | M3 `stream_freshness_decay` | 开播动量统计若未按请求时间 `request_ts` 截断将引入未来成交或未来开播时间穿越；严格过滤 `event_ts > request_ts` 并记录泄漏审计 | `src/live_room_rerank/stream_freshness_decay/half_life_engine.py:52` | `tests/test_stream_freshness_decay.py::TestStreamFreshnessDecay::test_future_deal_events_are_strictly_blocked` |
| 空集与零正样本安全评测 | M5 `category_dpp_reranker` | 全零正样本或空候选池计算 NDCG/Recall/MAP 时 `IDCG=0` 引发除零或 `NaN`；显式返回 `0.0` 并输出 `has_positive_labels=False` 标志 | `src/live_room_rerank/category_dpp_reranker/slate_optimizer.py:77` | `tests/test_category_dpp_reranker.py::TestCategoryDppReranker::test_all_zero_positive_labels_metrics_safe_without_zero_division` |
| 多路异构分数融合与位置纠偏 | M1 `position_ips_debiaser` | 深坑位极小或缺失倾向值导致 IPS 逆倾向权重方差爆炸，且多通道打分尺度偏移；执行倾向截断、权重上限裁剪与通道分位数校准 | `src/live_room_rerank/position_ips_debiaser/ips_calibrator.py:37` | `tests/test_position_ips_debiaser.py::TestPositionIpsDebiaser::test_propensity_clipping_blocks_weight_explosion` |
| 重连场次归属边界 | M8 `session_attribution` | “短暂重连一律新场”会重领开播预热、重复吃新人保量、拆两套回执；“换房一律并续场”又会让换品类重开背负上一场成交热度压制同档新主播；以同主播+同品类+断流缺口阈值+显式边界信号裁定，换房不换品类短缺口仍为同场，品类变更硬切新场 | `src/live_room_rerank/session_attribution/attribution_engine.py:86` | `tests/test_session_attribution.py::TestSessionAttributionBoundary::test_short_reconnect_same_room_continues_session` 与 `test_category_change_hard_severs_session` |
| 同场时钟与热度同口径 | M8→M3/M7 | 同场续场把候选 `stream_start_ts` 统一覆盖为首场起点，预热曲线不再在重连后归零；前驱房成交事件跨房重键并入同场动量；新场沿用新段起点并由 M3 因果截断隔离旧场热度 | `src/live_room_rerank/live_slate_ledger/audit_reconciler.py:311` | `tests/test_session_attribution.py::TestSessionSettlementEndToEnd::test_same_session_continuous_clock_and_quota_once` |
| 重复上报/整屏重试幂等 | M8+M7+core | 重复 `report_id`/`segment_id` 返回原裁定；整屏重试按幂等键在副作用前返回原终排；场次保量 `(session,host,bucket)` 主键与曝光 `(host,viewer,room,ts)` 唯一索引双层兜底，保证不重复扣保量、不重复记曝光 | `src/live_room_rerank/live_slate_ledger/audit_reconciler.py:286` | `tests/test_session_attribution.py::TestSessionSettlementEndToEnd::test_full_screen_retry_and_duplicate_report_have_no_double_effects` |
| 规则升级后旧终排不失效 | M7+core | 场次规则只 additive 新增 4 张表/索引，不重写 `slate_commit_records` 旧行与 canonical payload；旧记录无 `session_attribution` 键仍可按原 digest 回放 | `src/live_room_rerank/core/slate_store_db.py:103` | `tests/test_session_attribution.py::TestLegacyLedgerCompatibility::test_legacy_record_replays_with_same_digest_after_upgrade` |
| 单条与拼批推理结果一致性 | M2 `gmv_watch_ranker` | 批内统计泄漏或 padding 槽位参与计算会导致 `batch=1` 与拼批 `batch=6` 得分不一致；采用固定参考统计量与显式掩码剔除 padding 保证零偏差 | `src/live_room_rerank/gmv_watch_ranker/fusion_scorer.py:136` | `tests/test_gmv_watch_ranker.py::TestGmvWatchRanker::test_single_vs_padded_batch_invariance` |

## 4. 核心不变式与一致性约束

- **版本与缓存一致性**：每次策略、词典、特征契约或权限配置发生发布或回滚，均生成确定性配置指纹并同步失效关联子系统缓存。
- **并发写原子性**：所有状态切换均在 SQLite WAL 事务内执行版本校验与原子落盘，过期提交直接拒绝并保留错误码。
- **数值与边界稳定性**：概率归一化、方差归约与空集指标计算均经过极端值保护，确保无 `NaN` / `Inf` 或除零异常。

## 5. 运行边界与非目标范围

- 本系统定位为单机离线自足的检索/推荐核心引擎（CLI + 标准库 HTTP 服务），不依赖外部消息队列、分布式向量库或第三方 Python 运行时包。
- 持久化状态默认写入本地 SQLite WAL 数据库与原子 JSON 快照文件；容器部署支持纯标准库跨架构（`arm64` / `amd64`）无网运行。
