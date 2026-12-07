# 系统设计文档 · 机场货站冷库库位增量索引与撤位回滚（`cold_bay_index`）

## 1. 系统定位与架构概览

- 领域：AI/ML - 搜索与推荐
- 核心机制：对航空货站冷库温区库位变更流执行 UTC 半开区间规整，构建不可变元组倒排索引段并按航线分片落盘至 `contextlib.closing` SQLite WAL 世代环；支持基于 RRF + IPS 位置去偏的多路冷库位检索、Batch 不变性掩码评分、空集保护 IR 评估，以及制冷机组告警撤位回滚、SHA-256 摘要缓存失效与僵尸库位清零审计。
- 使用者与场景：航空货站冷链调度员检索实时可用温区冷库位；制冷监控告警触发时原子撤位或回滚索引世代并核验零僵尸库位。
- **业务对象与输出**：对象：航空货站冷库温区库位变更流与航线分片倒排索引段；结果：一致可订冷库位发布快照与机组告警撤位回滚凭证
- **运行与存储基线**：零第三方运行时依赖；持久化采用本地 SQLite WAL 事务与原子 JSON 快照写入，支持只读目录挂载下自动回退临时运行目录。

## 2. 子系统职责与模块边界

各功能子系统采用物理子包隔离，仅通过公开契约（`contracts.py` / `service.py` / `__init__.py`）交互，模块依赖保持严格有向无环图（DAG）。

| 子系统 | 核心职责 | 调用入口 | 关键源码 | 对应测试 |
| --- | --- | --- | --- | --- |
| 冷库变更流规整 (`cargo_bay_stream`) | 规整变更流 UTC 时窗并隔离异常记录 | `POST /api/stream/ingest` | `src/cold_bay_index/cargo_bay_stream/stream_normalizer.py` `src/cold_bay_index/cargo_bay_stream/contracts.py` `src/cold_bay_index/cargo_bay_stream/service.py` | `tests/test_cargo_bay_stream.py` |
| 航线倒排索引段 (`thermal_inverted_seg`) | 构建不可变元组倒排段与墓碑剔除 | `POST /api/epoch/publish` | `src/cold_bay_index/thermal_inverted_seg/posting_segment.py` `src/cold_bay_index/thermal_inverted_seg/contracts.py` `src/cold_bay_index/thermal_inverted_seg/service.py` | `tests/test_thermal_inverted_seg.py` |
| 货站世代指针环 (`apron_epoch_ring`) | 原子推进发布世代并校验时窗与乐观锁 | `GET /api/epoch/head` | `src/cold_bay_index/apron_epoch_ring/epoch_pointer.py` `src/cold_bay_index/apron_epoch_ring/contracts.py` `src/cold_bay_index/apron_epoch_ring/service.py` | `tests/test_apron_epoch_ring.py` |
| 冷库位检索器 (`cold_slot_searcher`) | 执行 RRF+IPS 去偏排序、批不变性评分与急单替代库位独立排位 | `POST /api/search` | `src/cold_bay_index/cold_slot_searcher/rank_calibrator.py` `src/cold_bay_index/cold_slot_searcher/contracts.py` `src/cold_bay_index/cold_slot_searcher/service.py` | `tests/test_cold_slot_searcher.py` `tests/test_substitute_slot_search.py` |
| 制冷故障撤位 (`chiller_fault_revoke`) | 识别温控超限告警、撤位回滚并清缓存 | `POST /api/chiller/revoke` | `src/cold_bay_index/chiller_fault_revoke/fault_rollback.py` `src/cold_bay_index/chiller_fault_revoke/contracts.py` `src/cold_bay_index/chiller_fault_revoke/service.py` | `tests/test_chiller_fault_revoke.py` |
| 僵尸库位清扫 (`ghost_bay_sweeper`) | 对账倒排段与库位注册表清零僵尸库位 | `POST /api/sweeper/run` | `src/cold_bay_index/ghost_bay_sweeper/sweeper_reconcile.py` `src/cold_bay_index/ghost_bay_sweeper/contracts.py` `src/cold_bay_index/ghost_bay_sweeper/service.py` | `tests/test_ghost_bay_sweeper.py` |
| 货站索引台账 (`apron_index_ledger`) | 记录发布快照与回滚凭证并审计不变量 | `GET /api/ledger` | `src/cold_bay_index/apron_index_ledger/ledger_verifier.py` `src/cold_bay_index/apron_index_ledger/contracts.py` `src/cold_bay_index/apron_index_ledger/service.py` | `tests/test_apron_index_ledger.py` |

## 3. 边界条件与可靠性设计

下表汇总系统在数值计算、时间窗口、并发版本、数据隔离及状态同步等关键边界上的工程保护策略：

| 边界场景 | 异常风险与背景 | 工程实现方案 | 代码位置 | 验证测试 |
| --- | --- | --- | --- | --- |
| 半开时间与数值区间边界 | 相邻班次库位时窗 `[t0, t1)` 与 `[t1, t2)` 端点归属；直觉处理易导致：两端闭合重复计入同一秒/同一吨时容量 | 严格采用半开区间 `[valid_from, valid_until)` 判定与积分 | `src/cold_bay_index/cargo_bay_stream/stream_normalizer.py:13` | `tests/test_cargo_bay_stream.py::TestCargoBayStream::test_half_open_boundary_no_double_counting` |
| 版本生效时间窗重叠控制 | 同处于 STAGED/PUBLISHED 的两个世代航班窗重叠；直觉处理易导致：并存两套有效世代导致路由歧义 | 检测半开时窗交集并显式抛出 `EPOCH_WINDOW_OVERLAP` | `src/cold_bay_index/apron_epoch_ring/epoch_pointer.py:55` | `tests/test_apron_epoch_ring.py::TestApronEpochRing::test_overlapping_staged_and_published_windows_flagged` |
| 并发更新乐观锁冲突拦截 | 过期进程或并发写入试图覆盖新生效世代；直觉处理易导致：后提交覆盖前序发布或回滚状态 | `EpochDatabase.cas_epoch_transition` 事务校验 `expected_lock_version` | `src/cold_bay_index/core/epoch_db.py:216` | `tests/test_apron_epoch_ring.py::TestApronEpochRing::test_stale_lock_version_rejected_without_overwriting_published_head` |
| 极端得分数值溢出稳定性 | 温差适配得分极值 `±500` 直接计算 `exp`；直觉处理易导致：发生数值上溢 `inf` 或全零下溢 `NaN` | `shifted_logsumexp` 与 `shifted_softmax` 最大值平移保护 | `src/cold_bay_index/cold_slot_searcher/rank_calibrator.py:13` | `tests/test_cold_slot_searcher.py::TestColdSlotSearcher::test_shifted_softmax_handles_extreme_500_logits` |
| 空集与零正样本安全评测 | 查询无命中或相关集合为空时计算 P/R/NDCG；直觉处理易导致：直接 `hits / len(top_k)` 抛出 `ZeroDivisionError` | 显式返回 `EMPTY_HIT_SET` / `EMPTY_RELEVANT_SET` 并安全归零 | `src/cold_bay_index/cold_slot_searcher/rank_calibrator.py:173` | `tests/test_cold_slot_searcher.py::TestColdSlotSearcher::test_empty_hit_set_and_zero_relevant_metrics_no_zero_division` |
| 多路异构分数融合与位置纠偏 | BM25 分数与温区概率量纲差异及首屏曝光偏置；直觉处理易导致：BM25 放大后淹没温区契合度且尾部库位被压制 | RRF 秩融合 + IPS 逆倾向加权纠偏，缩放常数倍不改排序 | `src/cold_bay_index/cold_slot_searcher/rank_calibrator.py:52` | `tests/test_cold_slot_searcher.py::TestColdSlotSearcher::test_rrf_ips_scale_invariant_and_position_debiased` |
| 单条与拼批推理结果一致性 | 拼批动态 Padding 后同一查询得分漂移或泄漏；直觉处理易导致：Padding 值参与最大值平移或分母求和 | 仅在 `mask == 1` 有效位置计算 Softmax，全掩码行安全置零 | `src/cold_bay_index/cold_slot_searcher/rank_calibrator.py:148` | `tests/test_cold_slot_searcher.py::TestColdSlotSearcher::test_batch_invariance_with_dynamic_padding_masks` |
| 版本与参数变更缓存自动失效 | 制冷告警撤位或世代回滚后命中旧版查询缓存；直觉处理易导致：已撤位冷库位继续被陈旧缓存返回给调度端 | 绑定 `epoch_id + segment_digest + tombstone_digest + policy_digest` 清理旧缓存 | `src/cold_bay_index/chiller_fault_revoke/fault_rollback.py:67` | `tests/test_chiller_fault_revoke.py::TestChillerFaultRevoke::test_consecutive_excursion_triggers_revocation_and_invalidates_cache` |
| 急单近温替代库位误配 | 找不到完全匹配库位时直接拒单会漏掉有余量的近温库，放宽又可能错配；直觉处理易导致：跨温区位混入主结果、替代位与正选位混排、规则更新后旧缓存串用新口径 | 主结果只收目标温区且资质齐全；替代需 `urgent + allow_substitution` 双开关，先按温区兼容性图与温差容限筛选、再在替代种群内独立排位并逐条记录降权原因；容限与规则纳入 `policy_digest`，摘要变化即未命中并清理旧缓存 | `src/cold_bay_index/cold_slot_searcher/rank_calibrator.py` `src/cold_bay_index/cold_slot_searcher/service.py` | `tests/test_substitute_slot_search.py::TestSubstituteSlotSearch::test_urgent_opt_in_returns_compatible_substitutes_ranked_separately` |

## 4. 核心不变式与一致性约束

- 零僵尸守恒：任意已发布世代经 `ghost_bay_sweeper` 核验，`indexed_live_bays` 中不得包含任何 `REVOKED` 或超出 `valid_until` 的库位（`ghost_count == 0`）。
- 批不变性与缓存一致性：`batch=1` 与混长动态 Padding 批推理最大绝对误差 `< 1e-6`，且撤位切代后 `search_cache` 中不存在 `cache_digest != head.combined_digest` 的陈旧条目。
- 替代位隔离不变量：`hits`（主结果）与 `substitute_hits`（替代结果）库位集合互不相交；主结果库位温区恒等于查询目标温区且必备资质齐全；替代位仅在双开关开启、温区兼容且温差不超过容限时出现，每条均带非空 `downweight_reason`。温差容限或替代规则变更必然改变 `policy_digest`，同一查询按新口径重算且不命中旧缓存。

## 5. 运行边界与非目标范围

- 当前冷库索引按单机场货站本地航线分片构建，多枢纽跨场站联邦检索路由需在上层调度网关完成汇总。
