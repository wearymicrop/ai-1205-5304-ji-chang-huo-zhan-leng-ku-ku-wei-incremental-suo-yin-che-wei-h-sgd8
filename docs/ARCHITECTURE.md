# 架构与核心设计 · cold_bay_index — 机场货站冷库库位增量索引发布与温控故障撤位回滚引擎

- **运行栈**：Python 3.11 标准库（CLI + HTTP JSON API + SQLite WAL）
- **核心机制**：对航空货站冷库温区库位变更流执行 UTC 半开区间规整，构建不可变元组倒排索引段并按航线分片落盘至 `contextlib.closing` SQLite WAL 世代环；支持基于 RRF + IPS 位置去偏的多路冷库位检索、Batch 不变性掩码评分、空集保护 IR 评估，以及制冷机组告警撤位回滚、SHA-256 摘要缓存失效与僵尸库位清零审计。
- **业务场景**：航空货站冷链调度员检索实时可用温区冷库位；制冷监控告警触发时原子撤位或回滚索引世代并核验零僵尸库位。

## 子系统与模块边界

| 子系统 | 核心职责 | 核心源码 | 单元测试 |
| --- | --- | --- | --- |
| 冷库变更流规整 (`cargo_bay_stream`) | 规整变更流 UTC 时窗并隔离异常记录 | `src/cold_bay_index/cargo_bay_stream/stream_normalizer.py` `src/cold_bay_index/cargo_bay_stream/contracts.py` `src/cold_bay_index/cargo_bay_stream/service.py` | `tests/test_cargo_bay_stream.py` |
| 航线倒排索引段 (`thermal_inverted_seg`) | 构建不可变元组倒排段与墓碑剔除 | `src/cold_bay_index/thermal_inverted_seg/posting_segment.py` `src/cold_bay_index/thermal_inverted_seg/contracts.py` `src/cold_bay_index/thermal_inverted_seg/service.py` | `tests/test_thermal_inverted_seg.py` |
| 货站世代指针环 (`apron_epoch_ring`) | 原子推进发布世代并校验时窗与乐观锁 | `src/cold_bay_index/apron_epoch_ring/epoch_pointer.py` `src/cold_bay_index/apron_epoch_ring/contracts.py` `src/cold_bay_index/apron_epoch_ring/service.py` | `tests/test_apron_epoch_ring.py` |
| 冷库位检索器 (`cold_slot_searcher`) | 执行 RRF+IPS 去偏排序与批不变性评分 | `src/cold_bay_index/cold_slot_searcher/rank_calibrator.py` `src/cold_bay_index/cold_slot_searcher/contracts.py` `src/cold_bay_index/cold_slot_searcher/service.py` | `tests/test_cold_slot_searcher.py` |
| 制冷故障撤位 (`chiller_fault_revoke`) | 识别温控超限告警、撤位回滚并清缓存 | `src/cold_bay_index/chiller_fault_revoke/fault_rollback.py` `src/cold_bay_index/chiller_fault_revoke/contracts.py` `src/cold_bay_index/chiller_fault_revoke/service.py` | `tests/test_chiller_fault_revoke.py` |
| 僵尸库位清扫 (`ghost_bay_sweeper`) | 对账倒排段与库位注册表清零僵尸库位 | `src/cold_bay_index/ghost_bay_sweeper/sweeper_reconcile.py` `src/cold_bay_index/ghost_bay_sweeper/contracts.py` `src/cold_bay_index/ghost_bay_sweeper/service.py` | `tests/test_ghost_bay_sweeper.py` |
| 货站索引台账 (`apron_index_ledger`) | 记录发布快照与回滚凭证并审计不变量 | `src/cold_bay_index/apron_index_ledger/ledger_verifier.py` `src/cold_bay_index/apron_index_ledger/contracts.py` `src/cold_bay_index/apron_index_ledger/service.py` | `tests/test_apron_index_ledger.py` |

## 关键工程约束与不变量

| 约束编号 | 边界场景与工程实现 | 实现位置 | 回归测试 |
| --- | --- | --- | --- |
| INV-01 | 相邻班次库位时窗 `[t0, t1)` 与 `[t1, t2)` 端点归属：严格采用半开区间 `[valid_from, valid_until)` 判定与积分 | `src/cold_bay_index/cargo_bay_stream/stream_normalizer.py:13` | `tests/test_cargo_bay_stream.py::TestCargoBayStream::test_half_open_boundary_no_double_counting` |
| INV-02 | 同处于 STAGED/PUBLISHED 的两个世代航班窗重叠：检测半开时窗交集并显式抛出 `EPOCH_WINDOW_OVERLAP` | `src/cold_bay_index/apron_epoch_ring/epoch_pointer.py:55` | `tests/test_apron_epoch_ring.py::TestApronEpochRing::test_overlapping_staged_and_published_windows_flagged` |
| INV-03 | 过期进程或并发写入试图覆盖新生效世代：`EpochDatabase.cas_epoch_transition` 事务校验 `expected_lock_version` | `src/cold_bay_index/core/epoch_db.py:216` | `tests/test_apron_epoch_ring.py::TestApronEpochRing::test_stale_lock_version_rejected_without_overwriting_published_head` |
| INV-04 | 温差适配得分极值 `±500` 直接计算 `exp`：`shifted_logsumexp` 与 `shifted_softmax` 最大值平移保护 | `src/cold_bay_index/cold_slot_searcher/rank_calibrator.py:13` | `tests/test_cold_slot_searcher.py::TestColdSlotSearcher::test_shifted_softmax_handles_extreme_500_logits` |
| INV-05 | 查询无命中或相关集合为空时计算 P/R/NDCG：显式返回 `EMPTY_HIT_SET` / `EMPTY_RELEVANT_SET` 并安全归零 | `src/cold_bay_index/cold_slot_searcher/rank_calibrator.py:173` | `tests/test_cold_slot_searcher.py::TestColdSlotSearcher::test_empty_hit_set_and_zero_relevant_metrics_no_zero_division` |
| INV-06 | BM25 分数与温区概率量纲差异及首屏曝光偏置：RRF 秩融合 + IPS 逆倾向加权纠偏，缩放常数倍不改排序 | `src/cold_bay_index/cold_slot_searcher/rank_calibrator.py:52` | `tests/test_cold_slot_searcher.py::TestColdSlotSearcher::test_rrf_ips_scale_invariant_and_position_debiased` |
| INV-07 | 拼批动态 Padding 后同一查询得分漂移或泄漏：仅在 `mask == 1` 有效位置计算 Softmax，全掩码行安全置零 | `src/cold_bay_index/cold_slot_searcher/rank_calibrator.py:148` | `tests/test_cold_slot_searcher.py::TestColdSlotSearcher::test_batch_invariance_with_dynamic_padding_masks` |
| INV-08 | 制冷告警撤位或世代回滚后命中旧版查询缓存：绑定 `epoch_id + segment_digest + tombstone_digest + policy_digest` 清理旧缓存 | `src/cold_bay_index/chiller_fault_revoke/fault_rollback.py:67` | `tests/test_chiller_fault_revoke.py::TestChillerFaultRevoke::test_consecutive_excursion_triggers_revocation_and_invalidates_cache` |
| INV-09 | 急单替代库位误配风险：主结果严格限定目标温区且资质齐全；替代需 `urgent + allow_substitution` 双开关，先过温区兼容性图与温差容限再独立排位，并逐条写明降权原因；容限/规则纳入 `policy_digest`，更新即改缓存摘要、未命中即清旧缓存 | `src/cold_bay_index/cold_slot_searcher/rank_calibrator.py` `src/cold_bay_index/cold_slot_searcher/service.py` | `tests/test_substitute_slot_search.py::TestSubstituteSlotSearch` |
