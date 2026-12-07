# 规格契约 · `cold_bay_index`

## 1. 模块边界与无环依赖

严格保持单向 DAG 依赖：

1. `cargo_bay_stream` → 仅依赖 `core.epoch_db`。输出 `StreamBatchReport` 与 `BayIntervalSplit`。
2. `thermal_inverted_seg` → 依赖 `core.epoch_db` 与 `cargo_bay_stream.contracts`。输出不可变 `CorridorSegment`（内含 `tuple[PostingTuple, ...]` 与 `frozenset` 墓碑集）。
3. `apron_epoch_ring` → 依赖 `core.epoch_db` 与 `thermal_inverted_seg`。维护 `epoch_ring` 世代指针与乐观锁。
4. `cold_slot_searcher` → 依赖 `core.epoch_db`、`thermal_inverted_seg.contracts` 与 `apron_epoch_ring`。执行多路检索与指标评估。
5. `chiller_fault_revoke` → 依赖 `core.epoch_db`、`thermal_inverted_seg.service` 与 `apron_epoch_ring.service`。生成 `RevocationVoucher` 并清理失效缓存。
6. `ghost_bay_sweeper` → 依赖 `core.epoch_db`、`apron_epoch_ring.service` 与 `chiller_fault_revoke.service`。核验并清零僵尸库位。
7. `apron_index_ledger` → 依赖 `core.epoch_db`、`apron_epoch_ring.service`、`cold_slot_searcher.service` 与 `ghost_bay_sweeper.service`。归档发布与回滚台账。

## 2. 数学公式与不变量

- **半开区间容量积分**：仅当 $t_{start} \le t < t_{end}$ 时归入有效窗口，相邻切分 `[t0, t1)` 与 `[t1, t2)` 边界零重叠。
- **Max-shifted Softmax**：对温度适配对数几率 $z$ 先减 $\max(z)$，在 `±500` 极值下无 `NaN/Inf`。
- **RRF + IPS 融合去偏**：$S_{fused}(b) = \left(\frac{1}{k + r_{lex}(b)} + \frac{1}{k + r_{thm}(b)}\right)\cdot \left(1 + 0.25(\min(4, \text{pos}(b)^p) - 1)\right)$，原始通道分数缩放常数倍不改变排序。
- **Batch 不变性**：动态 Padding 掩码位置 `mask == 0` 严格隔离，单条 `batch=1` 与混长 `batch=N` 误差 `< 1e-6`。
- **零僵尸守恒**：`indexed_live_bays ∩ (revoked ∪ expired) == ∅`。

## 3. 退化原因码表

| 原因码 | 说明 |
|---|---|
| `INVALID_HALF_OPEN_INTERVAL` | `valid_from >= valid_until` 或倒置时间窗 |
| `EPOCH_WINDOW_OVERLAP` | 同状态下两个世代生效时窗存在交集 |
| `STALE_EPOCH_LOCK` | 提交的 `expected_lock_version` 落后于数据库当前版本 |
| `EMPTY_HIT_SET` | 航线或温区过滤后命中为空，指标安全归零不除零 |
| `SUBSTITUTE_ONLY` | 急单开启替代后无目标温区命中，但存在通过温区兼容性与温差容限校验的替代库位 |
| `ALM-COMP-TRIP` | 制冷机组压缩机故障触发立即撤位回滚 |

## 4. 急单替代库位（substitute slot）契约

- **主结果严格性**：`hits` 只收目标温区（`zone == query.thermal_zone`）且必备资质（`required_capabilities`）齐全、容量与半开时窗均通过的库位；跨温区库位永不进入主结果。
- **替代双重开关**：仅当 `urgent == true` 且 `allow_substitution == true` 时才评估替代。任一开关缺失且主结果为空时直接返回 `EMPTY_HIT_SET`（拒单），不产生替代位。
- **先筛后排**：替代候选先经温区兼容性图 `zone_substitution_map`（方向感知，如冷冻货只允许向更冷温区替代）与 `substitute_temp_tolerance_c` 温差容限筛选，且资质要求同样必须齐全；通过后在替代种群内部独立排位，与主结果互不交叠。
- **降权可解释**：每个 `SubstituteBayHit` 携带 `penalty_factor`、`adjusted_score`、`downweight_reason` 与 `rule_id`；降权 = 基础降权 + 随温差线性增长的偏差降权（封顶），替代位排序键为 `adjusted_score`。
- **缓存口径隔离**：温差容限与替代规则全部纳入 `ApronPolicy.policy_digest()`，进而绑定世代 `combined_digest` 与 `search_cache` 键。规则更新后摘要必然变化，旧缓存键不再命中，并在未命中时清理 `cache_digest` 不匹配的陈旧行，杜绝新旧口径串用。
