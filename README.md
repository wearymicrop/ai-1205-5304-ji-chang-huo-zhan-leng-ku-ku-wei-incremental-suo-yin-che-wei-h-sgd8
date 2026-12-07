> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# cold_bay_index — 机场货站冷库库位增量索引发布与温控故障撤位回滚引擎

面向航空冷链货站的纯 Python 3.11 标准库后端引擎：接收冷库温区库位变更流并规整 UTC 半开时窗，构建基于不可变元组倒排表的航线分片索引段，通过 `contextlib.closing` SQLite WAL 与乐观锁环形世代指针完成原子增量发布，结合 RRF + IPS 位置去偏、Batch 不变性掩码评分、空集保护评估及制冷机组温控告警撤位回滚，确保任何已发布世代零僵尸库位。

## 目录结构

- `src/cold_bay_index/core/epoch_db.py`：`contextlib.closing` SQLite WAL 持久化与乐观锁世代状态控制
- `src/cold_bay_index/cargo_bay_stream/`：冷库变更流规整、UTC 半开 `[valid_from, valid_until)` 分窗与异常隔离
- `src/cold_bay_index/thermal_inverted_seg/`：基于不可变 `PostingTuple` 元组的航线分片倒排索引段与墓碑剔除
- `src/cold_bay_index/apron_epoch_ring/`：环形世代指针、航班时段重叠检出与 CAS 乐观锁切换
- `src/cold_bay_index/cold_slot_searcher/`：BM25 + 温区 Softmax、RRF+IPS 融合去偏、Batch 不变性评分、空集防除零指标，以及急单近温替代库位（兼容性筛选 → 独立排位 → 降权原因）
- `src/cold_bay_index/chiller_fault_revoke/`：制冷机组超温告警触发撤位回滚凭证与 SHA-256 摘要缓存失效
- `src/cold_bay_index/ghost_bay_sweeper/`：跨发布段与库位注册表对账扫描并清零僵尸库位
- `src/cold_bay_index/apron_index_ledger/`：发布快照、回滚凭证与批不变性/零僵尸不变量台账审计
- `src/cold_bay_index/cli.py`：`demo`、`degraded`、`search`、`substitute`、`revoke` 命令行子命令
- `src/cold_bay_index/server.py`：`ThreadingHTTPServer` 与 `getattr` 方法映射路由（端口 `18404`）

## 快速运行

```bash
# 运行全部单元测试（Python 3.11 纯标准库）
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v

# 运行标准发布撤位与退化场景 CLI
PYTHONPATH=src python3 -m cold_bay_index.cli demo
PYTHONPATH=src python3 -m cold_bay_index.cli degraded

# 急单替代库位：严格拒单 → 双开关替代 → 容限更新后按新口径重算（旧缓存不串用）
PYTHONPATH=src python3 -m cold_bay_index.cli substitute

# 启动 HTTP 服务
PYTHONPATH=src python3 -m cold_bay_index.server --host 127.0.0.1 --port 18404
```

`/api/search` 在请求体中接收 `urgent` 与 `allow_substitution` 布尔开关；替代位出现在响应的 `substitute_hits` 字段，主结果 `hits` 始终只含目标温区且资质齐全的库位。替代规则（温差容限、温区兼容图、降权系数）由 `configs/apron_policy.json` 配置并计入 `policy_digest`。
