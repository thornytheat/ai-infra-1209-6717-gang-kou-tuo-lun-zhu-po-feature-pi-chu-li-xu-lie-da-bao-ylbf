> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# 港口拖轮助泊推荐特征升版兼容与断流兜底引擎 (`port_tug_feats`)

面向港口引航调度与拖轮助泊推荐场景的纯 Python 3.11 标准库特征服务引擎，提供防未来靠泊耗时穿越的严格时间截断、跨代际特征分箱升版兼容（`v1` / `v2` / `v3`）、Welford 在线潮流与吃水统计归一化、三层 AIS 断流降级兜底与 Helmholtz 自由能分布外（OOD）拒识、批不变填充打包、SQLite WAL 乐观锁配置演化与跨子系统缓存失效联动。

## 核心特性

- **零第三方依赖**：100% 基于 Python 3.11 标准库（`sqlite3`、`http.server`、`dataclasses`、`decimal`、`argparse`、`unittest`），兼容 Apple Silicon (`arm64`) 与 Linux (`amd64`) 容器环境。
- **防时间穿越守卫 (`ais_stream_guard`)**：严格按 `event_ts <= request_ts`（UTC 归一化）截断 AIS 遥测与靠泊标签，采用非递归 Tarjan 强连通分量检测特征血缘图环依赖。
- **多代际特征契约桥 (`tug_schema_adapt`)**：支持 `v1`（拖力千牛 kN 与离散吃水）、`v2`（推力/顶流阻力归一化分箱）与 `v3`（6 维复合特征向量）双向兼容转换与精确分箱权重守恒。
- **Welford 潮流与水文统计 (`tide_welford_stat`)**：单趟在线均值与方差归约，高基线偏移（如 `1e5 + delta`）无灾难性相消，零方差与空样本集安全防除零。
- **三层 AIS 断流兜底与 OOD 拒识 (`ais_drop_fallback`)**：按 `realtime_ais -> terminal_rolling_window -> harbor_sector_baseline` 降级路由，结合温度校准 Softmax、Helmholtz 自由能与港区扇区 Z-Score 拦截漂移及越界遥测帧。
- **批不变特征帧打包 (`berth_batch_pack`)**：严格传递 `valid_mask` 与参考基线，`batch=1` 与动态填充批次的有效位置数值误差 `< 1e-9`。
- **乐观锁升版与跨模块失效 (`tug_feat_vault` & `tug_feat_ledger`)**：SQLite WAL `BEGIN IMMEDIATE` 校验 `expected_version` 防止陈旧提交覆盖，并通过 `config_hash` 同步失效下游三模块缓存与归档账本。

## 快速运行

```bash
# 运行完整单元测试（60+ 用例）
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v

# 运行正常示例链路与断流退化链路
PYTHONPATH=src python3 -m port_tug_feats.cli demo
PYTHONPATH=src python3 -m port_tug_feats.cli degraded

# 持久化批量提交（幂等 batch_id + 回执 + 同口径裁定 + 账本对账）
PYTHONPATH=src python3 -m port_tug_feats.cli run --input batch_payload.json --batch-id BATCH-001

# 高峰压测（吞吐 / 峰值 RSS）、长短序列打乱+补报等价性 fuzz、断账重试与契约回滚 fault-replay
PYTHONPATH=src python3 -m port_tug_feats.cli bench --vessels 600 --repeats 5
PYTHONPATH=src python3 -m port_tug_feats.cli fuzz --vessels 24 --rounds 4
PYTHONPATH=src python3 -m port_tug_feats.cli fault-replay --vessels 24

# 启动 HTTP 服务（默认 0.0.0.0:19217 或由 PTF_PORT 指定）
PYTHONPATH=src python3 -m port_tug_feats.server
```

## HTTP API 清单

- `GET /healthz`：服务健康检查与当前激活 Schema 版本、`config_hash`
- `GET /routes`：路由元数据清单
- `POST /api/tug/features`：组装防穿越、分箱兼容且带断流兜底的拖轮调度特征帧批次；请求体带 `batch_id` 时走幂等批量提交（回执 + 同口径裁定 + 批次账本）
- `POST /api/tug/batches`：提交持久化批次（`batch_id` 幂等键、`fault.after_entries` 可注入回执中断），返回含 `adjudication` 与 `reconciliation` 的回执
- `GET /api/tug/batches/{batch_id}`：读取批次回执与“提交清单 ↔ 账本记录”对账结果
- `POST /api/tug/batches/{batch_id}/retry`：中断后续传/重试，同一 `(batch_id, request_id)` 不重复入账
- `POST /api/tug/schema/upgrade`：基于乐观锁版本号升级特征 Schema 并触发下游缓存失效
- `POST /api/tug/schema/rollback`：基于乐观锁版本号回滚特征 Schema 并更新审计哈希
- `GET /api/tug/ledger`：查询绑定 `config_hash` 的特征帧与断流降级审计账本

## 批量构帧一致性与性能不变式

- **顺序/补报无关**：遥测在批次内一次性建立按船分桶的原始索引，每槽位仅扫描本船桶；时间截断、OOD 路由与分箱均按 `(event_ts, frame_id)` 确定性排序。缓存键包含全部输入数值内容（而非仅 `request_id`/`frame_id`），断流补报或同 ID 重报不会复用过时结果；长短序列任意打乱混跑与单跑数值最大偏差为 0（`cli fuzz` 守护）。
- **同批同一口径 + 部分可发布裁定**：构帧期间发生契约并发升/回滚时，按帧比对当前激活 `config_hash`：哈希一致（回滚恢复同口径）的已算结果直接 `reused`，不一致的仅对该槽位按锁定纪元快照 `recomputed`，无法对齐的记 `deferred` 留痕待重试；出账批次最终绑定单一 `config_hash`，无需整批重算。
- ** exactly-once 落账**：`batch_submissions`/`batch_postings` 在构帧前登记每艘应出账船，账本表对 `(batch_id, request_id)` 建部分唯一索引；逐条目 `BEGIN IMMEDIATE` 幂等写入，回执中断后重试只补缺失条目，每船恰一条账本记录（`cli fault-replay` 守护）。
- **吞吐与内存**：批次级索引消除 `O(槽位×帧)` 重复扫描与每槽位 Tarjan 复算，Decimal 概率量化仅作用于中选帧，锁定参考矩只构建一次；三级结果缓存改为有界 LRU（`PTF_CACHE_MAX_ENTRIES`，默认 4096；账本查询缓存 `PTF_LEDGER_CACHE_MAX` 默认 256），长序列混跑吞吐相对初始实现提升数倍至数十倍，峰值 RSS 基本不增（`cli bench` 可测）。
