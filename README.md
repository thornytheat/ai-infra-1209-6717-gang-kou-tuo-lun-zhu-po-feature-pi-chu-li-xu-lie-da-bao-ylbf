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
# 运行完整单元测试（48+ 用例）
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v

# 运行正常示例链路与断流退化链路
PYTHONPATH=src python3 -m port_tug_feats.cli demo
PYTHONPATH=src python3 -m port_tug_feats.cli degraded

# 启动 HTTP 服务（默认 0.0.0.0:19217 或由 PTF_PORT 指定）
PYTHONPATH=src python3 -m port_tug_feats.server
```

## HTTP API 清单

- `GET /healthz`：服务健康检查与当前激活 Schema 版本、`config_hash`
- `GET /routes`：路由元数据清单
- `POST /api/tug/features`：组装防穿越、分箱兼容且带断流兜底的拖轮调度特征帧批次
- `POST /api/tug/schema/upgrade`：基于乐观锁版本号升级特征 Schema 并触发下游缓存失效
- `POST /api/tug/schema/rollback`：基于乐观锁版本号回滚特征 Schema 并更新审计哈希
- `GET /api/tug/ledger`：查询绑定 `config_hash` 的特征帧与断流降级审计账本
