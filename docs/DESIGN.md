# 港口拖轮助泊推荐特征升版兼容与断流兜底引擎设计文档

## 1. 项目定位与核心目标
- 应用领域：AI/ML - 搜索与推荐（线上特征版本兼容与断流兜底）
- 工程定位：面向港口引航调度与拖轮助泊推荐系统，构建具备时间防穿越、跨代际特征分箱升版回滚、三层 AIS 断流降级及分布外遥测拦截能力的纯 Python 3.11 标准库特征引擎，并通过 SQLite WAL 事务版本锁与 `config_hash` 联动维护上下游状态一致性。
- 目标场景：引航调度推荐模型在特征版本迭代（`v1 -> v2 -> v3`）与港外信号盲区/AIS 断流并发出现时，为线上推理与离线回溯提供无未来标签泄漏、批不变且带港区基线兜底的拖轮调度特征帧。

## 2. 系统模块划分与调用入口
| 子系统模块 | 核心职责 | 对外入口 | 核心实现 | 测试套件 |
|---|---|---|---|---|
| `ais_stream_guard` | 点时间防穿越截断、半开时窗边界检验与特征血缘图非递归 Tarjan 环检测 | `AisStreamGuardService.filter_telemetry` | `src/port_tug_feats/ais_stream_guard/leakage_guard.py` | `tests/test_ais_stream_guard.py` |
| `tug_schema_adapt` | 多代际拖力/顶流阻力分箱与 `v1`/`v2`/`v3` 双向特征契约转换 | `TugSchemaAdaptService.transform` | `src/port_tug_feats/tug_schema_adapt/schema_bridge.py` | `tests/test_tug_schema_adapt.py` |
| `tide_welford_stat` | 潮流流速、富余水深、横风漂移 Welford 单趟方差归一化与空池防除零 | `TideWelfordService.normalize_stream` | `src/port_tug_feats/tide_welford_stat/welford_engine.py` | `tests/test_tide_welford_stat.py` |
| `ais_drop_fallback` | 三层 AIS 断流降级路由与温度校准 Softmax + Helmholtz 自由能 OOD 拒识 | `AisDropFallbackService.resolve_stream` | `src/port_tug_feats/ais_drop_fallback/dropout_mux.py` | `tests/test_ais_drop_fallback.py` |
| `berth_batch_pack` | 批不变特征帧填充打包，透传 `valid_mask`、`fallback_tier` 与 `schema_version` | `BerthBatchPackService.pack_batch` | `src/port_tug_feats/berth_batch_pack/frame_packer.py` | `tests/test_berth_batch_pack.py` |
| `tug_feat_vault` | SQLite WAL `BEGIN IMMEDIATE` 乐观锁升版/回滚与 `config_hash` 缓存失效广播 | `POST /api/tug/schema/upgrade` / `rollback` | `src/port_tug_feats/tug_feat_vault/schema_vault.py` | `tests/test_tug_feat_vault.py` |
| `tug_feat_ledger` | 绑定 `config_hash` 的特征帧与降级审计归档、查询缓存失效及原子 JSON 导出 | `GET /api/tug/ledger` | `src/port_tug_feats/tug_feat_ledger/frame_archiver.py` | `tests/test_tug_feat_ledger.py` |

## 3. 关键边界条件与防错设计
| 边界场景 | 潜在风险 | 本项目设计策略 | 代码实现 | 验证测试 |
|---|---|---|---|---|
| 迟到或伪造未来时间戳 AIS 事件及靠泊耗时标签 | 模型特征泄漏未来靠泊结果导致线上线下失真 | UTC 归一化后严格截断 `event_ts > request_ts` 并剥离未来标签字段 | `src/port_tug_feats/ais_stream_guard/leakage_guard.py` | `tests/test_ais_stream_guard.py::TestAisStreamGuard::test_future_telemetry_and_label_strictly_truncated` |
| 特征血缘依赖包含自环或环路 | 调度图解析死循环或栈溢出 | 采用非递归 Tarjan 强连通分量检测显式返回环路径错误 | `src/port_tug_feats/ais_stream_guard/leakage_guard.py` | `tests/test_ais_stream_guard.py::TestAisStreamGuard::test_lineage_cycle_detected_non_recursive` |
| 高基线水文潮位偏移与全常数流场 | 朴素平方均值相消出现负方差或零方差除零 | 单趟 Welford 在线递推并将 `eps` 置于 `sqrt(var + eps)` 内部 | `src/port_tug_feats/tide_welford_stat/welford_engine.py` | `tests/test_tide_welford_stat.py::TestTideWelfordStat::test_large_offset_and_zero_variance_safe` |
| 港外漂移异常帧或全空断流状态 | 盲目放行高置信 OOD 噪声或 `0/0` 异常中断 | 温度缩放校准 + Helmholtz 自由能拒识并三层降级至港区基线 | `src/port_tug_feats/ais_drop_fallback/dropout_mux.py` | `tests/test_ais_drop_fallback.py::TestAisDropFallback::test_ood_helmholtz_rejection_and_empty_pool_fallback` |
| 单条与混长填充批次推理混排 | 填充假槽位污染批次均值方差导致特征漂移 | 锁定参考统计矩并在每层透传 `valid_mask`，保证批不变性 `< 1e-9` | `src/port_tug_feats/berth_batch_pack/frame_packer.py` | `tests/test_berth_batch_pack.py::TestBerthBatchPack::test_batch_invariance_single_vs_padded_batch` |
| 并发提交陈旧版本与升版后旧缓存复用 | 覆盖新发布 Schema 或继续读取旧分箱特征 | `BEGIN IMMEDIATE` 校验 `expected_version` 并在 `FeatureEpochBus` 同步失效三模块缓存 | `src/port_tug_feats/tug_feat_vault/schema_vault.py` | `tests/test_end_to_end.py::TestEndToEnd::test_upgrade_rollback_invalidates_downstream_caches` |

## 4. 核心一致性与工程不变式
- **时间单调与点时间一致性**：对同一 `request_ts`，在输入流中增删或篡改任何 `event_ts > request_ts` 的记录，特征向量与水文统计输出严格不变。
- **批不变性容限**：相同请求在 `batch=1` 与含任意数量无效填充槽位的 `batch=N` 打包模式下，有效位置特征向量各分量最大绝对误差严格 `< 1e-9`。
- **分箱权重与概率守恒**：跨代际分箱权重与温度校准 Softmax 概率分布均采用 `Decimal` 量化结合最大余额法保证总和严格等于 `1.000000`。
- **跨模块状态传播**：`tug_feat_vault` 执行升版或回滚使 `config_hash` 变更时，同步失效 `tug_schema_adapt`、`ais_drop_fallback` 与 `tug_feat_ledger` 缓存并记录新审计纪元。

## 5. 当前范围与运行边界
- 纯 Python 3.11 标准库离线运行，无任何第三方 Python 包或外部网络服务依赖，支持 `linux/arm64` 与 `linux/amd64` 容器部署。
- 已知非目标范围：不接入物理船舶 VHF/AIS 串口硬件解码器、不包含实时海事电子海图渲染及异步分布式流计算集群调度。
