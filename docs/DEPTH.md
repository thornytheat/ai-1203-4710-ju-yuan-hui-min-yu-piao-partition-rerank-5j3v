# 深度工程与模块架构登记

- 项目名称：`concert_seat_rerank`（剧院惠民余票分区重排）
- 业务领域：AI/ML - 搜索与推荐
- 交付形态：纯后端
- 视觉流派：CLI/API
- 架构特征：7 个物理隔离业务子包（严格 DAG，无跨模块循环依赖、无私有文件穿透）+ SQLite WAL 状态与排单台账 + SHA-256 原子 JSON 导出

## 功能模块

| 模块编号 | 子包名称 | 职责摘要 | 核心源码 | 对应测试 |
|---|---|---|---|---|
| M1 | `showtime_pool_ingest` | 余票池接入、混用 Z 与 +08:00 时区统一 UTC 归桶与脏票据隔离 | `src/concert_seat_rerank/showtime_pool_ingest/types.py` `src/concert_seat_rerank/showtime_pool_ingest/ingestor.py` | `tests/test_showtime_pool_ingest.py` |
| M2 | `seat_bias_estimator` | 历史曝光位置倾向估计、IPS 逆倾向权重与版本乐观锁管理 | `src/concert_seat_rerank/seat_bias_estimator/types.py` `src/concert_seat_rerank/seat_bias_estimator/propensity.py` | `tests/test_seat_bias_estimator.py` |
| M3 | `urgency_decay_model` | 临近开演倒计时半衰紧迫建模与数值稳定 LogSumExp/Softmax | `src/concert_seat_rerank/urgency_decay_model/types.py` `src/concert_seat_rerank/urgency_decay_model/countdown.py` | `tests/test_urgency_decay_model.py` |
| M4 | `sightline_scorer` | 视线声学精排、温度缩放降低 ECE、OOD 拒识与动态 Padding 批推理一致 | `src/concert_seat_rerank/sightline_scorer/types.py` `src/concert_seat_rerank/sightline_scorer/acoustics.py` | `tests/test_sightline_scorer.py` |
| M5 | `tier_diversity_packer` | 多通道异构得分无尺度校准融合、IPS 去偏、价档/楼层多样性重排与空集安全评测 | `src/concert_seat_rerank/tier_diversity_packer/types.py` `src/concert_seat_rerank/tier_diversity_packer/diversifier.py` | `tests/test_tier_diversity_packer.py` |
| M6 | `quota_conservation` | 惠民补贴金额与席位配额最大余额法分摊与守恒校验 | `src/concert_seat_rerank/quota_conservation/types.py` `src/concert_seat_rerank/quota_conservation/allocator.py` | `tests/test_quota_conservation.py` |
| M7 | `boxoffice_trace` | 绑定倒计时快照与位置倾向版本的 SQLite WAL 排单台账与原子 JSON 封条导出 | `src/concert_seat_rerank/boxoffice_trace/types.py` `src/concert_seat_rerank/boxoffice_trace/ledger_db.py` | `tests/test_boxoffice_trace.py` |
| M8 | `order_fulfillment` | 出单环节共享活动余额台账：价档信封 PRIMARY→跨档 SPILLOVER 裁定、并发硬上限、确认/退票幂等、只追加核销与冲销流水、额度去向回执 | `src/concert_seat_rerank/order_fulfillment/types.py` `policy.py` `order_ledger.py` `service.py` | `tests/test_order_fulfillment.py` |

## 深度登记表（TRAP 矩阵）

| TRAP 编号 | 真实业务与算法风险 | 防护实现方案 | 代码位置 | 验证测试 |
|---|---|---|---|---|
| TRAP-11 | 余票开演时间混用 `Z` 与 `+08:00` 导致同一场次落入不同倒计时桶，或无时区字段静默按本地时间解析 | 强制校验显式时区偏移并统一转换至 UTC 后按 15 分钟整点归桶，缺时区票据隔离至 `quarantined` | `src/concert_seat_rerank/showtime_pool_ingest/ingestor.py` | `tests/test_showtime_pool_ingest.py::TestShowtimePoolIngest::test_trap11_mixed_z_and_plus08_land_in_same_utc_bucket` |
| TRAP-26 | 多运营端并发发布位置倾向模型时陈旧提交覆盖新版本参数 | 内存注册表与 SQLite `BEGIN IMMEDIATE` 事务均强校验 `expected_version == active_version`，陈旧写入拒收 `BIAS_VERSION_CONFLICT` | `src/concert_seat_rerank/seat_bias_estimator/propensity.py` | `tests/test_seat_bias_estimator.py::TestSeatBiasEstimator::test_trap26_optimistic_lock_rejects_stale_propensity_publish` |
| TRAP-31 | 临近开演紧迫度极端 Logits（`±500` 或 `-750`）直接 `exp` 触发上溢 `Inf`/`NaN` 或下溢 `0/0` | 通过极值平移与 `math.fsum` 实现 `safe_logsumexp` 与 `safe_softmax`，并与 50 位 `Decimal` 参考值误差 `<1e-6` | `src/concert_seat_rerank/urgency_decay_model/countdown.py` | `tests/test_urgency_decay_model.py::TestUrgencyDecayModel::test_trap31_extreme_positive_and_negative_logits_match_decimal_reference` |
| TRAP-44 | 未校准 Logits 置信度虚高，且异常传感器噪声（OOD）被盲目以 0.99 置信度放行 | 在留出集上拟合温度缩放降低 ECE 与 NLL；结合物理边界与标准化 Z 距离门限将分布外样本显式标记 `OOD_REJECTED` 并清零放行概率 | `src/concert_seat_rerank/sightline_scorer/acoustics.py` | `tests/test_sightline_scorer.py::TestSightlineScorer::test_trap44_temperature_scaling_reduces_ece_and_nll` |
| TRAP-53 | 变长视线声学向量动态 Padding 拼批时填充哨兵值污染加权均分与 Z 分数，导致 `batch=1` 与 `batch=8` 输出漂移 | 拼批阶段保留显式 `valid_mask` 并仅在有效维上做逐样本归约与标准化，单条与混长 8 条拼批误差 `<1e-6` | `src/concert_seat_rerank/sightline_scorer/acoustics.py` | `tests/test_sightline_scorer.py::TestSightlineScorer::test_trap53_batch1_equals_mixed_length_batch8_with_padding` |
| TRAP-50 | 时效、视线与折扣三通道原始量纲不同直接相加致单路垄断，且首屏曝光偏置压制尾部优质惠民席位 | 采用 RRF 秩融合与经验分位数校准保证单路放大 500 倍不改排序，叠加 IPS 逆倾向加权提升尾部高质席位曝光 | `src/concert_seat_rerank/tier_diversity_packer/diversifier.py` | `tests/test_tier_diversity_packer.py::TestTierDiversityPacker::test_trap50_channel_scale_invariance_under_500x_multiplier` |
| TRAP-43 | 空余票池、全 OOD 拒识或全负样本评测桶导致 `NDCG/F1/PR-AUC` 除零崩溃或虚高 | 重排显式返回 `EMPTY_POOL`/`ALL_OOD_REJECTED`；评测器区分空正样本策略并安全报告 `ALL_NEGATIVE_BUCKET`、PR-AUC 与宏微平均 F1 | `src/concert_seat_rerank/tier_diversity_packer/diversifier.py` | `tests/test_tier_diversity_packer.py::TestTierDiversityPacker::test_trap43_all_negative_eval_bucket_avoids_zero_division` |
| TRAP-24 | 补贴金额或席位配额各自四舍五入后总和不等于预算总额（如 100.00 分 3 份少 0.01 或分 6 份多 0.02） | 使用 Hamilton 最大余额法结合确定性并列排序分配，每次分摊后强制执行 `assert_conservation` 守恒校验 | `src/concert_seat_rerank/quota_conservation/allocator.py` | `tests/test_quota_conservation.py::TestQuotaConservation::test_trap24_decimal_subsidy_split_conserves_exact_total_for_thirds` |
| TRAP-61 | 多批次并发出单时累计核销补贴/席位突破活动总额；同一确认重试重复扣减；退票后原核销流水被覆盖且额度回补错档；提前跨档调剂挤掉原价档退票后的再售惠民机会 | 每笔确认在 `BEGIN IMMEDIATE` 事务内基于最新信封快照做 PRIMARY→SPILLOVER 瀑布裁定并原子写入，提交前八向对账失败即回滚；`idempotency_key`/`order_id`/`refund_key` 唯一约束 + 指纹冲突拒收实现重试回放；核销流水只追加，退票追加按电荷来源 FIFO 切片的冲销记录逐源回补；跨档借用上限恒为捐赠方闲置信封，退票冲销后原价档信封即时复原 | `src/concert_seat_rerank/order_fulfillment/policy.py` `order_ledger.py` `service.py` | `tests/test_order_fulfillment.py::TestIdempotencyAndConcurrency::test_concurrent_batches_cumulative_writeoff_caps_never_exceed_totals`、`...test_concurrent_same_key_hammered_by_many_threads_dedupes_to_one`、`TestSpilloverAdjudicationAndRefundReplenishment::test_stranded_tier_idle_quota_spills_to_neighbor_and_refund_restores_original`、`TestRefundFlowAndPersistence::test_refund_releases_balance_but_original_writeoff_flow_is_retained` |

## 模块依赖拓扑（严格 DAG）

- 第 0 层：`showtime_pool_ingest`、`seat_bias_estimator`、`quota_conservation`
- 第 1 层：`urgency_decay_model`、`sightline_scorer`（仅依赖 `showtime_pool_ingest` 公共导出）
- 第 2 层：`tier_diversity_packer`（依赖 `showtime_pool_ingest`、`seat_bias_estimator`、`urgency_decay_model`、`sightline_scorer` 公共导出）
- 第 3 层：`boxoffice_trace`（依赖 `seat_bias_estimator`、`tier_diversity_packer`、`quota_conservation` 公共导出）
- 第 4 层：`order_fulfillment`（依赖第 0 层 `quota_conservation`、`showtime_pool_ingest` 公共导出；被 `ranker_app` 装配，与 `boxoffice_trace` 同库不同表，导出时并入同一 SHA-256 封条台账体）
