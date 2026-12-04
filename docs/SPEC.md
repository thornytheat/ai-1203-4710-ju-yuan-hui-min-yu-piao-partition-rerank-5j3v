# 数据契约、持久化架构与不变量规范

## 1. 输入数据字典

### 1.1 余票池快照（`showtime_tickets.json`）

| 字段 | 类型 | 校验规则 |
|---|---|---|
| `snapshot_utc` | `string` | 必须带 `Z` 或 `±HH:MM` 时区偏移的 ISO-8601 参考时间 |
| `ticket_id` | `string` | 非空、批次内唯一，重复票据自动隔离 |
| `curtain_time` | `string` | 开演时间，必须带显式时区偏移且晚于 `snapshot_utc` |
| `tier` | `string` | `ORCHESTRA_A` / `MEZZANINE_B` / `BALCONY_C` / `BOX_SIDE` |
| `floor` | `string` | `F1_STALLS` / `F2_DRESS` / `F3_GALLERY` |
| `list_price` / `benefit_price` | `string(Decimal)` | 正数两位小数且 `benefit_price <= list_price` |
| `remaining_in_section` | `int` | 分区剩余可售张数（`>= 1`） |
| `exposure_slot` | `int` | 历史展示位次（`>= 1`，用于 IPS 去偏） |
| `sightline_features` | `list[float]` | 视线遮挡、声学混响、舞台夹角等 6 维质量特征 |

### 1.2 位置倾向模型（`propensity_model.json`）

| 字段 | 类型 | 约束 |
|---|---|---|
| `model_version` | `int` | 单调递增乐观锁版本号 |
| `decay_gamma` | `float` | 幂律衰减系数（`> 0`） |
| `min_propensity` | `float` | 最小倾向截断底线（`[0.05, 1.0]`） |
| `slot_propensities` | `map<int, float>` | 各位次曝光查看概率（`(0, 1]`） |

### 1.3 惠民补贴活动（`subsidy_campaigns.json`）

| 字段 | 类型 | 约束 |
|---|---|---|
| `campaign_id` | `string` | 惠民补贴活动编号 |
| `total_budget_cny` | `string(Decimal)` | 补贴总额，精确到 `0.01` 元 |
| `total_quota_tickets` | `int` | 惠民席位总配额（非负整数） |
| `tier_weights` | `map<string, string>` | 各价档分配权重，总和必须为正 |

## 2. SQLite WAL 表设计

数据库统一启用 `PRAGMA journal_mode=WAL`、`PRAGMA synchronous=NORMAL`、`PRAGMA foreign_keys=ON`：

1. `showtime_pool_state`：单行存储当前场馆名称、参考 UTC 快照时刻与余票 JSON。
2. `propensity_active_state`：单行存储生效位置倾向模型版本号、衰减参数与位次曲线，在 `BEGIN IMMEDIATE` 事务中按 `WHERE slot_key = 1 AND model_version = ?` 实施乐观锁更新。
3. `subsidy_campaign_state`：存储惠民补贴活动预算与各价档权重。
4. `calibration_holdout_state`：存储视线声学留出校准集与分布内均值/标准差基准。
5. `boxoffice_rerank_runs`：排单台账主表，记录 `run_id`、`reference_utc_iso`、`pool_digest`、`bias_model_version`、`bias_model_digest`、`policy_digest`、`budget_conserved`、`quota_conserved` 与完整排序回执。
6. `propensity_version_archive`：按 `model_version` 主键归档历史位置倾向快照。
7. `order_campaign_state`（M8）：按 `campaign_id` 存储活动总额（整数分）、总席位、权重 JSON、Hamilton 信封摘要，以及事务内维护的有效核销缓存计数器（`consumed_*`）与累计退票（`refunded_*`）。
8. `tier_quota_entitlement`（M8）：`(campaign_id, tier)` 主键的价档预算/席位信封，数值与 M6 `allocate_decimal_budget`/`allocate_integer_quota` 完全一致。
9. `order_confirmations`（M8）：出单确认主表，`idempotency_key` 主键、`order_id` 唯一；保存规范化请求指纹与完整回执 JSON，重试据此回放。
10. `subsidy_writeoff_records`（M8）：**只追加的原核销流水**，一行一订单行（票号、受益价档、席位、每席/总额补贴、价格、开演时刻），不提供更新/删除路径。
11. `subsidy_quota_charge_records`（M8）：订单行的额度切片，命名 `source_tier` 与 `PRIMARY_ENTITLEMENT`/`CROSS_TIER_SPILLOVER` 种类、`seq`、席位与预算分，是额度去向与价档信封占用的权威来源。
12. `order_refund_records`（M8）：退票确认，`refund_key` 主键、`refund_id` 唯一，保存退票回执。
13. `subsidy_reversal_records`（M8）：**只追加的冲销流水**，链接原 writeoff/charge，记录逐源冲回席位与金额；原核销行保持不变。
14. `quota_adjudication_log`（M8）：每次出单裁定（ACCEPTED/REJECTED）的策略版本与完整快照审计。

## 3. 核心业务不变量

1. **时区一致归桶**：同一物理时刻的不同 ISO-8601 偏移写法（如 `Z` 与 `+08:00`）必映射到同一 `utc_bucket_key` 且倒计时分钟数完全相等。
2. **乐观锁防覆盖**：`expected_version != active_version` 时位置倾向发布必返回 `BIAS_VERSION_CONFLICT`（HTTP 409 / CLI 退出码 3），且不修改库内参数。
3. **OOD 阻断与校准有效**：温度缩放后留出集 ECE 与 NLL 严低于校准前；超出物理边界或标准化 Z 距离阈值的异常特征强制标记 `OOD_REJECTED` 并从最终重排单剔除。
4. **融合无尺度与多样性封顶**：任一通道得分放大常数倍不改变融合排序；开启严格封顶时输出中每个价档不超过 `max_per_tier`、每个楼层不超过 `max_per_floor`。
5. **配额精确守恒**：所有补贴金额分摊之和恒等于 `total_budget_cny`，所有席位配额分摊之和恒等于 `total_quota_tickets`。
6. **台账原子导出**：JSON 导出先写入同目录临时文件并执行 `fsync`，再经 `os.replace` 原子切换，并通过 `sha256_seal` 验证内容未被篡改。
7. **出单共享余额硬上限（M8）**：任意批次、任意并发度下，所有有效核销电荷之和（核销流水净额）必须同时满足 `Σ补贴 ≤ total_budget_cny`、`Σ席位 ≤ total_quota_tickets`；该约束在 `BEGIN IMMEDIATE` 事务内先裁定后写入，提交前执行对账，违例整笔回滚。
8. **确认幂等（M8）**：同一 `idempotency_key`（或缺省时同一 `order_id`）的确认重试必须回放首次回执，不新增核销/电荷流水、不改变余额；同键不同扣额内容返回 `IDEMPOTENCY_KEY_PAYLOAD_MISMATCH`。退票以 `refund_key` 同样幂等。
9. **退票回补与流水留存（M8）**：退票只追加 `subsidy_reversal_records`，原 `subsidy_writeoff_records` 与电荷切片不被修改或删除；冲销按原电荷来源价档逐片回补其信封可用余额，退票后活动可用余额等量恢复且对账通过。
10. **价档裁定可解释（M8）**：每笔订单的每个额度切片必须带 `source_tier` 与 `charge_kind`；自有 PRIMARY 不足时才允许跨档 SPILLOVER，且借用不得超过捐赠价档的闲置信封；回执与 `/api/v1/campaign/balance` 必须能还原「活动总额 → 价档信封 → 订单/电荷去向」的完整链路。
