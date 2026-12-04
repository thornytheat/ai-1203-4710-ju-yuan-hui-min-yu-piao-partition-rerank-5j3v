# 惠民配额出单裁定与共享余额台账（M8 `order_fulfillment`）

> 本文档登记「把剧院余票重排的惠民配额接到出单环节」的业务裁定、持久化契约与不变量。
> 核心代码：`src/concert_seat_rerank/order_fulfillment/`；应用装配：`ranker_app.py`；
> HTTP：`http_gateway.py`；CLI：`cli_runner.py`；测试：`tests/test_order_fulfillment.py`。

## 1. 业务问题与裁定原则

重排阶段（M6 `quota_conservation`）用 Hamilton 最大余额法把活动总额
`total_budget_cny=1000.00`、`total_quota_tickets=10` 按价档权重
`ORCHESTRA_A:MEZZANINE_B:BALCONY_C:BOX_SIDE = 3:3:3:1` 切成**价档信封**：

| 价档 | 补贴预算信封 | 席位信封 |
|---|---:|---:|
| ORCHESTRA_A | 300.00 | 3 |
| MEZZANINE_B | 300.00 | 3 |
| BALCONY_C | 300.00 | 3 |
| BOX_SIDE | 100.00 | 1 |

出单阶段不再每次重算静态分摊，而是把这份信封作为**运行时可花费额度**，所有批次
（不同运营端、不同 `batch_id`、HTTP 线程或独立进程）共用同一条活动余额。

题述两难的裁定如下：

1. **价档能动用多少余额，由「信封优先级瀑布」当场裁定**（`TierQuotaAdjudicator.plan_order`）：
   - 每条订单行先扣**受益价档自己的 PRIMARY 信封**；可扣席位数同时受
     `free_seats` 与 `floor(free_budget / 每席补贴)` 两个约束。
   - 自有信封不足时，才允许动用**其他价档未被占用的闲置信封**做
     `CROSS_TIER_SPILLOVER`，并在每一笔额度切片上记录 `source_tier` 与种类。
   - 捐赠方排序确定且可复现：① 当前**无可售票但仍有额度**的搁浅价档优先
     （它的余额等到开演必然作废，正是「没票却仍有额度、邻近价档想用」的情形）；
     ② 可借席位容量大者；③ 价档字典序。
   - 全部信封合计仍不足时，**整单原子拒收**（`QUOTA_EXHAUSTED`，HTTP 409），
     返回每个价档剩余额度与缺口报告，不写任何核销流水。
2. **提前调剂不会挤掉原价档退票后的惠民机会**：调剂在账上是「按来源信封的借用」，
   不是把原价档的信封所有权永久划转。可借上限恒等于捐赠方
   `entitled - 已被有效核销占用` 的闲置部分，因此捐赠方已确认订单所占用的额度
   从不被动用。退票时按原电荷切片**逐源冲回**（FIFO 切片，见
   `TierQuotaAdjudicator.slice_refund_charges`），释放的预算/席位精确回到当初
   出资的价档信封；若退票的是原价档自有订单，其 PRIMARY 占用被冲销后，该价档
   立刻重新拥有与退票席位数相等的可花费额度，而退回的票也重新计入可售库存
   （`ticket_available_seats` 由池内 `remaining_in_section` 减有效核销席位推导）。
   `tests/test_order_fulfillment.py::test_stranded_tier_idle_quota_spills_to_neighbor_and_refund_restores_original`
   用 500.00/5 席、A:B=3:2 的完整时序证明了这一点：A 售完唯一票后把 100.00
   闲置额度借给 B 的第三单 → A 原单退票回补 100.00 → A 随即能用 PRIMARY 重新出单。
3. **开演闸门**：业务时钟沿用余票池快照参考时刻（与重排/倒计时同一把钟，
   不依赖容器墙钟）。`ordering.close_before_curtain_minutes`（默认 0）要求
   出单时刻距开演大于该提前量，否则 `SALES_CLOSED`（409）。池摄入已隔离
   缺时区/超期票据，因此样例数据在任意真实日期都可按快照时刻正常出单。

## 2. 补贴金额口径

每席惠民补贴 = 余票票据的 `list_price - benefit_price`（精确到 0.01 元，
内部以整数「分」记账）。例如 `TKT-SYM-101`：480.00 − 180.00 = **300.00 元/席**。
订单行也允许显式传入 `unit_subsidy` / 行总额（行总额必须能被席位数整除），
用于池外合成票；已知 `ticket_id` 以池内价格为权威，显式价与池价不一致时
以池为准并对 tier 错配报 `TIER_MISMATCH`。

## 3. 并发与幂等

- 所有写事务使用 `BEGIN IMMEDIATE`，SQLite 写锁把同库并发写串行化；
  连接设 `busy_timeout=15000`、WAL、`synchronous=NORMAL`。
- `OrderQuotaLedger` 另有按数据库**绝对路径**注册的进程内 `threading.RLock`
  （`db_lock_for`），同一进程内多线程（`ThreadingHTTPServer`）在进入事务前
  再串行一层，避免锁等待；跨进程由 SQLite 写锁保证（已用 4 进程 × 12 单压测，
  48 次尝试恰有 10 单成功、38 单 `QUOTA_EXHAUSTED`，台账对账全绿）。
- 幂等键候选：`idempotency_key` / `request_id` / `confirmation_key` /
  `client_request_id` / `client_token` / `dedup_key`；未提供时回退到
  `order_id`；两者皆无则生成 `AUTO-*` 键（调用方无法据此重放）。
  重试命中已存在键时直接返回**原始回执**并标注 `replayed=true`，不做任何扣减；
  指纹只覆盖影响扣额的内容（`order_id` + 规范化行），批次/操作人等归因字段
  在重试中省略或更换不构成冲突。同键不同扣额内容返回
  `IDEMPOTENCY_KEY_PAYLOAD_MISMATCH`（409）。`order_id` 自身唯一，复用
  `order_id` 的重试同样回放原回执。
- 退票支持独立 `refund_key` / `refund_id` 幂等；重复退票键返回原退票回执，
  不产生第二条冲销流水。

## 4. 流水留存与回补记账

- `subsidy_writeoff_records`：**原核销流水，只追加**，一行一个订单行，
  含票号、受益价档、席位数、每席补贴、补贴总额、价格与开演时刻；
  代码路径不提供 UPDATE/DELETE。
- `subsidy_quota_charge_records`：订单行的额度切片，每行指明
  `source_tier`、`charge_kind`（`PRIMARY_ENTITLEMENT` /
  `CROSS_TIER_SPILLOVER`）、`seq`、席位与预算——这是「额度去了哪」的
  权威来源。
- `subsidy_reversal_records`：退票时**追加**的冲销流水，外键链接原
  writeoff 与 charge 切片，记录逐源冲回的席位/金额；原核销行保持原样。
- `order_refund_records`：退票确认与幂等键；`order_confirmations` 保存
  完整回执 JSON。`quota_adjudication_log` 留存每次裁定（接受/拒收）快照。
- 活动表上的 `consumed_*` 是事务内维护的缓存计数器；每次提交前
  `_reconcile_conn` 强制核对：
  1. 各价档信封之和 == 活动总额/总席位（Hamilton 守恒）；
  2. 有效电荷之和 == 核销流水净额（核销 − 冲销）；
  3. 有效电荷不超过活动总额；
  4. 缓存计数器 == 有效电荷之和。
  任一不符即抛 `LEDGER_CONSERVATION_VIOLATION` 并回滚整笔事务。
  `GET /api/v1/campaign/balance` 与导出段 `reconciliation` 始终暴露该结果。

## 5. 出单回执契约（额度去向可见）

确认回执顶层即含常用字段（HTTP 响应再包一层 `{"ok": true, ...receipt}`）：

- `order_id` / `idempotency_key` / `batch_id` / `campaign_id` /
  `source_run_id` / `operator` / `status` / `confirmed_at` / `policy_version`；
- `items[].quota_destination.charges[]`：每片额度的 `source_tier`、
  `charge_kind`、`seats`、`budget_cny`，以及 `spillover` 标记；
- `totals`：订单总席位与总补贴；
- `campaign_balance.before` / `.after`：活动总额、已核销、可用预算/席位；
- `tier_balances_after[]`：每价档信封、PRIMARY/SPILLOVER 已占、剩余
  预算/席位、受益方消耗、当前可售票数与 `stranded_no_tickets`；
- `adjudication`：完整裁定报告（瀑布 `charge_flow`、`donor_tiers`、
  拒收 `shortfalls` 与各档剩余）；
- `reconciliation.ok`。

退票回执含 `released_balance.before/after`、
`replenishment_by_source_tier`（回补到哪个出资价档）、
`replenishment_by_beneficiary_tier`、`reversal_records` 与
`original_writeoff_ids_retained`。

## 6. HTTP / CLI 入口

| 接口 | 说明 |
|---|---|
| `POST /api/v1/orders`（兼容 `/orders/confirm`、`/orders/issue`、`/order/confirm`） | 确认出单，幂等 |
| `POST /api/v1/orders/adjudicate` | 只读裁定预览（不写流水），返回同样的瀑布报告 |
| `POST /api/v1/orders/refund`（兼容 `/order/refund`） | 全额/部分退票，`refund_key` 幂等 |
| `GET /api/v1/orders?limit=` / `GET /api/v1/orders/detail?order_id=` | 订单回执查询 |
| `GET /api/v1/campaign/balance` | 活动余额、价档信封与对账 |
| `GET /api/v1/order-ledger/writeoffs` / `reversals` / `refunds` | 流水审计 |

CLI：

```bash
PYTHONPATH=src python3 -m concert_seat_rerank --db /tmp/box.db \
  order-issue --request-file sample_data/order_confirm_example.json
PYTHONPATH=src python3 -m concert_seat_rerank --db /tmp/box.db \
  order-refund --order-id ORD-... --refund-key RF-1
PYTHONPATH=src python3 -m concert_seat_rerank --db /tmp/box.db campaign-balance
```

`dump-ledger` 的 SHA-256 封条台账体新增 `order_fulfillment` 段
（活动、价档信封、订单、核销、电荷切片、退票、冲销、对账），封条校验方式不变。
