> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# 剧院惠民余票分区重排引擎（`concert_seat_rerank`）

面向城市演艺票务运营专员的纯后端临近开演余票精排与多样性配额重排系统。系统接入临近开演剧院惠民余票池、历史曝光位置倾向模型与价档视线多样性配额，融合时效紧迫衰减、温度校准视线声学精排与 IPS 位置去偏，输出带补贴配额守恒校验与 SQLite WAL 版本台账的推荐排序单。

## 运行环境

- Python 3.11+ 纯标准库实现，无第三方依赖。
- 本地持久化基于 SQLite WAL 模式，HTTP 接口基于 `ThreadingHTTPServer`，容器内监听 `8000` 并通过 `compose.yaml` 映射至宿主机 `18329`。

## 业务子包（8 个独立模块）

1. `showtime_pool_ingest`：余票池接入、混用 `Z` 与 `+08:00` 时区统一归一至 UTC 15 分钟倒计时桶，以及缺失时区/超期/非法定价票据隔离。
2. `seat_bias_estimator`：历史曝光位次倾向估计与 IPS 逆倾向去偏权重版本注册表，通过乐观锁拒绝陈旧版本覆盖。
3. `urgency_decay_model`：临近开演倒计时半衰紧迫度与分区稀缺建模，采用抗极值 `safe_logsumexp`/`safe_softmax` 避免上下溢。
4. `sightline_scorer`：视线与声学特征精排，提供温度缩放置信度校准（降低 ECE）、分布外异常特征拒识（`OOD_REJECTED`）以及变长动态 Padding 批推理一致性保障。
5. `tier_diversity_packer`：时效、视线与惠民折扣三路异构得分的 RRF + 分位数无尺度校准融合、IPS 位置去偏、价档/楼层多样性配额封顶与空集安全评测。
6. `quota_conservation`：采用最大余额法（Hamilton Method）分配惠民补贴预算与席位配额，附带精确守恒断言消除舍入尾差。
7. `boxoffice_trace`：绑定开演倒计时快照摘要、位置倾向模型版本与配额守恒状态的 SQLite WAL 台账及 SHA-256 原子 JSON 导出。
8. `order_fulfillment`：把 M6 价档信封接到出单环节的共享活动余额台账。各批次共用同一活动预算/席位总额，`BEGIN IMMEDIATE` + 进程锁保证并发出单累计核销不超总额；确认键幂等重试不重复扣减；退票只追加冲销流水并按原电荷来源回补价档信封，原核销流水永久留存；`TierQuotaAdjudicator` 以「自有 PRIMARY → 闲置跨档 SPILLOVER」瀑布裁定每档可动用额度（搁浅价档优先、退票回补优先），出单回执逐片展示额度去向与前后余额。详见 [docs/ORDER_QUOTA_POLICY.md](docs/ORDER_QUOTA_POLICY.md)。

## 常用 CLI 命令

```bash
# 1. 初始化余票池与倾向模型到 SQLite WAL
PYTHONPATH=src python3 -m concert_seat_rerank --db /tmp/boxoffice.db load-pool

# 2. 执行临近开演余票重排、多样性配额打包与补贴分摊
PYTHONPATH=src python3 -m concert_seat_rerank --db /tmp/boxoffice.db rerank --top-k 8

# 3. 运行内置脏数据与算法陷阱自检
PYTHONPATH=src python3 -m concert_seat_rerank --db /tmp/boxoffice.db check-traps

# 4. 使用乐观锁发布新位置倾向版本（传入旧版本将返回 BIAS_VERSION_CONFLICT）
PYTHONPATH=src python3 -m concert_seat_rerank --db /tmp/boxoffice.db publish-bias \
  --expected-version 5 --slot 9 --propensity 0.16 --operator ops_lead

# 5. 导出原子 JSON 台账快照并验证 SHA-256 封条
PYTHONPATH=src python3 -m concert_seat_rerank --db /tmp/boxoffice.db dump-ledger \
  --out /tmp/boxoffice_trace.json

# 6. 出单：各批次共用活动余额，确认键幂等（请求体样例见 sample_data/order_confirm_example.json）
PYTHONPATH=src python3 -m concert_seat_rerank --db /tmp/boxoffice.db order-issue \
  --request-file sample_data/order_confirm_example.json

# 7. 退单：额度按原电荷来源回补价档信封，原核销流水保留
PYTHONPATH=src python3 -m concert_seat_rerank --db /tmp/boxoffice.db order-refund \
  --order-id ORD-20261204-0001 --refund-key REFUND-20261204-0001

# 8. 查看活动共享余额与各价档信封/剩余/对账
PYTHONPATH=src python3 -m concert_seat_rerank --db /tmp/boxoffice.db campaign-balance

# 9. 启动 HTTP 服务
PYTHONPATH=src python3 -m concert_seat_rerank --db /tmp/boxoffice.db serve --host 0.0.0.0 --port 8000
```

## HTTP 接口说明

- `GET /healthz`：健康检查，返回 WAL 状态与当前位置倾向模型版本号。
- `GET /routes`：列出全部已注册 API 路由。
- `GET /api/v1/pool`：查看当前余票池状态与台账统计。
- `GET /api/v1/runs?limit=10`：查询近期重排运行记录。
- `POST /api/v1/rerank`：触发临近开演余票精排重排并写入台账（回执含 `order_fulfillment_handoff` 价档信封）。
- `POST /api/v1/propensity/publish`：携带 `expected_version` 发布新位置倾向曲线（版本冲突返回 HTTP 409）。
- `POST /api/v1/traps/verify`：触发内置陷阱与边界核验。
- `POST /api/v1/orders`（别名 `/api/v1/orders/confirm`、`/api/v1/orders/issue`、`/api/v1/order/confirm`）：确认出单；请求带 `idempotency_key`（或复用 `order_id`）保证重试不重复扣减，`items[].ticket_id` 取池内 `list_price-benefit_price` 为每席补贴；超额返回 409 `QUOTA_EXHAUSTED` 并附各档剩余裁定。
- `POST /api/v1/orders/adjudicate`：只读裁定预览，返回 PRIMARY/SPILLOVER 瀑布与各价档可用额度，不写流水。
- `POST /api/v1/orders/refund`（别名 `/api/v1/order/refund`）：全额/部分退票，`refund_key` 幂等；冲销追加流水并按来源价档回补。
- `GET /api/v1/orders?limit=10`、`GET /api/v1/orders/detail?order_id=...`：订单回执（含额度去向）查询。
- `GET /api/v1/campaign/balance`：活动共享余额、价档信封、PRIMARY/跨档占用、剩余与守恒对账。
- `GET /api/v1/order-ledger/writeoffs`、`/reversals`、`/refunds`：原核销/冲销/退票流水审计。

## 测试与容器运行

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
docker compose up --build -d
```
