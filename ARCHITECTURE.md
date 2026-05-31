# Orderbook 系统架构与全流程

## 整体架构图

```
                        ┌─────────────────────────────────────────┐
                        │              用户 / 前端                │
                        │    (REST API + WebSocket 实时推送)      │
                        └────┬──────────────────┬────────────────┘
                             │  HTTP              │  WebSocket
                             ▼                    ▼
┌────────────────────────────────────────────────────────────────────────┐
│                        GATEWAY LAYER                                   │
│                                                                        │
│  ┌────────────────── Middleware Chain ──────────────────────────────┐ │
│  │  Recovery → RequestID → CORS → Structured Logging                │ │
│  │                              ↓                                    │ │
│  │                         Auth (HMAC-SHA256)                        │ │
│  │                              ↓                                    │ │
│  │                         Rate Limit (Token Bucket)                  │ │
│  └──────────────────────────────────────────────────────────────────┘ │
│                              ↓                                         │
│  ┌────────── REST Handlers ──────────┐  ┌─── WebSocket Hub ────────┐ │
│  │ POST /api/v1/orders   (下单)      │  │  trades   (逐笔成交)      │ │
│  │ DELETE /api/v1/orders/{id} (撤单) │  │  depth    (深度,100ms)    │ │
│  │ GET  /api/v1/orders/{id} (查单)   │  │  level1   (最优报价)      │ │
│  │ GET  /api/v1/orders      (订单簿) │  │  order_update (状态变更)  │ │
│  │ GET  /api/v1/trades     (成交)    │  └──────────────────────────┘ │
│  │ GET  /api/v1/depth      (深度)    │              ▲                │
│  │ GET  /api/v1/level1     (行情)    │              │                │
│  │ GET  /api/v1/ticks      (逐笔)    │     Feed Events (trade/order)│
│  └──────────┬────────────────────────┘              │                │
│             │                          ┌────────────┴───────────┐    │
│             │                          │  Feed Processor        │    │
│             │                          │  + Depth Throttler     │    │
│             │                          └────────────┬───────────┘    │
└─────────────┼───────────────────────────────────────┼────────────────┘
              │                                       │
              │  engine.PlaceOrder()                  │ engine.GetSnapshot()
              │  engine.CancelOrder()                 │ engine.GetLevel1()
              ▼                                       │
┌────────────────────────────────────────────────────────────────────────┐
│                         ENGINE (单线程串行)                             │
│                                                                        │
│  ┌─────────────────── Command Queue (chan, buffer 65536) ───────────┐ │
│  │                                                                    │ │
│  │  process() goroutine: 顺序处理所有命令，保证确定性、无竞态         │ │
│  │                                                                    │ │
│  │  1. OrderBook.PlaceOrder()  ←── 撮合核心                           │ │
│  │          │                                                         │ │
│  │          ▼                                                         │ │
│  │  2. WAL 持久化 (Write-Ahead Log)                                   │ │
│  │          │                                                         │ │
│  │          ▼                                                         │ │
│  │  3. 链上结算 (OnChainSettler)                                      │ │
│  │     └─ FileSequencer / Ethereum / Solana ...                      │ │
│  │                                                                    │ │
│  └────────────────────────────────────────────────────────────────────┘ │
└────────────────────────────────────┬───────────────────────────────────┘
                                     │
                                     ▼
┌────────────────────────────────────────────────────────────────────────┐
│                      ORDERBOOK (撮合核心)                               │
│                                                                        │
│  内存数据结构:                                                         │
│  ┌───────────────────┐  ┌───────────────────┐                         │
│  │  Bids (买盘)       │  │  Asks (卖盘)       │                        │
│  │  价格降序排列       │  │  价格升序排列       │                        │
│  │  ┌──────────────┐  │  │  ┌──────────────┐  │                        │
│  │  │ price 100.00 │  │  │  │ price 100.50 │  │                        │
│  │  │  ├ order-3   │  │  │  │  ├ order-4   │  │                        │
│  │  │  └ order-10  │  │  │  │  └ order-11  │  │                        │
│  │  ├──────────────┤  │  │  ├──────────────┤  │                        │
│  │  │ price 99.50  │  │  │  │ price 101.00 │  │                        │
│  │  │  ├ order-1   │  │  │  │  ├ order-5   │  │                        │
│  │  │  └ order-8   │  │  │  │  └ order-12  │  │                        │
│  │  └──────────────┘  │  │  └──────────────┘  │                        │
│  └───────────────────┘  └───────────────────┘                         │
│                                                                        │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐                            │
│  │ Indexer  │  │ Market   │  │  Risk    │                            │
│  │ O(1)查询 │  │ Data     │  │ Control  │                            │
│  │ 订单/成交 │  │ L1/L2/   │  │ 价格偏离  │                            │
│  │ 用户索引  │  │ Ticks    │  │ 数量限制  │                            │
│  └──────────┘  └──────────┘  │ 频率限制  │                            │
│                              └──────────┘                            │
└────────────────────────────────────────────────────────────────────────┘
```

## 完整交易流程 (用户下单 → 成交 → 推送)

```
 用户/Frontend                    Gateway                     Engine+OrderBook              持久化+链上
 ─────────────                   ───────                     ────────────────              ──────────
      │                              │                              │                          │
      │ ① POST /api/v1/orders       │                              │                          │
      │  {"side":"buy",             │                              │                          │
      │   "type":"limit",           │                              │                          │
      │   "price":100,              │                              │                          │
      │   "quantity":50}            │                              │                          │
      │  Header: X-API-Key,         │                              │                          │
      │  X-Signature, X-Timestamp   │                              │                          │
      │────────────────────────────▶│                              │                          │
      │                             │                              │                          │
      │                             │ ② Middleware Chain           │                          │
      │                             │  Recovery→ReqID→CORS→Log    │                          │
      │                             │  → Auth(验签+时间戳+IP)      │                          │
      │                             │  → RateLimit(令牌桶)         │                          │
      │                             │      ↓ 注入 UserID           │                          │
      │                             │                              │                          │
      │                             │ ③ Handler 解析请求            │                          │
      │                             │  构建 Order 对象              │                          │
      │                             │                              │                          │
      │                             │ ④ engine.PlaceOrder(order)   │                          │
      │                             │─────────────────────────────▶│                          │
      │                             │                              │                          │
      │                             │                              │ ⑤ 风控检查                 │
      │                             │                              │  · 价格偏离 ≤ ±20%         │
      │                             │                              │  · 数量: 0 < qty ≤ 1M     │
      │                             │                              │  · 频率: ≤ 100/s/user     │
      │                             │                              │  · ClientOrderID 去重      │
      │                             │                              │        ↓                   │
      │                             │                              │                              │
      │                             │                              │ ⑥ 撮合匹配                  │
      │                             │                              │  价格优先 → 时间优先        │
      │                             │                              │  ┌──────────────────────┐  │
      │                             │                              │  │ Buy 100 @ 50         │  │
      │                             │                              │  │  ↕ match at 100      │  │
      │                             │                              │  │ Sell 100 @ 100 (qty) │  │
      │                             │                              │  └──────────────────────┘  │
      │                             │                              │        ↓                   │
      │                             │                              │  生成 Trade{taker,maker,   │
      │                             │                              │          price,qty}         │
      │                             │                              │        ↓                   │
      │                             │                              │ ⑦ 提交: 索引订单+成交       │
      │                             │                              │  更新 MarketData (L1/Tick) │
      │                             │                              │                              │
      │                             │                              │ ⑧ WAL 持久化 ──────────────▶│ orderbook.wal
      │                             │                              │   LogOrderAccepted()         │  {"type":"order_accepted",
      │                             │                              │   LogTrade()                 │   "order":{...}}
      │                             │                              │        ↓                   │  {"type":"trade_executed",
      │                             │                              │                              │   "trade":{...}}
      │                             │                              │ ⑨ 链上结算 ──────────────────▶│ settlement.journal
      │                             │                              │   SettleBatch(trades)        │  (或链上合约)
      │                             │                              │   返回 txHash                │  {"tx_hash":"seq-1-...",
      │                             │                              │   写入 Trade.SettlementTx    │   "trades":[...]}
      │                             │                              │        ↓                   │
      │                             │                              │                              │
      │                             │ ⑩ Response{Trades, nil}     │                              │
      │                             │◀─────────────────────────────│                              │
      │                             │                              │                              │
      │                             │ ⑪ 发布 FeedEvent             │                              │
      │                             │  · EventTrade    → Hub       │                              │
      │                             │  · EventOrderUpdate → Hub    │                              │
      │                             │        ↓                    │                              │
      │                             │ ⑫ WebSocket 推送            │                              │
      │ ⑬ JSON Response            │  {"type":"trade",            │                              │
      │  {"success":true,           │   "data":{trade}}            │                              │
      │   "data":{                  │  {"type":"order_update",     │                              │
      │    "order":{...},           │   "data":{order}}            │                              │
      │    "trades":[{              │  {"type":"depth",            │                              │
      │      "settlement_tx":       │   "data":{snapshot}}         │                              │
      │      "seq-1-..."            │  {"type":"level1",           │                              │
      │    }]}}                     │   "data":{l1}}               │                              │
      │◀────────────────────────────│─────────────────────────────▶│  WebSocket Client            │
      │                             │                              │                              │
      ▼                             ▼                              ▼                              ▼
   收到 REST 响应              实时 WS 推送                    订单簿状态更新                数据已持久化+上链
   settlement_tx 可验证        trades/depth/level1              等待下一笔订单                可审计、可回溯
```

## 核心数据流

```
  ┌──────────┐     ┌──────────┐     ┌───────────┐     ┌───────────┐     ┌──────────┐
  │  REST    │     │  Engine  │     │ OrderBook │     │    WAL    │     │ OnChain  │
  │ Handler  │ ──▶ │ process  │ ──▶ │ PlaceOrder│     │  持久化    │     │ 结算     │
  │          │     │  (串行)   │     │  (内存)    │     │  (磁盘)    │     │ (链/文件) │
  └──────────┘     └──────────┘     └───────────┘     └───────────┘     └──────────┘
       │                │                 │                 │                │
       │  构建Order     │                 │                 │                │
       │──────────────▶│                 │                 │                │
       │                │  PlaceOrder()   │                 │                │
       │                │────────────────▶│                 │                │
       │                │                 │ ① Risk Check    │                │
       │                │                 │ ② Match (撮合)  │                │
       │                │                 │ ③ Commit (索引) │                │
       │                │   return trades │                 │                │
       │                │◀────────────────│                 │                │
       │                │                 │                 │                │
       │                │  LogOrderAccepted + LogTrade      │                │
       │                │─────────────────────────────────▶│                │
       │                │                 │                 │  fsync()       │
       │                │                 │                 │                │
       │                │  SettleBatch(trades)              │                │
       │                │──────────────────────────────────────────────────▶│
       │                │                 │                 │      txHash    │
       │                │◀───────────────────────────────────────────────────│
       │                │                 │                 │                │
       │  Response      │                 │                 │                │
       │◀───────────────│                 │                 │                │
       │                │                 │                 │                │
       │  发布 FeedEvents 到 Hub → WebSocket Push          │                │
       │──────────────────────────────────────────────────▶│                │
```

## 撮合规则

```
价格优先 → 时间优先 (Price-Time Priority)

买入: 出价最高的优先匹配 (Bids 降序)
卖出: 要价最低的优先匹配 (Asks 升序)
同价格: 先挂单的优先成交 (FIFO 双向队列)

撮合价格: 以 Maker（挂单方）的价格成交
```

## 订单类型行为

| 类型 | TimeInForce | 撮合行为 | 剩余处理 |
|------|-------------|----------|----------|
| GTC 限价单 | GTC | 对侧价格 ≤ 限价则撮合 | 挂单等待 |
| IOC 限价单 | IOC | 能成交多少成交多少 | 剩余撤销 |
| FOK 限价单 | FOK | 全部成交或整单拒绝 | 不够则拒绝 |
| Post-Only | GTC | 不撮合（只挂单） | 会吃单则拒绝 |
| 市价单 | IOC | 以市场最优价成交 | 剩余撤销 |

## 安全层次

```
┌──────────────────────────────────────┐
│  传输安全: TLS (生产配置)             │
├──────────────────────────────────────┤
│  身份认证: APIKey + HMAC-SHA256 签名  │
│  防重放:  时间戳 ±30s 窗口            │
│  IP 白名单 (可选)                      │
├──────────────────────────────────────┤
│  频率限制: 令牌桶 (basic 10/s,        │
│           pro 50/s, enterprise 200/s) │
├──────────────────────────────────────┤
│  事前风控:                             │
│  · 价格偏离 ≤ ±20%                    │
│  · 单笔数量 ≤ 1M                     │
│  · ClientOrderID 幂等去重              │
├──────────────────────────────────────┤
│  数据保障:                             │
│  · WAL 预写日志 (零丢单)              │
│  · 链上结算 (不可篡改)                │
│  · Settlement Journal (可审计)        │
└──────────────────────────────────────┘
```

## 启动方式

```bash
# 开发模式 (使用默认配置)
go run ./cmd/orderbook/

# 生产模式 (指定配置和端口)
go run ./cmd/orderbook/ -config configs/config.yaml -addr :8080 -wal /data/orderbook.wal

# 编译二进制
go build -o orderbook ./cmd/orderbook/
./orderbook -config configs/config.yaml
```

## 监控端点

| 端点 | 用途 |
|------|------|
| `GET /healthz` | 存活探针 |
| `GET /readyz` | 就绪探针 |
| `GET /api/v1/depth` | 订单簿深度 (公开) |
| `GET /api/v1/level1` | 最优报价+24h统计 (公开) |
| `GET /api/v1/ticks` | 逐笔成交 (公开) |
