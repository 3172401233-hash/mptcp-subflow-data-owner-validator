# MPTCP 数据 owner 校验器设计

## 目标

题目中的故障不是单一网络丢包，而是迁移期间多个权威来源同时变化：主路径失效、备份路径启用、地址增删、NAT 映射变化、连接令牌轮换，以及迟到 ACK 和重复/冲突数据。校验器需要证明两件事：

1. 数据面只有一条连续序列，每个 DSN 的内容只被当前映射接受一次。
2. 控制面只有一套当前映射和代次，旧子流、旧令牌、旧地址和旧 ACK 不能回退状态或改写迁移后的会话。

实现采用确定性离散事件模型。事件时间单位为毫秒，所有随机数来自固定 seed 的 `random.Random`；同一配置两次运行的完整报告指纹一致。

## 核心状态

连接 `conn-mobile-79787` 下维护四类有界状态：

- `CanonicalReceiver.chunks`：DSN 到 `AcceptedChunk(digest,length,subflow,epochs,delivered)` 的接收账本。
- `MappingLedger.records`：DSN 到 `MappingRecord(owner, mapping_epoch, token_epoch,state)` 的当前映射。
- `AddressRegistry.addresses` 与 `SubflowRegistry.subflows`：地址生命周期和子流路径状态、RTT/RTO 统计。
- `AckWait` 与 `RetransmitQueue`：等待 ACK 的在途块和到期重传项。

所有表都由 `BoundedTable` 或 `BoundedQueue` 限制条目数和估算字节数。事件和违规使用固定长度 ring，避免诊断日志本身成为无限内存。

## 序号和内容所有权

数据块使用字节序列起点 `dsn` 和 `length` 表示。默认 MSS 为 1024，第 `i` 个块的 DSN 是 `base_dsn + i * MSS`。规范摘要由连接 ID、DSN、长度和 seed 确定性生成；安全发送路径永远使用同一摘要。

接收一个提交时按以下顺序判断：

1. 连接、长度和 DSN 范围合法。
2. 若 DSN 已存在：
   - 长度和摘要相同：`duplicate`，不写第二遍。
   - 摘要不同：`content_conflict`，保留首次摘要并记录违规。
3. 若使用旧 token epoch 且 DSN 未知：`fenced`。
4. 若 DSN 已低于连续交付水位：`duplicate`。
5. 否则插入唯一账本，然后从 `expected_dsn` 开始推进连续前缀。

只有连续前缀中的块会计入应用交付字节和延迟样本。乱序块可以存在，但不会提前交付。

映射表以 DSN 为主键，因此同一序号不可能有两条当前 owner 记录。迁移提交时，`MappingLedger.commit_migration()` 递增 mapping/token epoch，并只把非终态且仍属于旧 owner 的记录改到备份子流。已经 ACK 或交付的记录保留历史 owner，不参与新发送。

## ACK、SACK 和迟到事件

累计 ACK 的 `ack_dsn` 是接收端下一个期望 DSN。`MappingLedger.record_ack()` 维护单调 `ack_watermark` 和 `ack_cursor`：

- `ack_dsn < watermark`：记录 `ackRollbackRejections`，不修改水位。
- 相等：计为 duplicate ACK。
- 更大：沿 DSN 游标线性标记覆盖范围内的映射，返回被确认 DSN；引擎删除对应 `AckWaitEntry` 并用样本更新子流 RTT。

迟到 ACK 即使来自 `sf-primary` 且携带旧 epoch，也只能触发上述连接级确认处理。`record_ack()` 没有 owner、地址或 token 写入参数，因此它不能把映射改回旧子流。

接收端在每个 ACK 中附带当前乱序未交付 DSN 的 SACK 列表。发送端收到 SACK 后把对应映射标记为 `SACKED` 并从等待 ACK 表移除，使 RTO 扫描不会重传已到达块。累计 ACK 后续仍会把这些记录推进到 `ACKED`。

RTO 不做无界指数爆炸：

- Jacobson 平滑 RTT 和 RTT 方差。
- RTO 限制在 `[20 ms, 1000 ms]`。
- 超时时退避因子最多到 8，RTO 仍受 1000 ms 上限约束。
- 每个子流最多 8 次重试；超过后记录 `rtoExhausted` 和错误违规。
- RTO 到期先进入有界 `RetransmitQueue`，由维护事件按到期时间弹出；重传使用同一 DSN 和摘要、新的 attempt，接收端幂等去重。

## 地址和迁移栅栏

`AddressEvent` 带 `generation` 和 `sequence`。地址注册表遵循：

- 更高 generation 的 ADD 可以更新或重新引入地址。
- 相同 generation 的重复事件计为 replay/duplicate。
- 更低 generation 的事件计为 stale。
- REMOVE 把地址置为 `REMOVED` 并写 tombstone generation；同代重复 REMOVE 幂等。
- NAT rebinding 更新端点和 NAT mapping ID，增加 `path_generation`，把相关子流置为 `PROBING`；探测成功后确认地址为 active 并回到 standby/active 候选。

主战役在 `t=1000 ms` 同时收到主路径失败、旧地址 REMOVE、新地址 ADD 和备份 NAT rebind。控制器没有立即删除旧映射，而是：

1. 标记 `sf-primary=FAILED` 和 `failure_at`。
2. 应用地址代次事件和 NAT 更新。
3. 调度新路径/NAT 探测。
4. 在 `t=1200 ms` 探测成功后原子提交迁移。
5. 递增 epoch，重指未决映射，更新等待项 epoch。
6. 把旧子流置为 `FENCED`，旧地址置为 `REVOKED`，新 active 子流设为 `sf-backup`。
7. 主动重传所有未决块。

`recoveryMs = cutoverAtMs - failureAtMs = 200 ms`，远低于 2000 ms 合同。

切换期间 `migration_pending=True`，RTO 扫描跳过旧路径，避免控制器在 200 ms 协调窗口内对失败路径产生无意义超时；提交后所有未决项已由迁移重传接管。

## 租户隔离

主连接和两个背景租户拥有独立 `BackgroundFlow`、RNG、发送计划、延迟样本和交付统计。事件堆按时间顺序处理所有连接，不存在一个全局阻塞 FIFO。目标连接的重传或 RTO 不会占住背景租户的事件处理；报告分别给出每个租户的交付数、最大相邻交付间隔和吞吐比。

旧实现 `legacy.py` 则故意使用全局 FIFO 和无界 RTO，脚本化复现其他租户停顿 2600 ms、RTO 增长到 204800 ms。

## SLO 计算

- 恢复时间：主路径失败事件到迁移提交事件的虚拟时间差。
- 应用丢包率：`(expectedBytes - receiver.deliveredBytes) / expectedBytes`，只统计最终未连续交付的字节；网络丢包和可恢复重传不计入最终损失。
- 吞吐比：安全战役 `deliveredBytes * 1000 / (lastDeliveryAt - firstSendAt)` 除以同 seed 基线的同名指标。
- P99 比：每个块从首次发送到其连续交付的样本，使用线性插值百分位；安全和基线使用相同 workload。
- 内存：每个容器记录 current/peak items/bytes、容量和 rejected 数。

默认四 seed 结果为恢复 200 ms、最终丢包 0、吞吐比约 0.9835–0.9836、P99 比约 1.0583。

## 验收门禁

`acceptance.evaluate_run()` 对每个 seed 生成 22 项门禁，覆盖：

- 规范序列完整且 DSN 唯一接受数等于 workload。
- 每个 DSN 只有规范摘要，冲突被拒绝。
- 重复写入被抑制，ACK 水位单调，旧 ACK 不改 owner。
- token/子流栅栏阻止旧发送。
- 地址事件不产生未决坏 owner 或黑洞。
- 恢复时间、丢包、吞吐、P99、RTO、SACK/RTO 队列恢复。
- 背景租户持续传输。
- 无 error 级未解决违规。
- 所有内存容器不超容量。

`run_campaign()` 运行四个 seed、每个 seed 的基线和安全战役、旧对照，并额外重放 seed 7 比较指纹。任何门禁或复放失败时 CLI `--strict` 返回非零。

## 向真实 MPTCP 移植

本模型中的状态可以映射到真实实现中的以下边界：

- DSN 账本对应 MPTCP data sequence 和接收重组队列；内容摘要在真实协议中可由 payload checksum、传输层校验和或上层记录哈希辅助，不能用子流序号替代连接级 DSN。
- `MappingRecord.owner_subflow_id` 对应 MPTCP 子流到 DSN 区间的调度/发送归属；迁移必须使用 generation/epoch 或等价 fence，而不是让迟到 ACK 直接修改调度表。
- token epoch 对应 MPTCP 连接令牌/key 和路径管理器世代；令牌轮换后旧子流的新数据发送应在发送授权层拒绝，已在途旧报文按重复/陈旧处理。
- `AddressRegistry` 对应 `ADD_ADDR`/`REMOVE_ADDR` 选项、地址 ID、`rtnetlink` 地址事件和路径管理器；NAT rebinding 应通过新端点入站报文或探测确认后更新绑定，保留子流和连接身份。
- SACK/RTO 逻辑应映射到 MPTCP 数据 ACK、TCP SACK 或等价确认信息、每子流 RTO、重传队列和拥塞控制；RTO 必须有系统级上限和重试上限。
- `BoundedTable`/`BoundedQueue` 对应 `sk_buff`、重组队列、等待 ACK 树、重传队列、子流和地址表的实际内存上限；超限应背压或拒绝，而不是无限增长。
- 多租户隔离对应每连接/每 cgroup 的发送队列、调度配额和内存记账；不能让单个迁移连接的重传队列占满全局队列。

真实系统还需要测量内核栈、真实 RTT、NAT 超时、无线抖动和端到端 P99；本仓库提供的是可重复的状态机与验收方法，而不是这些物理指标的替代品。
