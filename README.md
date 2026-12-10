# MPTCP Subflow Data Owner Validator

纯 Python 标准库实现的 MPTCP 多宿主迁移数据 owner 校验器。它把主路径失效、备份子流启用、`ADD_ADDR`、`REMOVE_ADDR`、NAT rebinding、连接令牌轮换、迟到 ACK、同序号异内容、旧子流重发和备份路径重复写入建模成确定性离散事件系统，同时运行安全状态机与旧实现负面对照，输出可复放的不变量、SLO 和内存上限报告。

这是进程内参考模型和回归工具，不发送真实 MPTCP 报文，不修改 Linux 内核、路由表或 NAT 状态。所有毫秒、延迟、丢包和队列数字都来自内置确定性模型；生产移植要点见 [`docs/DESIGN.md`](docs/DESIGN.md)。

## 一分钟运行

```bash
python3 --version
python3 -m unittest discover -s tests -p 'test_*.py' -v

python3 -m mptcp_owner_validator acceptance \
  --seeds 7,42,101,20261210 \
  --packet-count 12000 \
  --output artifacts/mptcp-acceptance.json \
  --strict

python3 -m mptcp_owner_validator demo \
  --seed 7 \
  --packet-count 12000 \
  --output artifacts/mptcp-demo-report.json

bash run_checks.sh
```

也可以使用根入口：

```bash
python3 validate.py run --seed 7 --packet-count 12000 --mode safe
python3 validate.py acceptance --seeds 7 --packet-count 12000 --strict
```

测试只依赖 `unittest`；环境若安装 pytest，`python3 -m pytest -q` 也会收集同一套测试。当前验证环境为 Python 3.14.4，代码要求 Python 3.10+，无第三方依赖。

## 当前验收结果

`bash run_checks.sh` 在本机通过 25 个 unittest，并生成 `artifacts/mptcp-acceptance.json` 与 `artifacts/mptcp-demo-report.json`。四 seed、每 seed 22 项门禁，共 `88/88` 通过；seed 7 的两次独立运行指纹完全一致：`dc0305cfd5306a10c5eb1423`。

| 合同 | 阈值 | 四 seed 实测最差值 | 结果 |
| --- | ---: | ---: | --- |
| 路径恢复时间 | `<= 2000 ms` | `200 ms` | 通过 |
| 切换后未恢复丢包率 | `< 0.01%`（`< 0.0001`） | `0 / 12,288,000` 字节，`0.000000` | 通过 |
| 吞吐比 | `>= 75%` 基线 | `0.983502` | 通过 |
| P99 延迟比 | `<= 115%` 基线 | `1.058309` | 通过 |
| 其他租户交付 | 全部完成且无长间隔 | 两个租户各 `1800/1800` 包，最大间隔 `11.989 ms` | 通过 |
| RTO 上界 | `<= 1000 ms` | 备份路径峰值 `58.586 ms`；主路径初始 `250 ms` | 通过 |
| 内存容器 | 条目数和字节双上限 | 所有容器 `rejected=0` | 通过 |
| 确定性复放 | 指纹一致 | seed 7 两次指纹相同 | 通过 |

四 seed 的吞吐比在 `0.983502` 到 `0.983594` 之间，P99 比值在 `1.058256` 到 `1.058309` 之间。报告中的基线使用相同 seed、相同 12000 个数据块和相同背景租户，但不注入迁移故障。

### 内存上限峰值

字节数是模型中的显式记账：记录固定开销、ID/摘要字符串长度，等待确认条目还计入未确认数据块长度。它不是 Python RSS，但每个容器都强制执行条目数和估算字节数双限制；超限会抛出 `MemoryLimitError` 并转化为发送背压或 `memoryRejections` 统计。

| 容器 | 当前/峰值条目 | 条目上限 | 峰值字节 | 字节上限 |
| --- | ---: | ---: | ---: | ---: |
| 子流注册表 | `4` | `16` | `2,987` | `16,384` |
| 地址注册表 | `4` | `32` | `1,339` | `32,768` |
| 当前子流映射 | `12,000` | `20,000` | `2,713,000` | `4,000,000` |
| 接收序号账本 | `12,000` | `20,000` | `2,628,981` | `4,000,000` |
| 等待 ACK 队列 | `43` 峰值 | `512` | `56,350` | `1,048,576` |
| 重传队列 | `1` 峰值 | `2,048` | `283` | `524,288` |
| 事件环 | `4,096` | `4,096` | 仅计数 | — |
| 违规环 | `2` 峰值 | `1,024` | 仅计数 | — |

事件环写满后只保留最近事件并累计 `evicted`；映射和接收账本在本战役的固定窗口内保留全部 12000 个序号记录，容量仍有固定上界。

### 负面对照

`mptcp_owner_validator.legacy.run_legacy_incident()` 故意保留题目中的旧行为，四 seed 下均复现：

- `4` 次重复写记录，包括 NAT 双路径、令牌更新后旧子流重发、同序号异内容和备份重传。
- `1` 个 DSN 同时出现两种内容，`1` 次冲突内容被旧接收逻辑接受。
- `1` 次 ACK 水位回退，`2` 次旧 ACK 修改映射 owner。
- `1` 次令牌栅栏失效、`2` 个地址黑洞、`1` 次双路径交付。
- RTO 无界翻倍到 `204,800 ms`，全局 FIFO 队头阻塞使其他租户停顿 `2,600 ms`。

验收矩阵要求这些病理全部被旧对照复现，同时要求安全实现中对应错误接受数为零。

## 故障剧本

| 模拟时间 | 事件 | 安全状态机行为 |
| ---: | --- | --- |
| `0 ms` | 主路径 `sf-primary` 承载 12000 个 1024 字节块；两个背景租户各发 1800 包 | 建立唯一 DSN 序列、主映射和独立租户事件流 |
| `200 ms` | `ADD_ADDR addr-backup`，备份子流进入 standby | 注册地址和子流，不改变当前 owner |
| `700 ms` | `ADD_ADDR addr-wifi-home` | 增加候选路径，等待选择 |
| `1000 ms` | 主路径失效；`REMOVE_ADDR addr-primary`（generation 2）；同时 `ADD_ADDR addr-new-5g`；备份 NAT 映射端口从 `61000` rebind 到 `62010` | 主路径标记 failed；地址事件按代次入账；NAT 事件保留 `sf-backup` 身份并进入 probing；切换期暂停旧路径 RTO 扫描 |
| `1090/1180 ms` | 新 5G 和备份 NAT 探测成功 | 更新 RTT/RTO，确认地址可用 |
| `1200 ms` | 原子迁移提交：mapping epoch `1`、token epoch `1` | 仅把未确认的约 19–20 个 DSN 重指到 `sf-backup`；旧主路径 fenced、旧地址 revoked；主动重传未决块；恢复计时为 `200 ms` |
| `1320 ms` | 旧子流迟到 ACK，带旧 token/mapping epoch | 只允许单调推进连接级 ACK 水位和清理等待项，不改写 owner、令牌或地址 |
| `1420 ms` | 低水位旧 ACK | 拒绝并计入 `ackRollbackRejections` |
| `1520 ms` | 令牌更新后尝试从 `sf-primary` 发送已确认序号 | 子流状态和 token epoch 双栅栏拒绝 |
| `1620 ms` | 备份路径重复提交同一 DSN 和同一摘要 | 接收账本判定 duplicate，不第二次写入 |
| `1720 ms` | 旧子流对同一 DSN 提交不同摘要 | 判定 `content_conflict`，保留首次规范摘要 |
| `4210 ms` | 注入备份路径单个块丢失 | SACK 移除已乱序收到的块；有界 RTO 队列只重传缺失块；队列峰值为 1 |
| 约 `12.2 s` | 全部主序列和背景租户交付完成 | 水位到达末尾，ACK 等待队列为空，生成报告和指纹 |

默认战役中安全实现有 20–21 个主路径在途块在到达点被判定丢失，迁移时重传 19–20 个；另有 1 个备份注入丢包由 RTO/SACK 恢复。所有应用字节最终连续交付，未恢复字节为 0。

## 安全语义

- 每个连接只有一条规范 DSN 序列。`CanonicalReceiver` 以 DSN 为键保存首次接受的长度和内容摘要；相同 DSN、相同摘要的再次提交是幂等 duplicate；相同 DSN、不同摘要立即冲突拒绝，不覆盖规范内容。
- `MappingLedger` 每个 DSN 只有一条当前映射记录。迁移通过递增 `mapping_epoch` 和 `token_epoch` 原子提交，只重分配未终态记录；已 ACK/已交付记录保留历史 owner，但不会再参与当前发送。
- ACK 水位只增不减。迟到 ACK 可以推进水位、标记 ACK、清理 `ack_wait` 和更新 RTT；`record_ack()` 不接收也不执行 owner 重写。低水位或相等水位 ACK 被分类为 rollback/duplicate。
- 连接令牌轮换后，旧 token 的新数据发送被拒绝；旧 token 报文若匹配已接受块则作为 stale duplicate 抑制。旧子流在迁移提交后进入 `fenced`，发送授权同时检查子流状态、token epoch 和 mapping epoch。
- 地址事件带 `generation/sequence`。旧代次 `ADD/REMOVE/NAT` 被拒绝；已撤销地址只有更高 generation 才能重新引入。NAT rebinding 更新端点和 path generation，但不创建新的数据序号空间，也不改变 DSN owner 表。
- `REMOVE_ADDR` 与路径失效不会直接删除仍有未决映射的路径；协调器先完成候选探测和原子映射提交，再 fence 旧子流并撤销地址。活跃未决映射不会指向 failed/fenced 子流或不可用地址。
- 接收端按连续 DSN 前缀交付；乱序块进入有界账本并通过 SACK 告知发送端。SACK 只移除已收到块的等待计时，RTO 只重传真正缺失的块，避免一个缺口引发全窗口 RTO 级联。
- RTO 使用确定性 Jacobson 估计，并设置 `20 ms` 下限、`1000 ms` 上限、指数退避上限和每子流最大重试次数。重传项进入独立 `BoundedQueue`，等待 ACK 项进入独立 `BoundedTable`，两者都有条目和字节上限。
- 两个背景租户使用独立流量、延迟和交付统计；离散事件循环不使用全局阻塞 FIFO，因此目标连接的超时/重传不会阻塞其他租户。

## 编程使用

```python
from mptcp_owner_validator import run_campaign, run_simulation
from mptcp_owner_validator.acceptance import evaluate_run

campaign = run_campaign(seeds=[7, 42], packet_count=12000)
assert campaign["overallPassed"]
print(campaign["gateSummary"])

safe = run_simulation(seed=7, packet_count=12000, mode="safe")
baseline = run_simulation(seed=7, packet_count=12000, mode="baseline")
gates = evaluate_run(safe, baseline)
assert all(gate["pass"] for gate in gates)
print(safe.report["recoveryMs"], safe.report["applicationLossRate"])
```

也可以直接把自定义 `SimulationConfig` 和 `MemoryLimits` 传入 `run_simulation`，或使用 `MPTCPMigrationEngine` 的事件方法注入自己的地址、ACK、数据和故障事件。

## 模块结构

- `mptcp_owner_validator/models.py`：DSN、摘要、端点、地址/子流/映射/等待项/重传项、ACK、违规和内存限制模型。
- `mptcp_owner_validator/bounded.py`：`BoundedTable`、`BoundedQueue`、`BoundedRing`，统一条目/字节双上限和峰值统计。
- `mptcp_owner_validator/sequence.py`：规范接收账本、内容冲突检测、连续重组、单调 ACK 水位和迁移代次映射。
- `mptcp_owner_validator/paths.py`：地址代次栅栏、`ADD/REMOVE/NAT` 状态、探测确认和子流候选选择。
- `mptcp_owner_validator/metrics.py`：线性插值百分位、比率和确定性报告指纹。
- `mptcp_owner_validator/engine.py`：离散事件堆、确定性网络延迟/丢包、SACK、RTO、重传队列、迁移提交、混沌注入和租户流量。
- `mptcp_owner_validator/legacy.py`：无栅栏旧实现负面对照及其病理门禁。
- `mptcp_owner_validator/acceptance.py`：基线对比、22 项 seed 门禁、多 seed 战役、复放指纹和 JSON 报告。
- `mptcp_owner_validator/cli.py`、`mptcp_owner_validator/__main__.py`、`validate.py`：`run`、`acceptance`、`demo`、`legacy` 命令。
- `tests/`：25 个 `unittest`，覆盖有界容器、序号幂等/冲突、ACK 单调、地址栅栏、端到端 SLO、内存边界、旧对照和 CLI。
- `docs/DESIGN.md`：状态机、时序、不变量和向真实 MPTCP 实现移植的映射。

## 产物

- `artifacts/mptcp-acceptance.json`：四 seed 完整门禁、每 seed 安全/基线报告、旧对照和复放指纹。
- `artifacts/mptcp-demo-report.json`：seed 7 单 seed 演示报告。
- `artifacts/run-checks.log`：最近一次 `run_checks.sh` 的编译、测试和验收输出。
- `artifacts/demo-output.txt`：演示命令的终端摘要。

## 模型边界

该仓库验证的是可移植的状态机和验收方法，不声称已经在内核或真实移动客户端中实现 MPTCP。模型中的网络延迟、抖动、丢包和地址事件是确定性抽象；真实部署还需要处理 MPTCP 选项解析、HMAC/令牌、内核 `mptcp` 路径管理器、`rtnetlink` 地址事件、NAT 超时、真实 RSS/sk_buff 记账和端到端测量。`docs/DESIGN.md` 给出了对应移植点。
