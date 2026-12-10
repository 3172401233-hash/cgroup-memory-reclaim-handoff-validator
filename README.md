# cgroup-memory-reclaim-handoff-validator

这是一个纯 Python 标准库实现的 cgroup 内存回收代次交接安全参考模型与验收器。它不读取或写入真实 `/sys/fs/cgroup`、`/proc`，也不会触发内核回收、回写或 OOM kill；所有竞态、时间、队列和性能数字都在进程内的确定性模型中运行，用于验证代次唯一归属、跨组回收/重复计费为零、受保护服务 OOM 闸门、不可回收压力可观测和有界元数据。

## 题面风险与实现对应

| 题面风险 | 本项目的强制规则 |
| --- | --- |
| 热更新后部分进程仍计入旧 cgroup | 每次配置热更新创建不可变 `cgroup_id#gen-N` 代次；进程归属用 CAS 原子切换，旧扫描快照进入 `reconcile_membership()` 后只产生纠正和告警，不进入权威计数 |
| 多个 cgroup 共享回收路径并跨组回收 | 调度候选只选择 `page.owner_token == request.token` 的页面；全局排序只决定顺序，不改变归属。跨代次写回上报直接拒绝并计数 |
| 页面回写被新 cgroup 重复统计 | 每个回收操作有唯一 `op_id` 和状态机；完成只允许 `WRITEBACK_PENDING -> COMPLETED` 一次，账本 `charge_completed()` 二次调用不重复计费；重复完成和错代上报均被拒绝 |
| 高优先级服务、批处理、文件缓存竞争 | 候选顺序先干净文件页和可回收 slab，再脏页/匿名页，最后固定/不可回收页；`critical` 代次带 `protected=True`，OOM 选择器排除受保护进程 |
| 受保护服务被误 OOM | `kill_process(protected_pid)` 抛出 `ProtectedOOMDenied` 并累计阻断；没有非保护受害者且只剩不可回收内存时，输出外部编排/告警决策，不杀保护服务 |
| 不可回收页让节点无限释放失败 | `PINNED`、无 swap 的匿名页等只分类一次，进入 `UNRECLAIMABLE` 并写入压力指标和告警；后续调度跳过，`max_unreclaimable_attempts=1`，确定性剧本在 20 个 tick 内进入 `unreclaimable_pressure` |
| 恢复时间、吞吐、P99 和元数据上限无边界 | 虚拟时钟按 0.1s/tick 推进；验收检查 10s 恢复、吞吐比 >=0.75、P99 比 <=1.20；请求队列、回写在途、注册表条目和共享字节预算全部硬上限 |

## 核心不变量

- 每个进程在权威进程表中只有一个当前 `token`；`generation.process_count` 与该代次下 `ACTIVE` 进程数守恒。
- 每个占用内存的页面只有一个 `owner_token`；`generation.resident_pages` 与该代次下所有占用态页面数守恒。
- 页面迁移必须经过 `PENDING_COPY -> COPIED -> VERIFIED -> COMMITTED`；校验失败回滚源归属，提交使用代次 CAS，提交前源代次是唯一权威。
- 回收或回写持有页面状态时，迁移被 `PageBusyError` 拒绝，避免迁移和回收同时修改归属。
- 事故收尾时先确认没有在途迁移/回写，再把旧代次上的剩余占用页（包括不可回收页）移交新 active 代次并退役旧代次；已回收页不再代表有效归属。
- 已完成回收操作与账本计费一一对应；`verify_invariants()` 会检查操作、账本和代次计数。
- 所有队列和注册表使用 `BoundedMap`/`BoundedQueue`/`MemoryBudget`；超容量抛出 `CapacityExceeded`，不会无限增长。
- 控制器使用 `RLock`；并发测试用 8 个线程同时迁移、调度回收和完成回写，结束后不变量仍成立。

## 协议链路

```text
配置热更新
  -> 旧代次 DRAINING，新代次 ACTIVE
  -> 进程 CAS 移交到新 token
  -> 旧 cgroupfs/记账快照对账并围栏
  -> 页面迁移：复制 -> 校验 checksum -> 提交新 token
  -> 回收请求按 token 过滤候选
  -> 干净页立即释放；脏页/匿名页进入有界回写队列
  -> 回写完成幂等释放并按操作所属代次计费
  -> 不可回收页一次分类、告警、形成压力指标
  -> OOM 选择器排除 protected；必要时请求外部动作
```

## 目录结构

- `cgroup_reclaim_handoff/config.py`：SLA 阈值、队列/注册表/字节预算。
- `cgroup_reclaim_handoff/bounded.py`：有界 Map、Queue、Ring 和共享 `MemoryBudget`。
- `cgroup_reclaim_handoff/models.py`：代次、进程、页面、回收操作、迁移、压力和告警模型。
- `cgroup_reclaim_handoff/ledger.py`：幂等回收账本和代次计数。
- `cgroup_reclaim_handoff/controller.py`：热更新、归属 CAS、迁移协议、回收调度、回写、OOM 和压力时间片。
- `cgroup_reclaim_handoff/verify.py`：生产/测试共用的不变量检查器。
- `cgroup_reclaim_handoff/performance.py`：配对延迟成本模型和本机归属热路径微基准。
- `cgroup_reclaim_handoff/naive.py`：只按 cgroup 名记账的旧路径对照。
- `cgroup_reclaim_handoff/scenario.py`：主事故、不可回收压力剧本和 24 种子混沌。
- `cgroup_reclaim_handoff/acceptance.py`、`cli.py`、`__main__.py`：验收报告和命令行入口。
- `tests/`：23 个 `unittest` 测试，覆盖协议、记账、保护、边界、并发、SLA 和 CLI。
- `examples/incident.json`：主事故的确定性时间线和契约说明。

## 快速运行

环境要求 Python 3.10+，仅标准库；不需要安装依赖。

```bash
# 编译、23 个测试、完整严格验收、CLI demo
bash run_checks.sh

# 只运行测试
python3 -m unittest discover -s tests -p 'test_*.py' -v

# 生成完整 JSON 验收报告
python3 run_acceptance.py --output artifacts/cgroup-reclaim-handoff-report.json --strict

# 快速验收（4 个混沌种子、60 ticks）
python3 run_acceptance.py --quick --output /tmp/cgroup-quick.json

# 查看内置事故摘要
python3 -m cgroup_reclaim_handoff demo
```

完整报告写入 `artifacts/cgroup-reclaim-handoff-report.json`，CLI demo 摘要写入 `artifacts/demo-summary.json`。

## 当前确定性验收结果

以下数字来自当前仓库的完整验收报告；虚拟时间是确定性 tick 模型，性能 P99 来自配对服务成本模型，另附本机热路径微基准。

| 契约 | 要求 | 实测 | 结果 |
| --- | --- | --- | --- |
| 主事故压力恢复 | `<= 10.0s` | `0.80s` 虚拟时间 | PASS |
| 正常业务吞吐 | `>= 基线 75%` | ratio `0.794661`，模型吞吐 `2000.0 -> 1589.32 TPS` | PASS |
| P99 延迟增幅 | `<= 20%` | ratio `1.019703`，增加 `1.97%`；`223.778 -> 228.187 µs` | PASS |
| 单进程/单页有效代次 | 违规 `0` | `verify_invariants().ok=true`；15 个业务进程均在 gen-2；收尾移交 `896` 个旧代次残留占用页，3 个旧业务代次退役，非 active 归属进程/页面均为 `0` | PASS |
| 跨组回收计费 | `0` | 所有完成操作均按自身 `token` 计费；错代上报拒绝 `1` 次 | PASS |
| 重复计费 | `0` 次重复入账 | `4480` 个完成操作恰好计费 `4480` 页；重复回写完成拒绝 `1` 次 | PASS |
| 受保护服务 OOM | 误杀 `0` | PID `1001` 的 kill 被阻断 `1` 次，`protected_killed=[]` | PASS |
| 陈旧进程归属 | 全部对账 | `10` 个旧快照被围栏，另识别 `1` 个未知 PID；15 个业务进程全部移交 gen-2 | PASS |
| 页面迁移 | 单权威提交 | `448` 个迁移全部 committed；checksum 失败回滚有专项测试 | PASS |
| 不可回收压力 | 可观测、不无限重试 | 主剧本 `1152` 页 / `4,718,592 B`；专用剧本 `960` 页 / `3,932,160 B`，每页尝试次数 `1`，状态进入 `unreclaimable_pressure` | PASS |
| 回收队列上限 | 有真实硬上限 | 配置上限 `1024`，主剧本峰值 `7` | PASS |
| 回写状态上限 | 有真实硬上限 | 在途回写上限 `256`，主剧本峰值 `256`；队列满时产生 backpressure 而不是无限入队 | PASS |
| cgroup/回收元数据内存 | 有真实硬上限 | 共享预算上限 `64 MiB`，主剧本峰值记账 `9,448,628 B`；专用不可回收剧本使用 `2 MiB` 预算，峰值 `1,566,396 B` | PASS |
| 随机混沌 | 所有种子不变量通过 | `24/24` 通过 | PASS |
| 单元/并发/CLI 测试 | 全部通过 | `23/23 unittest` 通过 | PASS |

对照的旧实现 `naive.run_naive_contrast()` 会复现题面事故：18 个进程双重归属、8 次跨代回写计费、12 次重复回写计费、PID `1001` 被错误 OOM，以及 46,080 次不可回收重试演示；安全控制器的对应计数全部为零或被显式拒绝。

## 生产化映射

这个仓库交付的是可执行的安全协议和验收器，不是直接补丁内核或 cgroup 控制器。落到真实节点时，可把 `MemoryReclaimController` 的代次 CAS 映射到 cgroup 配置版本/所有权序号，把 `BoundedMap` 换成带容量和淘汰策略的内核或用户态元数据表，把 `ReclaimOperation.op_id` 映射到回写 cookie/事务 ID，并把 `PressureSnapshot` 对接到 PSI、`memory.events`、`memory.stat` 和节点监控。真实 P99/吞吐应使用业务压测或内核 trace 替换 `performance.py` 的成本模型；协议不变量、幂等键、围栏顺序和容量闸门可以直接作为实现与回归测试口径。
