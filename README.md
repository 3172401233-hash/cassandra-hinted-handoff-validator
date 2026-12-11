# cassandra-hinted-handoff-validator

Cassandra hinted handoff 的**确定性进程内验证器**（Python 标准库，无第三方依赖）。
它复现并修复以下事故组合：副本故障期间协调器保存 hint、随后 token 环变化与
客户端重试、旧所有者迟到 hint 被送到新所有者、目标节点代次变化导致 hint 被静默
丢弃、删除与旧更新乱序重放导致数据复活，以及跨代次修复流拼接不同分区列。

本项目不连接真实 Cassandra、不访问磁盘/网络；节点、token、代次、虚拟计时和修复流
均为可重复的内存模型。它的价值是把协议不变量、边界和验收指标变成可执行测试与
JSON 报告。

## 快速开始

```bash
./run_checks.sh
```

该脚本依次执行：

1. `python3 -m compileall` 语法检查；
2. `python3 -m unittest discover -s tests -v`：33 个回归测试；
3. `python3 run_acceptance.py --strict`：运行主事故并写入严格验收报告。

也可以单独运行：

```bash
python3 -m unittest discover -s tests
python3 -m cassandra_hinted_handoff_validator acceptance --strict \
  --output artifacts/cassandra-hinted-handoff-report.json
python3 -m cassandra_hinted_handoff_validator demo
python3 -m cassandra_hinted_handoff_validator benchmark
python3 -m cassandra_hinted_handoff_validator chaos --seed 1 --steps 120
```

最近一次严格报告位于
`artifacts/cassandra-hinted-handoff-report.json`，混沌报告位于
`artifacts/chaos-report.json`，性能预算位于
`artifacts/cassandra-hinted-benchmark.json`。

## 事故根因与正确协议

| 原始故障 | 根因 | 本验证器的强制规则 |
| --- | --- | --- |
| 同一写入被新所有者执行两次 | hint 没有稳定写身份，重放缺少幂等账本 | `write_id + payload fingerprint`；同一副本对同一 `write_id` 只成功应用一次，重复返回 `DUPLICATE` |
| 旧 token 所有者 hint 直接进入新副本 | hint 只按 key 转发，未绑定环版本/区间 epoch/节点代次 | `TopologyBinding` 携带 `topology_version/range_epoch/range_id/target_node/target_generation/slot`；旧绑定只能被 fence，不能作为旧 envelope 直接 apply |
| 代次变化后 hint 被静默丢弃 | mismatch 分支直接 return，没有状态和追踪 | `HINT_FENCED` 事件 + `ReplayEnvelope`；在当前代次下创建新的安全重放，状态进入 `REROUTED_APPLIED/REROUTED_DUPLICATE/STALE_VERSION/QUARANTINED` |
| 删除后旧更新重放使数据复活 | 重放按到达顺序覆盖，缺少版本/墓碑调和 | 版本键为 `(timestamp, write_id)`；旧 PUT 不能覆盖新墓碑，旧 DELETE 也不能删除更新的列 |
| 修复流混合不同代次列 | repair frame 没有快照代次和校验边界 | frame 绑定 task/range/ring revision，校验 checksum 与所有列的 `snapshot_epoch`；混合 frame 整帧拒绝，不写入任何列 |
| 内存无限增长 | 队列/注册表只靠业务逻辑收敛 | hint、repair range、token ownership、replay queue 均有 item 与 encoded-byte 硬上限；超限抛 `CapacityExceeded` 并计数/背压 |
| 故障恢复时间和性能不可验证 | 没有预算模型与报告 | 主事故记录真实墙钟恢复时间；性能模型给出吞吐比与 P99 增幅，并在 5 个随机种子的混沌中复验 |

## 核心不变量

1. **每副本每写身份至多生效一次**：`Replica.application_counts[write_id] <= 1`，
   幂等账本带指纹；不同 payload 复用同一 `write_id` 会报冲突。
2. **写入版本单调调和**：PUT、DELETE、repair columns 都按
   `(timestamp, write_id)` 比较；墓碑与新列双向保护。
3. **旧代次 hint 不直接写新 owner**：协调器发现绑定过期后只生成当前绑定的
   `ReplayEnvelope`；新 envelope 仍携带原 `Mutation` 的 `write_id/timestamp`，
   因此重试、hint、repair 三条路径收敛到同一逻辑写入。
4. **已确认写入可追踪、不静默消失**：每个 hint 都有生命周期事件和最终 disposition；
   无法立即重放时进入隔离并调度 repair，而不是 `drop()`。
5. **修复帧原子且代次一致**：无效帧整体拒绝；有效一致快照按列做版本调和，
   不会把 gen1 的列和 gen2 的列拼成一个“从未存在过”的分区。
6. **四类关键内存有真实硬上限**：`MemoryLimits` 同时限制条目数和序列化字节数，
   `Watermark` 记录当前值、上限和高水位。
7. **未受影响范围隔离**：R3 token 范围在故障、环变更和恢复期间继续读写；
   混沌测试按最终 placement 校验所有 key。

## 目录结构

| 路径 | 职责 |
| --- | --- |
| `cassandra_hinted_handoff_validator/models.py` | `Mutation`、`Hint`、`ReplayEnvelope`、`ColumnState`、`TopologyBinding`、状态枚举 |
| `cassandra_hinted_handoff_validator/bounded.py` | 有界 Queue/Registry/LRU、字节计量、`MemoryLimits`、`Watermark` |
| `cassandra_hinted_handoff_validator/topology.py` | 确定性 token hash、token range、节点 generation、环版本与所有权绑定 |
| `cassandra_hinted_handoff_validator/storage.py` | 分区/列存储、墓碑双向版本保护、幂等账本、repair column 调和 |
| `cassandra_hinted_handoff_validator/hints.py` | 有界 hint 注册表与 disposition 汇总 |
| `cassandra_hinted_handoff_validator/replay.py` | 按版本排序的有界重放队列与同写合并 |
| `cassandra_hinted_handoff_validator/repair.py` | generation-scoped repair task、一致快照帧、checksum/epoch 校验 |
| `cassandra_hinted_handoff_validator/coordinator.py` | 写路径、客户端重试、hint fence、安全改道、恢复编排、水位聚合 |
| `cassandra_hinted_handoff_validator/legacy.py` | 故意保留旧缺陷的负对照，复现重复执行、复活、静默丢弃和跨代拼接 |
| `cassandra_hinted_handoff_validator/scenario.py` | UID 81430 主事故剧本与端到端报告 |
| `cassandra_hinted_handoff_validator/chaos.py` | 固定种子随机故障/重试/环变化/修复混沌 |
| `cassandra_hinted_handoff_validator/performance.py` | 吞吐比、P99 增幅、10 秒恢复预算模型 |
| `cassandra_hinted_handoff_validator/validator.py` | 10 项安全不变量与需求证据检查 |
| `cassandra_hinted_handoff_validator/acceptance.py` | 12 条需求矩阵和 JSON 验收报告 |
| `tests/` | 33 个 `unittest` 回归测试 |
| `docs/DESIGN.md` | 更完整的协议设计、时序和生产映射 |

## 编程接口示例

```python
from cassandra_hinted_handoff_validator import run_incident

report = run_incident()
assert report.passed
assert report.validation.passed
assert report.performance["passed"]
assert report.legacy.reproduced
```

也可以构造自定义有界集群：

```python
from cassandra_hinted_handoff_validator import HandoffCluster, MemoryLimits

cluster = HandoffCluster(MemoryLimits(
    max_hints=10_000,
    max_hint_bytes=32 * 1024 * 1024,
    max_replay_items=10_000,
    max_replay_bytes=32 * 1024 * 1024,
))
cluster.add_node("n-old", generation=1)
cluster.add_node("n-new", generation=1)
cluster.add_node("n-b", generation=1)
cluster.add_range("R1", 0, 5_000_000, ["n-old", "n-b"])
cluster.add_range("R2", 5_000_000, 10_000_000, ["n-new", "n-b"])
```

## 验收指标口径

- 恢复时限：主事故 `cluster.recover()` 的真实 `perf_counter` 墙钟时间必须
  `<= 10000 ms`；同时记录按操作数计费的虚拟成本。
- 吞吐底线：饱和故障窗口的确定性服务时间模型中，
  `throughput_ratio = baseline_total_latency / degraded_total_latency >= 0.75`。
- P99 上限：`(degraded_p99 - baseline_p99) / baseline_p99 <= 0.20`。
- 内存上限：所有关键队列的 `items <= max_items` 且 `bytes <= max_bytes`，
  并保留 `high_water_items/high_water_bytes`。
- 大积压冒烟：5000 条 hint 的恢复在本机约 0.6 秒完成，hint 编码内存约 3.1 MiB；
  该数字是进程内模型冒烟，不替代真实 Cassandra 压测。

## 模型边界与生产映射

本项目用 `write_id` 对应 Cassandra 的客户端幂等/重试身份与 mutation 身份，
用 `(timestamp, write_id)` 模拟带确定性 tie-break 的 write timestamp；用
`TopologyBinding` 对应 gossip generation、token metadata version、range ownership
epoch 和目标 host ID 的联合围栏；用 `RepairFrame.snapshot_epoch/checksum`
对应 repair session 的一致性快照与分区 manifest。

生产实现应把这里的内存队列替换为磁盘 hint log、Cassandra `hinted_handoff`
队列、repair session/repair data 和 token metadata，但协议不变量必须保留：
旧代次 envelope 不能绕过 fence、重试必须带稳定幂等键、删除/更新按版本调和、
repair 必须绑定单一一致快照，且所有积压结构必须有容量与背压。
