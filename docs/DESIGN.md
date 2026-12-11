# Cassandra Hinted Handoff 代次围栏与最终一致性设计

## 1. 事故模型

主剧本按以下顺序构造：

1. 初始环包含 R1/R2/R3，副本放置为 `[n-old,n-b]`、`[n-c,n-b]`、`[n-ok,n-b]`。
2. `n-old` 与 `n-c` 故障；协调器对 R1/R2 的写入分别生成 hint。
3. 同一 `w-retry-1` 先在 `n-b` 生效并为 `n-old` 保存 hint；客户端超时后用相同
   `write_id` 重试。
4. R1 发生 token 环变化：`n-old` 被 `n-new` 替代，range epoch 与 topology version
   递增；重试在当前绑定下写入 `n-new`，`n-b` 识别重复。
5. 旧 hint 迟到。不安全路径会把它直接发给当前 owner，导致同一写在 `n-new` 执行两次；
   安全路径在协调器 fence，创建当前代次的 replay envelope，重放时被幂等账本识别。
6. `n-c` 以 generation 2 重启。旧 hint 的目标代次不匹配；旧实现静默丢弃，安全实现
   记录 `HINT_FENCED` 并改道到 `n-c@gen2`。
7. `w-old-update@ts=100` 与 `w-delete-1@ts=200` 的 hint 即使以相反顺序到达，
   副本版本调和也保证最终为删除。
8. 一条混合 `snapshot_epoch=1/3` 的 repair frame 被整帧拒绝；随后从 `n-b`
   构造当前 ring revision 的一致快照，原子应用 `name/city` 两列。
9. R3 始终属于 `n-ok/n-b`，故障期间的初始读和恢复后的写均成功。

`legacy.py` 用无 fence、无幂等、无版本守卫、无 repair epoch 校验的旧模型复现全部
四类现象，作为负对照。

## 2. 关键数据结构

### 2.1 Mutation 与 Binding 分离

`Mutation` 是逻辑写入，包含稳定 `write_id`、key、operation、timestamp、columns 和
payload fingerprint。客户端重试、hint、reroute 和 repair 都复用同一逻辑身份。

`TopologyBinding` 是一次投递的拓扑围栏：

```text
topology_version + range_id + range_epoch + start/end
+ target_node + target_generation + replica_slot
```

旧 hint 保存创建时 binding；重放前必须重新解析当前 binding。只有 binding 完全一致且
目标在线时才允许直接应用原 hint。任何字段过期都进入 fenced reroute。

### 2.2 版本与墓碑

总序键为 `(timestamp, write_id)`：

- 旧 PUT 不能覆盖更新的 partition tombstone；
- 旧 DELETE 不能删除更新的列；
- 更新的 PUT 可以在旧 tombstone 之后重建分区；
- 相同 `write_id` + 相同 fingerprint 是幂等 no-op；
- 相同 `write_id` + 不同 fingerprint 是协议冲突，不能静默覆盖。

### 2.3 Hint 生命周期

```text
PENDING
  -> APPLIED / DUPLICATE / STALE_VERSION
  -> FENCED -> REROUTE_QUEUED
              -> REROUTED_APPLIED / REROUTED_DUPLICATE / STALE_VERSION
  -> QUARANTINED (queue cap or repeated topology churn) + safety repair
```

每个状态转换写 `TraceLog`；报告导出每个 hint 的目标代次、环版本、状态、原因和
resolution。Trace 自身也是有界 ring buffer，但主验收与混沌种子均不发生事件淘汰。

### 2.4 Repair 隔离

`RepairTask` 绑定一个 `RepairRange` 和 `repair_epoch`。`RepairFrame` 必须满足：

- task、repair epoch、range、ring revision、range epoch 一致；
- token 落在区间内；
- checksum 与规范化列集合一致；
- 所有列的 `snapshot_epoch` 等于 frame epoch 和 task ring revision。

校验失败时不调用副本写入，只增加 `rejected_frames` 并返回原因。有效帧通过
`Replica.apply_repair_columns` 按 `write_id` 分组并走同一版本/幂等路径。

## 3. 内存上限

| 结构 | 默认条目上限 | 默认字节上限 | 超限行为 |
| --- | ---: | ---: | --- |
| `HintStore` | 512 | 4 MiB | `CapacityExceeded`，写路径背压，不无限暂存 |
| `ReplayQueue` | 512 | 4 MiB | `CapacityExceeded`，hint 转 quarantine 并调度 repair |
| `RepairManager.tasks` | 128 | 1 MiB | `CapacityExceeded`；同绑定合并，同目标旧代次任务 supersede |
| Token nodes/ranges/changes | 256/256/512 | 各 1 MiB | `CapacityExceeded` |
| `TraceLog` | 4096 | 512 KiB | 最旧事件 ring 淘汰并计数 |
| Client requests / replica partitions | 4096 / 100000 | 1 MiB / 列上限 | LRU 或硬拒绝 |

字节数使用确定性 JSON 编码长度加每条记录开销，Watermark 同时暴露当前值、上限、
rejected 和 high-water。

## 4. SLO 口径

性能模型以基础服务时间 1.0 ms 和确定性抖动构造基线；故障窗口最坏加入 0.15 ms
有界争用：

```text
throughput_ratio ≈ 1 / 1.15 = 0.8708 >= 0.75
p99_increase   ≈ 0.15       <= 0.20
```

主事故恢复使用真实 `time.perf_counter` 包裹 hint dispatch、replay 和可选 repair；
验收要求 `elapsed_ms <= 10000`。5000 hint 积压冒烟在当前容器中约 0.6 秒完成。

## 5. 验收映射

| 需求 | 自动检查 |
| --- | --- |
| 每写只在对应代次/所有权下一次 | `test_storage_version.py`、`test_incident_scenario.py::test_same_retry...`、`SafetyValidator.exactly_one_application` |
| 旧 hint 不写新副本 | `test_bounded_and_ring.py::test_reassignment...`、主报告 `HINT_FENCED` |
| 已确认写入不永久消失 | `test_incident_scenario.py::test_unretried_old_hint...`、`no_unresolved_hints` |
| 删除/更新/重试最终一致 | `test_storage_version.py` 乱序墓碑用例、主剧本 delete key 断言 |
| 丢失 hint 可追踪 | `test_incident_scenario.py::test_every_hint_is_terminal_and_traceable`、报告 `hint_dispositions/trace` |
| 跨代 repair 不拼接 | `test_repair_performance_legacy.py::RepairIsolationTests` |
| 恢复 <=10s | `test_incident_scenario.py::test_recovery_meets_ten_second_budget` |
| 吞吐 >=75%、P99 <=20% | `test_repair_performance_legacy.py::PerformanceBudgetTests` |
| 四类内存真实上限 | `test_bounded_and_ring.py`、`SafetyValidator.bounded_memory` |
| 未受影响范围正常 | `test_incident_scenario.py::test_unaffected_range...`、`unaffected_ranges` |
| 随机交错正确 | `tests/test_chaos.py` 五个种子 |
| 旧缺陷可复现 | `test_repair_performance_legacy.py::test_legacy_negative_control...` |
