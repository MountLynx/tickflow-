# NullBackend 无状态化：fast mode 内存优化设计

> 日期：2026-12-04 | 状态：已实现（2026-12-05）
> 目标版本：tickflow-py 0.4.0（行为变更）
> 下游触发：SpecModule 嵌入 fast mode（`persist=False`）长循环/大 output 内存全量驻留

## 1. 问题

### 1.1 现象

SpecModule 推荐的嵌入配置 `persist=False + keep_records=False` 标称“全内存快速模式、零残留”，但长循环或大 output 下内存仍随 firing 总数线性增长。本机基准（500 次循环，每次新建 100KB output，tracemalloc 峰值）：

| 配置 | 耗时 | 峰值内存 | 后端保留 firings |
|---|---|---|---|
| `persist=True`（SqliteBackend） | 2.28s | 0.70 MB | 落盘 |
| `persist=False`（NullBackend，keep_records=True） | 0.052s | 50.89 MB | 500 |
| `persist=False + keep_records=False` | 0.051s | 50.51 MB | 500 |
| 真 no-op 后端 + keep_records=False | 0.026s | 0.31 MB | 0 |

环境：Windows / Python 3.13.7 / SQLite 3.50.4 / tickflow-py 0.3.0。

### 1.2 根因

`RunState` 本身已经窗口化：

- `_edges`：每节点最近 2 条 firing；
- `_state`：每节点 1 份 mutable state；
- `_fire_counts`：每节点计数器。

全量驻留来自 **`NullBackend._firings`**：

1. `RunState.record()` 把每个 `NodeState` 排入 `_pending`（`state.py:177-185`）。
2. `Runner._persist_tick()` 每 tick 调用 `flush_firings()`（`runner.py:355-374`）。
3. `flush_firings()` 无条件调用 `backend.save_firings()`（`state.py:187-200`）。
4. `NullBackend.save_firings()` 对每个 firing 执行 `to_json()` 并 append 到 `_firings`（`persistence.py:138-146`）。

`keep_records` 只控制内存 `_records`，且持久化与 records 正交（D11）：`keep_records=False` 只省掉 `_records` 的列表/dict 开销（约 0.4MB），不能阻止 backend 存储 output。

更关键的是，`NullBackend` 的冷查询 `firing_at()` / `firings_of()` 本来就是空实现（D7）——这些被保留的 firings 在 fast 路径上**没有读取方**，属于无功能收益的纯内存驻留。

## 2. 目标与非目标

### 目标

1. fast mode 内存与 firing 总数无关：只保留 `_edges` 窗口 + 当前 tick 的 `_pending`，即 O(nodes × 2 × output)。
2. 不改变持久化后端（JsonBackend / SqliteBackend）的任何行为，不改变引擎执行、输入解析、快照/恢复语义。
3. 把“fast mode 不支持 checkpoint/rollback”从隐式失败变成显式错误。

### 非目标

- 不新增 `MemoryBackend` / `NoopBackend` 等新后端；不保留 NullBackend 的历史能力。
- 不调整 `_edges` 窗口大小、每 tick 快照策略、`keep_records` 语义。
- 不优化 SQLite 写入性能（持久模式每 tick ~0.9ms 的代价不在本次范围）。
- 本次不改 SpecModule 代码（下游只 bump 依赖 + 更新 benchmark/文档）。
- `run_until_idle()` 的返回列表累积不在本次范围：该 API 会持有全部
  firing（含 output）；窗口级内存需用 `tick()` 驱动或丢弃返回列表。
  后续可加 `collect` 开关。

## 3. 设计决策

| # | 决策点 | 结论 |
|---|---|---|
| D1 | NullBackend 边界 | 完全无状态：firings / snapshots / checkpoints 全部丢弃 |
| D2 | checkpoint/rollback 行为 | NullBackend 下显式抛 `RuntimeError`，不静默 no-op |
| D3 | 手动 snapshot/restore | 保留；不经过 backend 的 checkpoint 存储，仍可用 |
| D4 | 测试迁移 | checkpoint/rollback 测试改用 `SqliteBackend(tmp_path)` |
| D5 | 版本 | `0.3.0 → 0.4.0`（行为变更，非静默兼容） |
| D6 | 下游 SpecModule | `Module(persist=False)` 已用 `NullBackend()`，无需改代码；发布后 bump 依赖 |

### 为什么选完全无状态

- fast mode 的定位就是“不回退、不落盘”；checkpoint/rollback 属于持久化后端能力，二者组合是反需求。
- 当前唯一使用内存 checkpoint 的是引擎测试，用途是零 I/O 测试夹具，不是产品能力。
- NullBackend 的名字语义就是“空”；保留任何历史都会让名字与行为不一致。

### 备选方案（已否决）

- **只丢 firings，保留内存 checkpoint**：兼容性最好、测试改动最少，但 NullBackend 仍持有命名快照；与“fast mode 无需回退”的定位不一致。若实施中发现 checkpoint 测试迁移成本过高，可作为回退方案。
- **`NullBackend(retain_firings=False)` 参数**：API 最小，但“Null 默认保留历史”的命名矛盾保留，且需要 Module 侧显式传参。
- **新增 `NoopBackend`**：需要新公开类、导出、Runner 的 `isinstance` 判定同步扩展；而 NullBackend 本就该是 no-op，新增类反而固化错误命名。

## 4. 详细改动

### 4.1 `tickflow/persistence.py`

模块 docstring：

- 明确 JsonBackend / SqliteBackend 是持久化后端；NullBackend 是 fast mode 的无状态后端，不保存任何内容。
- 删除“in-memory backend for tests that want to exercise the persistence wiring”的表述，改为“stateless backend for zero-I/O fast mode; use Json/Sqlite when history/checkpoints are needed”。

`NullBackend`：

- 删除 `_snapshots`、`_firings`、`_checkpoints` 三个字典（`__init__` 可为空或移除）。
- `save_snapshot` / `save_firing` / `save_firings` / `save_checkpoint`：no-op（`pass`）。
- `load_snapshot` / `load_checkpoint` / `firing_at` / `latest_tick`：返回 `None`。
- `list_snapshots` / `list_firings` / `firings_of` / `list_checkpoints`：返回 `[]`。
- 每个方法 docstring 标明“fast mode：不保留”。
- `Backend` Protocol 与 `runtime_checkable` 不变；JsonBackend / SqliteBackend 不动。

### 4.2 `tickflow/runner.py`

`checkpoint(label)`：

- 现有检查（backend/session 非空）之后，若 `isinstance(self._backend, NullBackend)`，抛
  `RuntimeError("checkpoint requires a persistent backend (NullBackend keeps no state)")`。
- 避免“checkpoint 看似成功、rollback 才 KeyError”的误导。

`rollback_to(label)`：

- 同样在 NullBackend 下抛上述 `RuntimeError`（而不是依赖 `load_checkpoint` 返回 None 后抛 `KeyError`）。
- `list_checkpoints()` 保持返回 `[]`。

不改动：`_persist_tick`、`_persistent` 判定、`snapshot()`、`restore()`、`to_json()`、`from_json()`。

### 4.3 `tickflow/async_runner.py`

继承 `Runner` 的 checkpoint 方法，无需改动；现有 `test_async_checkpoint_rollback` 迁移后端即可。

### 4.4 测试

**行为断言更新**

- `tests/test_persistence.py::test_null_backend_records_firings_but_no_snapshots`
  → 重命名为 `test_null_backend_keeps_no_state`：
  - `be.list_firings("s1") == []`
  - `be.list_snapshots("s1") == []`
  - `be.list_checkpoints("s1") == []`
  - `be.latest_tick("s1") is None`
  - `rn.audit_log()` 非空（默认 `keep_records=True`，审计来自 `_records`）
- `tests/test_audit_switch.py::test_async_runner_keep_records_false`
  - 后端断言从 `len(be.list_firings("s1")) > 0` 改为 `== []`；
  - `rn.audit_log() == []` 保持不变；
  - “持久化与 keep_records 正交”已由 `test_keep_records_false_still_persists_firings`（JsonBackend）覆盖。

**checkpoint/rollback 测试迁移**

- `tests/test_checkpoints.py` 中所有 `NullBackend()` → `SqliteBackend(tmp_path / "checkpoints.db")`，测试函数补 `tmp_path` fixture。
- `tests/test_async.py::test_async_checkpoint_rollback` 同上。
- `tests/test_remap.py::test_rollback_remap_resume` 同上。
- 迁移理由：这些测试验证的是持久化回退语义，SqliteBackend 是生产路径；NullBackend 不再提供该能力。

**新增测试**

- `tests/test_persistence.py::test_null_backend_checkpoint_raises`：
  - `rn.checkpoint("cp")` 抛 `RuntimeError`；
  - `rn.rollback_to("cp")` 抛 `RuntimeError`。
- 结构断言：`NullBackend` 实例不存在 `_snapshots` / `_firings` / `_checkpoints` 属性（防止未来回归到有状态实现）。

**保持不变的测试**

- `tests/test_storage_window.py::test_null_backend_cold_queries_degrade` 仍通过（save no-op 后 `firing_at` 仍 None、`firings_of` 仍 []）。
- `tests/test_audit_switch.py::test_keep_records_false_restore_keeps_empty` 仍通过（直接 `snapshot()/restore()`，不依赖 backend checkpoint）。
- `tests/test_persistence.py::test_null_backend_latest_tick_none` 仍通过。

### 4.5 文档与版本

- `README.md`：
  - NullBackend 定义：零磁盘 I/O、无每 tick 快照、无冷历史；补充“不保留 firings/snapshots/checkpoints；`audit()` 仅在 `keep_records=True` 时来自 `_records`；命名检查点需要 Json/Sqlite”。
  - Persistence backend 一节：说明每 tick 持久化适用于持久化后端，NullBackend 全部丢弃。
  - Memory table 的 NullBackend 列保持“窗口”描述，并明确没有 backend 历史。
- `README.zh.md`：同步上述两处。
- `pyproject.toml`：`version = "0.4.0"`。
- 发布 commit message 需标注 breaking change（NullBackend 不再保留状态、checkpoint/rollback 抛错）。
- 本设计文档提交到 `docs/null-backend-noop-design.md`。

### 4.6 下游 SpecModule（PyPI 发布后）

- 无需改 `module_harness` 代码：`Module(persist=False)` 已在 `module.py:231-233` 选择 `NullBackend()`。
- `pip install -U tickflow-py`，跑 `python -m pytest module_harness/tests/ -q`。
- 更新 `module_harness/tests/benchmarks/bench_storage_compare.py` 的注释与预期：
  - fast 内存不再是 `_records` 全量驻留；500×100KB 应从 ~50MB 降到窗口级（~0.3MB）。
- `docs/guides/embedding.md` 的“零残留”要点补充：磁盘零残留 + 内存窗口级；审计需 `keep_records=True`。
- 视需要更新 `docs/dev/progress/module-roadmap.md` 中嵌入 fast mode 的表述（不重写历史设计文档）。

## 5. 验证

### 5.1 功能验证

- 上游全量测试：`python -m pytest tests -q`。
  - 基线：290 passed / 1 failed（`test_bind_validation.py::test_w1_stacklevel_points_at_caller`，改动前即失败，与本次无关）。
  - 改动后要求：除该已知失败外全绿；新增/迁移测试通过。
- 手工验证：
  - `Runner(graph, reg, backend=NullBackend())` 跑循环 → `audit_log()` 非空、`list_firings()` 空。
  - `keep_records=False` → `audit_log()` 空、`list_firings()` 空。
  - `checkpoint()` / `rollback_to()` → `RuntimeError`。
  - `snap = rn.snapshot(); rn.restore(snap)` 仍可回退。

### 5.2 内存/耗时验证

同一基准（500 次 × 100KB 新 output，tracemalloc）：

| 指标 | 改动前 fast | 改动后 fast（预期） |
|---|---|---|
| 峰值内存 | 50.5 MB | ~0.3 MB |
| 耗时 | 0.051s | ~0.026s |

另跑 4001-tick 小 output 循环，确认 fast mode 耗时不回退（~0.05s），persist 路径不受影响（~3.7s）。

## 6. 兼容性与发布

- **破坏性变更**：NullBackend 不再保留 firings/snapshots/checkpoints；`list_*` 恒空，`checkpoint/rollback_to` 抛 `RuntimeError`。
- **迁移路径**：
  - 需要审计：`keep_records=True`（内存 `_records`，注意内存随 firing 数增长）。
  - 需要命名检查点/跨进程恢复：改用 `JsonBackend` / `SqliteBackend`。
  - 需要进程内手动回退：`snapshot()` / `restore()` 或 `to_json()` / `from_json()`。
- 版本 `0.4.0`；上游 commit + push；构建并发布 PyPI；再回到 SpecModule bump 依赖。
- 若发布后发现外部依赖 NullBackend 历史行为，按 semver 0.x 记录并在后续版本提供迁移说明；本次不保留兼容 shim。

## 7. 风险

| 风险 | 影响 | 缓解 |
|---|---|---|
| 外部用户依赖 NullBackend 的 firings/checkpoint | 行为变更 | 0.4.0 + README 迁移说明；明确替代后端 |
| checkpoint 测试迁移到 Sqlite 后暴露 `_persisted` 路径差异 | 测试失败 | 视为真实信号，修正测试或代码；不用 no-op 掩盖 |
| `keep_records=True` 仍全量驻留审计 | 内存仍增长 | 文档明确：窗口级内存需 `keep_records=False`；审计与窗口是两个开关 |
| `Runner.checkpoint` 增加 `isinstance(NullBackend)` 耦合 | 轻微 | 与现有 `_persistent` 判定一致；未来若新增 fast 后端再抽能力标记 |

## 8. 验收标准

1. `NullBackend` 不再持有任何会话状态；所有查询接口返回空。
2. fast mode 500×100KB 峰值内存 ≤ 1MB，且不随 firing 数增长。
3. `keep_records=True` 时 `audit_log()` 仍返回完整内存审计；`keep_records=False` 时为空。
4. 持久化后端（Json/Sqlite）行为与测试完全不变；除已知基线失败外全绿。
5. README 中英文同步；版本 0.4.0。
6. SpecModule bump 后，其测试全绿，benchmark 反映内存下降。