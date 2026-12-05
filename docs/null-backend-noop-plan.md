# NullBackend 无状态化（fast mode 内存优化）Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 让 tickflow 的 `NullBackend` 成为真正无状态后端，使 fast mode 内存不随 firing 总数增长，并把 checkpoint/rollback 的后端要求显式化。

**Architecture:** 只改 `NullBackend` 的读写实现与 `Runner` 的 checkpoint 守卫；`RunState` 的 2 条窗口、持久化后端、audit 语义保持不变。先把 checkpoint/rollback 测试迁移到 `SqliteBackend` 覆盖真实持久路径，再改行为，保证每个提交测试可绿。

**Tech Stack:** Python 3.10+ / pytest / SQLite / tracemalloc

**设计文档:** `docs/null-backend-noop-design.md`（commit `6d6c600`）

---

## 文件结构

| 文件 | 责任 | 改动 |
|---|---|---|
| `tickflow/persistence.py` | Backend 协议与实现 | `NullBackend` 改为完全 no-op（删除三个存储字典） |
| `tickflow/runner.py` | Runner 生命周期与 checkpoint | NullBackend 下 `checkpoint/rollback_to` 抛 `RuntimeError` |
| `tests/test_checkpoints.py` | 检查点/rollback 语义测试 | 6 个用例迁移到 `SqliteBackend(tmp_path)` |
| `tests/test_async.py` | AsyncRunner 测试 | checkpoint/rollback 用例迁移到 `SqliteBackend(tmp_path)` |
| `tests/test_remap.py` | 图重映射测试 | rollback+remap 用例迁移到 `SqliteBackend(tmp_path)` |
| `tests/test_persistence.py` | 后端行为测试 | 更新 NullBackend 无状态断言；新增 checkpoint 报错测试 |
| `tests/test_audit_switch.py` | keep_records 语义测试 | 更新 NullBackend 不保留 firings 的断言 |
| `README.md` / `README.zh.md` | 用户文档 | NullBackend 语义、fast mode、checkpoint 前置条件 |
| `pyproject.toml` | 版本 | `0.3.0 → 0.4.0` |
| SpecModule（下游） | 依赖/benchmark/嵌入文档 | bump `tickflow-py`、修正 benchmark 与文档 |

---

### Task 1: 迁移 `test_checkpoints.py` 的检查点测试到 SqliteBackend

**Files:**
- Modify: `tests/test_checkpoints.py`

- [ ] **Step 1: 在 import 中加入 `SqliteBackend`**

把：
```python
from tickflow import parse, Runner, Registry, JsonBackend
```
改为：
```python
from tickflow import parse, Runner, Registry, JsonBackend, SqliteBackend
```

- [ ] **Step 2: 迁移 6 个依赖命名检查点/rollback 的用例**

按下表把函数签名加上 `tmp_path`，并把 `be = NullBackend()` 换成 `be = SqliteBackend(tmp_path / "checkpoints.db")`：

| 函数 | 新签名 |
|---|---|
| `test_checkpoint_save_and_list` | `def test_checkpoint_save_and_list(tmp_path):` |
| `test_rollback_to_checkpoint_restores_state` | `def test_rollback_to_checkpoint_restores_state(tmp_path):` |
| `test_rollback_to_missing_label_raises` | `def test_rollback_to_missing_label_raises(tmp_path):` |
| `test_checkpoint_overwrites_same_label` | `def test_checkpoint_overwrites_same_label(tmp_path):` |
| `test_rollback_to_then_set_registry` | `def test_rollback_to_then_set_registry(tmp_path):` |
| `test_async_rollback_to_then_set_registry` | `def test_async_rollback_to_then_set_registry(tmp_path):` |

每个用例的第一行保持 `r = _reg()`，第二行改为：
```python
    be = SqliteBackend(tmp_path / "checkpoints.db")
```

`test_async_rollback_to_then_set_registry` 的 `be` 在内部 `_run()` 里，同样替换：
```python
def test_async_rollback_to_then_set_registry(tmp_path):
    """AsyncRunner.rollback_to + set_registry two-step flow."""
    import asyncio
    from tickflow.async_runner import AsyncRunner

    async def _run():
        r = _reg()
        be = SqliteBackend(tmp_path / "checkpoints.db")
        rn = AsyncRunner(_loop_graph(r), r, backend=be, session_id="s1")
        await rn.run_until_idle(max_ticks=20, pause_at={3})
        rn.checkpoint("cp3")
        rn.rollback_to("cp3")
        assert rn.tick_count == 3
        rn.set_registry(_reg_double())
        assert rn.registry.has_body("incr")

    asyncio.run(_run())
```

**保留 NullBackend 的 3 个用例**（不涉及命名检查点）：
- `test_set_registry_swaps_body`（只读 `audit_log()`，来自 `_records`）
- `test_restore_then_set_registry`（手动 `snapshot()/restore()`）
- `test_async_set_registry`（无 checkpoint）

- [ ] **Step 3: 运行测试**

Run:
```bash
python -m pytest tests/test_checkpoints.py -q
```
Expected: `14 passed`

- [ ] **Step 4: 提交**

```bash
git add tests/test_checkpoints.py
git commit -m "test(checkpoints): 检查点测试改用 SqliteBackend 覆盖持久路径"
```

---

### Task 2: 迁移 `test_async.py` 的 checkpoint/rollback 用例

**Files:**
- Modify: `tests/test_async.py`

- [ ] **Step 1: import 加入 `SqliteBackend`**

把：
```python
from tickflow import parse, Registry, Failure, JsonBackend, RunStatus
```
改为：
```python
from tickflow import parse, Registry, Failure, JsonBackend, RunStatus, SqliteBackend
```

- [ ] **Step 2: 替换用例**

把：
```python
def test_async_checkpoint_rollback():
    r = _reg()
    from tickflow.persistence import NullBackend
    be = NullBackend()
```
改为：
```python
def test_async_checkpoint_rollback(tmp_path):
    r = _reg()
    be = SqliteBackend(tmp_path / "checkpoints.db")
```

- [ ] **Step 3: 运行测试**

Run:
```bash
python -m pytest tests/test_async.py -q
```
Expected: `9 passed`

- [ ] **Step 4: 提交**

```bash
git add tests/test_async.py
git commit -m "test(async): checkpoint/rollback 用例改用 SqliteBackend"
```

---

### Task 3: 迁移 `test_remap.py` 的 rollback+remap 用例

**Files:**
- Modify: `tests/test_remap.py`

- [ ] **Step 1: import 加入 `SqliteBackend`**

把：
```python
from tickflow import parse, Runner, Registry
```
改为：
```python
from tickflow import parse, Runner, Registry, SqliteBackend
```

- [ ] **Step 2: 替换用例**

把：
```python
def test_rollback_remap_resume():
    """Full workflow: run→checkpoint→rollback→remap→resume with new edge."""
    from tickflow.persistence import NullBackend

    r = _loop_reg()
    be = NullBackend()
```
改为：
```python
def test_rollback_remap_resume(tmp_path):
    """Full workflow: run→checkpoint→rollback→remap→resume with new edge."""
    r = _loop_reg()
    be = SqliteBackend(tmp_path / "remap.db")
```

- [ ] **Step 3: 运行测试**

Run:
```bash
python -m pytest tests/test_remap.py -q
```
Expected: `12 passed`

- [ ] **Step 4: 提交**

```bash
git add tests/test_remap.py
git commit -m "test(remap): rollback+remap 用例改用 SqliteBackend"
```

---

### Task 4: NullBackend 无状态化 + checkpoint 显式报错（TDD）

**Files:**
- Modify: `tests/test_persistence.py`
- Modify: `tests/test_audit_switch.py`
- Modify: `tickflow/persistence.py`
- Modify: `tickflow/runner.py`

- [ ] **Step 1: 改写 `test_persistence.py` 的 NullBackend 用例**

把现有函数：
```python
def test_null_backend_records_firings_but_no_snapshots():
    """Fast mode (D7): firings are recorded, per-tick snapshots are skipped.

    A per-tick snapshot embeds the full in-memory audit (O(n^2) serialization
    over a long run) and has no consumer in a zero-persistence run; named
    checkpoints still work via explicit save_checkpoint.
    """
    r = _reg()
    g = _loop_graph(r)
    be = NullBackend()
    rn = Runner(g, r, backend=be, session_id="s1")
    rn.run_until_idle(max_ticks=20)
    # No per-tick snapshots in fast mode.
    snaps = be.list_snapshots("s1")
    assert snaps == []
    # Firings still recorded.
    fs = be.list_firings("s1")
    assert len(fs) == len(rn.audit_log())
```

替换为：
```python
def test_null_backend_keeps_no_state():
    """Fast mode: NullBackend discards firings/snapshots/checkpoints.

    Audit still works through RunState._records when keep_records=True;
    NullBackend itself is stateless.
    """
    r = _reg()
    g = _loop_graph(r)
    be = NullBackend()
    rn = Runner(g, r, backend=be, session_id="s1")
    rn.run_until_idle(max_ticks=20)
    assert be.list_firings("s1") == []
    assert be.list_snapshots("s1") == []
    assert be.list_checkpoints("s1") == []
    assert be.latest_tick("s1") is None
    # keep_records=True: audit comes from the in-memory _records, not backend.
    assert rn.audit_log()
    # No hidden storage dictionaries (regression guard).
    assert not hasattr(be, "_firings")
    assert not hasattr(be, "_snapshots")
    assert not hasattr(be, "_checkpoints")


def test_null_backend_checkpoint_raises():
    r = _reg()
    rn = Runner(_loop_graph(r), r, backend=NullBackend(), session_id="s1")
    rn.run_until_idle(max_ticks=5)
    with pytest.raises(RuntimeError, match="persistent backend"):
        rn.checkpoint("cp")
    with pytest.raises(RuntimeError, match="persistent backend"):
        rn.rollback_to("cp")
```

- [ ] **Step 2: 更新 `test_audit_switch.py` 的异步断言**

把：
```python
    asyncio.run(rn.run_until_idle(max_ticks=50))
    assert rn.audit_log() == []
    # Backend still has firings.
    assert len(be.list_firings("s1")) > 0
```
改为：
```python
    asyncio.run(rn.run_until_idle(max_ticks=50))
    assert rn.audit_log() == []
    # NullBackend is stateless: no backend firing history either.
    assert be.list_firings("s1") == []
```

- [ ] **Step 3: 运行目标测试，确认失败**

Run:
```bash
python -m pytest tests/test_persistence.py::test_null_backend_keeps_no_state \
  tests/test_persistence.py::test_null_backend_checkpoint_raises \
  tests/test_audit_switch.py::test_async_runner_keep_records_false -v
```
Expected: 3 failed（`list_firings` 仍非空；`checkpoint()` 未抛错；异步断言仍为旧行为）。

- [ ] **Step 4: 实现 NullBackend no-op**

在 `tickflow/persistence.py` 中，把模块 docstring 的这一段：
```python
A :class:`NullBackend` (in-memory) is provided for tests that want to exercise
the persistence wiring without touching disk.
```
改为：
```python
A :class:`NullBackend` is provided for zero-I/O fast mode: it implements the
protocol but discards every write (no firings, snapshots, or checkpoints).
Use :class:`JsonBackend` or :class:`SqliteBackend` when history, audit
persistence, or checkpoints are required.
```

并把整个 `NullBackend` 类替换为：
```python
class NullBackend:
    """Stateless backend for zero-I/O fast mode.

    Implements the full :class:`Backend` protocol, but every write is
    discarded and every read returns empty/``None``. Fast-mode runners skip
    per-tick snapshots anyway; this backend also drops firings and named
    checkpoints, so memory stays bounded by the RunState window. Use
    :class:`JsonBackend` or :class:`SqliteBackend` when history, audit
    persistence, or checkpoints are required.
    """

    def save_snapshot(self, session_id: str, tick: int, snap: dict) -> None:
        """Discard: fast mode keeps no snapshots."""

    def load_snapshot(self, session_id: str, tick: int) -> dict | None:
        return None

    def latest_tick(self, session_id: str) -> int | None:
        return None

    def list_snapshots(self, session_id: str) -> list[int]:
        return []

    def save_firing(self, session_id: str, firing: Any) -> None:
        """Discard: fast mode keeps no firing history."""

    def save_firings(self, session_id: str, firings: list) -> None:
        """Discard: fast mode keeps no firing history."""

    def list_firings(self, session_id: str, since_tick: int = 0) -> list[dict]:
        return []

    def firing_at(self, session_id: str, node: str, k: int) -> Any | None:
        return None  # fast mode: no cold history

    def firings_of(self, session_id: str, node: str) -> list[tuple[int, Any]]:
        return []  # fast mode: no cold history

    def save_checkpoint(self, session_id: str, label: str, snap: dict) -> None:
        """Discard: fast mode keeps no checkpoints."""

    def list_checkpoints(self, session_id: str) -> list[tuple[str, int]]:
        return []

    def load_checkpoint(self, session_id: str, label: str) -> dict | None:
        return None
```

- [ ] **Step 5: 在 `Runner` 中显式拒绝 NullBackend 检查点**

在 `tickflow/runner.py` 的 `checkpoint()` 中，把：
```python
    def checkpoint(self, label: str) -> None:
        """Save the current state as a named checkpoint in the backend."""
        if self._backend is None or self._session_id is None:
            raise RuntimeError("checkpoint requires a backend and session_id")
        self._backend.save_checkpoint(self._session_id, label, self.snapshot())
```
改为：
```python
    def checkpoint(self, label: str) -> None:
        """Save the current state as a named checkpoint in the backend."""
        if self._backend is None or self._session_id is None:
            raise RuntimeError("checkpoint requires a backend and session_id")
        if isinstance(self._backend, NullBackend):
            raise RuntimeError(
                "checkpoint requires a persistent backend "
                "(NullBackend keeps no state)"
            )
        self._backend.save_checkpoint(self._session_id, label, self.snapshot())
```

在 `rollback_to()` 中，把：
```python
    def rollback_to(self, label: str) -> None:
        """Restore to a named checkpoint."""
        if self._backend is None or self._session_id is None:
            raise RuntimeError("rollback_to requires a backend and session_id")
        snap = self._backend.load_checkpoint(self._session_id, label)
```
改为：
```python
    def rollback_to(self, label: str) -> None:
        """Restore to a named checkpoint."""
        if self._backend is None or self._session_id is None:
            raise RuntimeError("rollback_to requires a backend and session_id")
        if isinstance(self._backend, NullBackend):
            raise RuntimeError(
                "rollback_to requires a persistent backend "
                "(NullBackend keeps no state)"
            )
        snap = self._backend.load_checkpoint(self._session_id, label)
```

`NullBackend` 已在 `runner.py:66` 导入，无需新增 import。

- [ ] **Step 6: 运行目标测试，确认通过**

Run:
```bash
python -m pytest tests/test_persistence.py::test_null_backend_keeps_no_state \
  tests/test_persistence.py::test_null_backend_checkpoint_raises \
  tests/test_audit_switch.py::test_async_runner_keep_records_false -v
```
Expected: `3 passed`

- [ ] **Step 7: 跑全量测试**

Run:
```bash
python -m pytest tests -q
```
Expected: `291 passed, 1 failed`。唯一失败是改动前就存在的
`tests/test_bind_validation.py::test_w1_stacklevel_points_at_caller`；不得出现新的失败。

- [ ] **Step 8: 提交**

```bash
git add tickflow/persistence.py tickflow/runner.py tests/test_persistence.py tests/test_audit_switch.py
git commit -m "feat!: NullBackend 无状态化（fast mode 内存不随 firing 增长）"
```

---

### Task 5: 更新 README（中英文）与版本号

**Files:**
- Modify: `README.md`
- Modify: `README.zh.md`
- Modify: `pyproject.toml`

- [ ] **Step 1: 更新 `README.md` 的 fast mode 段落**

把：
```
`NullBackend` also enables **fast mode**: per-tick snapshot persistence is
skipped entirely (the audit serialisation it implies was O(n²) over long
runs), at the cost of no cold history — `A[k]` reads outside the window and
full `firings_of()` degrade to `Missing` / the 2-entry window.
```
改为：
```
`NullBackend` also enables **fast mode**: every backend write is discarded —
no per-tick snapshots, no firing history, no named checkpoints — so memory
stays bounded by the 2-entry window. `A[k]` reads outside the window and
full `firings_of()` degrade to `Missing` / the 2-entry window; `audit()`
works only through `keep_records=True`'s in-memory `_records`. Named
checkpoints require a persistent backend (`JsonBackend` / `SqliteBackend`).
```

- [ ] **Step 2: 更新 `README.md` 的持久化段落**

把：
```
the nodes that fired that tick. Fast mode (`NullBackend`) skips per-tick
snapshot persistence entirely.
```
改为：
```
the nodes that fired that tick. Fast mode (`NullBackend`) discards every
backend write entirely: no per-tick snapshots, no firings, no named
checkpoints.
```

- [ ] **Step 3: 更新 `README.md` 的后端清单**

把：
```
- **`NullBackend`**: in-memory fast mode — no disk I/O, no per-tick
  snapshots, no cold history (`A[k]` outside the window degrades to
  `Missing`). Good for tests and hot loops.
```
改为：
```
- **`NullBackend`**: stateless fast mode — no disk I/O, no per-tick
  snapshots, no firings, no checkpoints, no cold history (`A[k]` outside
  the window degrades to `Missing`). Good for hot loops and zero-I/O runs;
  use `JsonBackend` / `SqliteBackend` when history or checkpoints are
  required.
```

- [ ] **Step 4: 更新 `README.md` 的命名检查点段落**

在代码块：
```python
rn.rollback_to("after_prep")       # restore to that checkpoint
```
之后补一行说明：
```
Named checkpoints require a backend that stores snapshots: `JsonBackend` or
`SqliteBackend`. `NullBackend` raises `RuntimeError` for `checkpoint()` /
`rollback_to()`.
```

- [ ] **Step 5: 同步 `README.zh.md`**

把：
```
`NullBackend` 同时启用**快进模式**：完全跳过每 tick 快照持久化（其隐含
的审计序列化在长运行中是 O(n²) 的），代价是没有冷历史——窗口外的 `A[k]`
读取和完整 `firings_of()` 退化为 `Missing` / 2 条目的窗口。
```
改为：
```
`NullBackend` 同时启用**快进模式**：所有后端写入都被丢弃——不存每 tick
快照、不存 firing 历史、不存命名检查点——内存只受 2 条窗口约束。窗口外的
`A[k]` 读取和完整 `firings_of()` 退化为 `Missing` / 2 条目的窗口；
`audit()` 仅在 `keep_records=True` 时来自内存 `_records`。命名检查点需要
持久化后端（`JsonBackend` / `SqliteBackend`）。
```

把：
```
激发过的节点。快进模式（`NullBackend`）完全跳过每 tick 快照持久化。
```
改为：
```
激发过的节点。快进模式（`NullBackend`）丢弃所有后端写入：无每 tick 快照、
无 firings、无命名检查点。
```

把：
```
- **`NullBackend`**：内存快进模式——零磁盘 I/O、无每 tick 快照、无冷
  历史（窗口外的 `A[k]` 退化为 `Missing`）。适合测试和热点循环。
```
改为：
```
- **`NullBackend`**：无状态快进模式——零磁盘 I/O、无每 tick 快照、无
  firings、无检查点、无冷历史（窗口外的 `A[k]` 退化为 `Missing`）。适合
  热点循环和零 I/O 运行；需要历史/检查点请用 `JsonBackend` /
  `SqliteBackend`。
```

在：
```python
rn.rollback_to("after_prep")       # 恢复到该检查点
```
之后补一行说明：
```
命名检查点需要能存快照的后端：`JsonBackend` 或 `SqliteBackend`。
`NullBackend` 对 `checkpoint()` / `rollback_to()` 抛 `RuntimeError`。
```

- [ ] **Step 6: 升版本**

把 `pyproject.toml`：
```toml
version = "0.3.0"
```
改为：
```toml
version = "0.4.0"
```

- [ ] **Step 7: 提交**

```bash
git add README.md README.zh.md pyproject.toml
git commit -m "docs: NullBackend 无状态化说明；版本 0.4.0"
```

---

### Task 6: 验证内存与全量测试

**Files:**
- 无（只运行验证；如需修复再改代码）

- [ ] **Step 1: 跑内存基准**

Run:
```bash
python - <<'PY'
import time
import tracemalloc

from tickflow import NullBackend, Registry, Runner, parse

N = 500
r = Registry()
r.body("seed_zero", lambda v: 0)

@r.body("big")
def _big(v):
    return {"payload": "x" * 100_000}

r.guard("always", lambda v: True)
g = parse(
    "[seed]-->A\nseed.body: seed_zero\nA.body: big\nA.join: OR\n"
    "A--|always|-->A",
    registry=r,
)
rn = Runner(g, r, backend=NullBackend(), keep_records=False)
tracemalloc.start()
t0 = time.perf_counter()
while rn.tick_count < N:
    rn.tick()
dt = time.perf_counter() - t0
cur, peak = tracemalloc.get_traced_memory()
tracemalloc.stop()
print(f"{dt:.3f}s current={cur / 1e6:.2f}MB peak={peak / 1e6:.2f}MB")
PY
```
Expected: `peak` ≈ 0.3 MB（必须 ≤ 1 MB）；耗时约 0.03s。改动前同一脚本峰值约 50 MB。

- [ ] **Step 2: 跑全量测试**

Run:
```bash
python -m pytest tests -q
```
Expected: `291 passed, 1 failed`，失败仅为已知基线
`tests/test_bind_validation.py::test_w1_stacklevel_points_at_caller`。

- [ ] **Step 3: 手工验证手动回退仍可用**

Run:
```bash
python - <<'PY'
from tickflow import NullBackend, Registry, Runner, parse
from tickflow.views import Missing

r = Registry()
r.body("seed_zero", lambda v: 0)

@r.body("passthru")
def _p(v):
    for _n, val in v.items():
        if val is not Missing:
            return val
    return None

@r.body("incr")
def _incr(v):
    return v.A.value + 1

r.guard("cont", lambda v: v.B.value < 3)
g = parse(
    "[seed]-->A\nseed.body: seed_zero\nA.body: passthru\nA.join: OR\n"
    "A-->B\nB.body: incr\nB--|cont|-->A",
    registry=r,
)
rn = Runner(g, r, backend=NullBackend(), session_id="s1")
rn.run_until_idle(max_ticks=20, pause_at={3})
snap = rn.snapshot()
rn.run_until_idle(max_ticks=20)
rn.restore(snap)
assert rn.tick_count == 3
print("snapshot/restore OK")
PY
```
Expected: `snapshot/restore OK`（手动 snapshot/restore 不经过 backend checkpoint 存储）。

- [ ] **Step 4: 提交（仅当 Step 1-3 发现问题并修复）**

若无需修复则跳过。若有修复：
```bash
git add -u
git commit -m "fix: NullBackend 无状态化验证修复"
```

---

### Task 7: 发布与下游 SpecModule 同步（需用户确认后执行）

**Files:**
- Modify: `C:\Users\xingy\Desktop\开发\SpecModule\pyproject.toml`
- Modify: `C:\Users\xingy\Desktop\开发\SpecModule\module_harness\tests\benchmarks\bench_storage_compare.py`
- Modify: `C:\Users\xingy\Desktop\开发\SpecModule\docs\guides\embedding.md`

> **Gate:** `git push` / `twine upload` 是外部可见操作，执行前必须得到用户明确同意。

- [ ] **Step 1: 推送上游（先征得用户同意）**

```bash
git push origin main
```

- [ ] **Step 2: 构建并发布 0.4.0（先征得用户同意）**

```bash
python -m build
python -m twine upload dist/tickflow_py-0.4.0*
```
Expected: PyPI 上出现 `tickflow-py 0.4.0`。

- [ ] **Step 3: 在 SpecModule 中升级依赖**

```bash
cd "C:\Users\xingy\Desktop\开发\SpecModule"
python -m pip install -U "tickflow-py==0.4.0"
```

把 `pyproject.toml`：
```toml
    "tickflow-py>=0.3.0,<0.4",
```
改为：
```toml
    "tickflow-py>=0.4.0,<0.5",
```

- [ ] **Step 4: 修正 SpecModule 的内存 benchmark**

在 `module_harness/tests/benchmarks/bench_storage_compare.py` 的
`bench_engine_memory()` 中，把：
```python
    if mode == "persist":
        rn = Runner(g, r)
    else:
        rn = Runner(g, r, backend=NullBackend())
```
改为：
```python
    if mode == "persist":
        rn = Runner(g, r)
    else:
        # fast 的窗口级内存只在 keep_records=False 时成立；NullBackend 不保留历史。
        rn = Runner(g, r, backend=NullBackend(), keep_records=False)
```

把打印说明：
```python
    print(f"  （fast 的 keep_records 全量驻留 _records；persist 只留窗口 2 条，"
          f"其余落盘）")
```
改为：
```python
    print("  （persist 只留窗口 2 条，其余落盘；fast 用 keep_records=False，"
          "NullBackend 不保留历史，内存同为窗口级）")
```

- [ ] **Step 5: 运行 SpecModule 测试与 benchmark**

```bash
python -m pytest module_harness/tests/ -q
python module_harness/tests/benchmarks/bench_storage_compare.py --memory-only
```
Expected:
- 测试全绿；
- benchmark 的 fast 峰值从 ~50 MB 降到 ≤ 1 MB（persist 仍约 0.7 MB）。

- [ ] **Step 6: 更新嵌入指南**

在 `docs/guides/embedding.md` 中，把：
```
- **零残留可选**——`persist=False` + `status_file=False` + `keep_records=False` 时嵌入方磁盘上不留任何 `.specmodule/` 产物（全内存快速模式）。
```
改为：
```
- **零残留可选**——`persist=False` + `status_file=False` + `keep_records=False` 时嵌入方磁盘上不留任何 `.specmodule/` 产物，内存也只保留每节点 2 条窗口（tickflow `NullBackend` 不保留 firing 历史/检查点）。审计需 `keep_records=True`（内存全量）。
```

- [ ] **Step 7: 提交下游改动**

```bash
cd "C:\Users\xingy\Desktop\开发\SpecModule"
git add pyproject.toml module_harness/tests/benchmarks/bench_storage_compare.py docs/guides/embedding.md
git commit -m "chore: 升级 tickflow-py 0.4.0（fast mode 内存窗口化）；同步 benchmark 与嵌入指南"
```

---

## 自审记录

- **Spec coverage:** 设计 D1（NullBackend 无状态）→ Task 4；D2（显式 RuntimeError）→ Task 4；D3（手动 snapshot/restore 保留）→ Task 6 Step 3；D4（测试迁移）→ Tasks 1-3；D5（0.4.0）→ Task 5；D6（下游）→ Task 7；文档/验证/发布均有对应任务。
- **Placeholder scan:** 无 TBD/TODO；所有代码步骤给出完整替换内容。
- **Type consistency:** `SqliteBackend(tmp_path / ...)`、`RuntimeError("... persistent backend ...")`、`NullBackend` 方法签名与 `Backend` Protocol 一致。
- **已知基线失败:** `tests/test_bind_validation.py::test_w1_stacklevel_points_at_caller` 在改动前即失败，不属于本计划范围；全量测试预期为 `291 passed, 1 failed`。

## 执行后记（2026-12-05）

- 实施按计划完成，分支 `feat/null-backend-noop`，未推送。
- Task 4 执行中发现并处理了两处计划外事项：
  - `tests/test_storage_window.py::test_pending_queue_batches_per_tick_and_flushes` 直接断言 NullBackend 保留 flushed firings，已迁移到 `SqliteBackend(tmp_path)`，保留全部批处理断言。
  - 代码质量审查要求：`RunState(persistent=True, backend=NullBackend())` 显式抛 `ValueError`（新增测试）；NullBackend 文档注明内存有界需 `keep_records=False`。
- 因此最终收集 293 个测试：`292 passed, 1 failed`，唯一失败为改动前即存在的环境性失败（stale `__pycache__` 使 `test_bind_validation.py::test_w1_stacklevel_points_at_caller` 报告旧 `Graph` 路径）。
- Task 6 Step 3 脚本已修正：A 节点改用 `passthru`，`incr` 只用于 B（原脚本在 A 上读 `v.A` 没有合法生产者）。
- 验证结果：500 次 × 100KB fast mode 峰值 0.38MB（改动前约 50MB），耗时 0.027s。