# Propagated Deadline Budget

服务入口创建基于单调时钟的绝对截止时间；嵌套调用可以进一步缩短预算，但不能通过指定较长超时扩大父请求的时限。ContextVar 让同一异步上下文中的下游适配器读取当前预算。timeout_for_call(configured_max) 返回调用方本地上限与剩余请求时间的较小值；预算耗尽在调用开始前抛出 DeadlineExceeded。scope 退出恢复父上下文，异常退出也不泄漏状态。

它提供截止时间计算与传播，不会自动中断同步工作、取消子任务或配置 socket；调用适配器必须把返回秒数应用到真实 I/O，并检查异步任务上下文传播。绝对时刻只在同一单调时钟进程内有效，不可跨机器传输。Python 3.9+，仅标准库。测试和演示注入确定时钟。运行：python3 -m unittest discover -s tests -v；python3 demo.py。

## 跨边界 Deadline Envelope（deadline_envelope.py）

单调时钟的绝对时刻只在进程内可比，因此线上载荷只携带**相对剩余预算**，绝不传输、也不恢复发送端的单调绝对时刻；接收方用本进程的单调时钟重新锚定本地 deadline。

**时延证据前提（已选择：传输耗时模式）**。边界适配器能提供可信的本跳传输耗时 `transit_ms`（例如由传输客户端对单次发送测得），接收方按 `接收预算 = budget_ms − transit_ms` 得出保守预算。另一种可行前提——收发双方墙钟的两两偏差有配置给定的上界——本题未实现；两种前提都无法从相对时长本身凭空推得，因此只发送“剩余 700ms”而不附带时延证据是不充分的。

**载荷（v1，可 JSON 编码的普通数据）**：

```json
{"version": 1, "unit": "ms", "budget_ms": 780.0}
```

单位固定为毫秒并在载荷中显式声明；唯一的换算点是 import 时 `÷1000` 变为本地秒，不存在含糊转换。`budget_ms` 必须是 `(0, MAX_BUDGET_MS]` 内的有限数值（`MAX_BUDGET_MS = 3_600_000`，即 1 小时的协议上限）；布尔值不是合法数值。

**预算守恒**：每跳预算只减不增——发送时取当前已收窄的剩余预算（中继导出不会重新使用最初预算），途中扣除 `transit_ms`，接收方建立 scope 时再与父 scope 取较小者。

**API**：

- `export_envelope() -> dict`：导出当前 scope 的剩余预算。无活动 scope 抛 `NoActiveDeadlineError`；当前 scope 已过期抛 `DeadlineExceeded`；剩余超过协议上限抛 `EnvelopeRangeError`。
- `import_envelope(payload, *, transit_ms, clock=...) -> Deadline`：校验载荷与耗时，返回锚定在接收方单调时钟上的本地 `Deadline`；不触碰 ContextVar。
- `deadline_scope_from_envelope(payload, *, transit_ms, clock=...)`：先完成全部校验再进入 `deadline_scope`（与父 scope 取小）。校验失败不污染当前 ContextVar；正常退出与异常退出均恢复父 scope。

**错误（均可区分，均为 `EnvelopeError` 子类）**：

| 错误 | 触发条件 |
| --- | --- |
| `EnvelopeVersionError` | 缺失或未知 `version` |
| `EnvelopeSchemaError` | 载荷非对象、缺字段、单位不符、预算为布尔/非数值/非有限 |
| `EnvelopeRangeError` | 预算 ≤ 0 或超过 `MAX_BUDGET_MS` |
| `EnvelopeTransitError` | 耗时为负、非数值或非有限 |
| `EnvelopeExhaustedError` | 扣除耗时后预算已耗尽（同时是 `DeadlineExceeded`），下游工作在启动前被拒绝 |
| `NoActiveDeadlineError` | 无活动 scope 时导出 |

## 热点配置合并读取（shared_reads.py）

`SharedReads(load, store, *, max_loads, clock=..., wait_until=None)` 把同一配置键的并发读合并到一次在途回源，并把三件事严格分开：**读者自己的超时/取消只退出该读者的等待**（绝不取消别人、绝不停止回源）；**回源容量只在 `load` 回调自身退出时归还**（读者走光或失去交付资格都不会提前释放槽位）；**只有成功 `replace`（`store` 正常返回）才使旧配置失去交付资格**。每个实例服务同一事件循环；`load`/`store` 是调用方提供的异步适配器。

- `read(key) -> bytes`：进入时继承当前 deadline scope（无 scope 也可正常读）。同键且仍可交付当前配置的在途读取被所有同时等待的读者共享；排队、等待共享结果、交付都受进入时的本地截止时间约束。到期抛 `DeadlineExceeded`，显式取消沿用 `asyncio` 语义，二者都只退出自己。已到期的读不会发起回源，只剩过期/取消读者的排队工作也不会再发起。共用 `load` 在**没有请求 deadline 的上下文**里运行，读者取消无法触及它。
- `replace(key, value) -> None`：先 `await store(...)`。正常返回即确认已提交，随后该键旧配置立即失去交付资格——仍在等待的读者和之后到达的读者只能拿到这次或更新的成功发布值，即使旧 `load` 回调还在源站阻塞；迟到的旧快照/旧异常不会在之后的读里复活。`store` 抛出的普通异常表示确定未提交，原样上抛且不改任何状态，原在途读取的交付资格保持有效，失败后的同键读继续合并到同一次回源。写通道独立，读槽占满时发布仍能完成。
- `max_loads` 取值 1–64，是任一时刻实际运行的 `load` 回调数硬上限；`clock` 与建立 scope 的单调时钟同一时间域（默认 `time.monotonic`）；可选异步 `wait_until(when)` 用于测试注入可控时钟，默认无需注入。

### 最小可运行示例

```python
import asyncio
from deadline import DeadlineExceeded, deadline_scope
from shared_reads import SharedReads

async def origin_load(key):          # 可能先取快照、很久之后才返回
    return await fetch_from_origin(key)

async def origin_store(key, value):  # 正常返回=已原样提交；抛异常=确定未提交
    await commit_to_origin(key, value)

async def handler(reads, key):
    try:
        with deadline_scope(0.5):    # 读者自己的 500ms 预算
            return await reads.read(key)
    except DeadlineExceeded:
        return b"<fallback>"         # 只本读者超时；共享回源与其他读者不受影响

async def main():
    reads = SharedReads(origin_load, origin_store, max_loads=8)
    value = await asyncio.gather(handler(reads, "feature.flag"),
                                 handler(reads, "feature.flag"))  # 只回源一次
    await reads.replace("feature.flag", b"on")                    # 独立写通道
    print(await reads.read("feature.flag"))                       # b'on'
```

### 错误处理

| 情形 | 行为 |
| --- | --- |
| 读者到达截止时刻 | 抛 `deadline.DeadlineExceeded`（`TimeoutError` 子类），仅结束该读者等待；回源槽位与其他读者不变 |
| 读者被显式取消 | 抛 `asyncio.CancelledError`，沿用标准取消语义，同样只退出自己 |
| 回源 `load` 抛普通异常 | 仍有资格的等待者都收到同一个源站异常；不缓存失败，下一次 `read` 重新尝试回源 |
| 发布 `store` 抛普通异常 | 异常原样上抛，可与读超时区分；状态不变，旧值与在途读取的交付资格仍有效，后续同键读继续合并 |
| 成功发布后旧 `load` 才返回旧值/异常 | 被代际（generation）丢弃，绝不交付给任何在等或后续的读者 |

## 上游长连接的流水线调用（pipeline_client.py）

`PipelineClient(connect, *, window, clock=..., wait_until=None)` 在**同一条长连接**上按调用到达顺序流水线地写请求：帧为四字节大端长度加正文（正文 0–65536 字节），响应按写入顺序返回且**帧内没有请求 ID**，客户端因此只按写入顺序配对响应。`window`（1–8）是从开始写入到收齐完整响应帧的在途请求上限；某个调用超时**不会**立即释放它在旧连接上占用的这一额度，所以迟到的半帧不会把后续响应错配给别人。实例同时最多打开一条连接（含尚在关闭的），同一方向调用不重叠。`await connect()` 每次返回新通道，通道提供 `await write(frame)`、`await read(limit)`、`await close()`；`read` 返回 `b''` 表示断开。

- `await call(payload, *, replayable) -> bytes`：进入时读取 `current_deadline()`，排队、写入、收响应、断线重放都受**同一个**截止时刻约束（无 scope 亦可正常工作）。到达截止时刻的调用不会开始新的写入，也不会再交付响应。
- `await aclose()`：先停止接受新调用，再关闭当前通道；可重复调用，返回后不再新建通道。关闭后新调用抛 `RuntimeError`。

### 何时可以安全重试，何时必须先核对

`replayable` 表示**调用方允许服务把同一请求执行两次**（例如幂等读、可重复的查询）。据此区分三类失败：

| 异常 | 含义 | 调用方应做什么 |
| --- | --- | --- |
| `DeadlineExceeded` | 进入的截止时刻在任何写入前（或可重放请求重放前）到期，**没有写出去**（或已写出但属可重放且会自行重放） | 换新的预算后**可安全重试** |
| `PipelineDisconnected` | 请求**从未送达**，或可重放请求两次写入均因断开失败 | 从未送达的不可重放命令也**可安全重试**；两次失败的可重放请求未超过“至多执行两次”的前提 |
| `OutcomeUnknown(reason=...)` | **只针对不可重放命令**：它已经在某条连接上开始写入，而该连接在完整响应到达前结束（`reason="disconnect"`）或在写入途中到达截止时刻（`reason="deadline"`） | **不要盲目重试**：命令可能已在上游生效，先按业务键/幂等键**核对实际结果**，再决定 |

断线自动恢复的规则：

- EOF、读/写 I/O 失败、或收到超过 65536 的长度，都结束该连接这一轮的响应流；已经交付的调用保持原结果，旧连接上迟到的字节永远不会进入新连接。
- 仍有效且**尚未开始写**的调用会在新连接重写，**即使是不可重放命令**。
- 已在旧连接开始写入、未拿到完整响应的**不可重放**命令一律抛 `OutcomeUnknown`，不会自动重写。
- 已开始写入的**可重放**请求若仍有效，会在新连接重放，整个调用**至多实际写入两次**（含客户端主动换连接引起的重放）；重放与原排队工作按到达顺序竞争新连接窗口；两次写入仍因断开失败则抛 `PipelineDisconnected`。
- `connect` 抛普通 I/O 异常时，正等待该次连接的有效调用都收到 `PipelineDisconnected`，之后的新调用可另建连接。

### 最小可运行示例

```python
import asyncio
from deadline import DeadlineExceeded, deadline_scope
from pipeline_client import OutcomeUnknown, PipelineClient

async def main():
    # connect() 每次返回一条新通道，需提供 write(frame)/read(limit)/close()。
    client = PipelineClient(connect=my_connect, window=4)
    try:
        with deadline_scope(0.5):                 # 该请求的 500ms 预算
            # 幂等读：允许服务执行两次，断线后客户端会自动重放一次。
            value = await client.call(b"GET key", replayable=True)
    except DeadlineExceeded:
        ...                                        # 没有写出去（或已由客户端自行重放未成），可稍后重试
    try:
        with deadline_scope(0.5):
            # 触发动作的命令：不允许执行两次。
            await client.call(b"POST charge", replayable=False)
    except OutcomeUnknown as exc:
        # exc.reason 为 "disconnect" 或 "deadline"：命令可能已生效。
        await reconcile_charge()                   # 先核对实际结果，切勿直接重发
    finally:
        await client.aclose()                      # 幂等；在所有 call 返回后调用
```

### 错误处理

| 情形 | 行为 |
| --- | --- |
| 排队中到达截止时刻 | 抛 `DeadlineExceeded`，且绝不发起写入 |
| 已写入的可重放请求到达截止时刻 | 抛 `DeadlineExceeded`；不再发起重放 |
| 已开始写入的不可重放命令到达截止时刻 | 抛 `OutcomeUnknown(reason="deadline")`；先核对 |
| 旧连接断开，命令已被写入 | 抛 `OutcomeUnknown(reason="disconnect")`；先核对 |
| 旧连接断开，命令尚未写入 | 在新连接首次写入（不可重放也可），正常完成 |
| 可重放请求两次写入都因断开失败 | 抛 `PipelineDisconnected` |
| `connect` 抛普通 I/O 异常 | 等待中的调用抛 `PipelineDisconnected`；之后的调用另建连接 |
| 调用返回后调用方调用 `aclose()` | 关闭当前通道；重复关闭允许；关闭后新调用抛 `RuntimeError` |


## 指定代的受管执行（managed_execution.py）

`Gateway(path, client)` 把"为执行键 `key` 开通一代"的管理意图按命令 ID 持久化在本地状态文件，再经调用方提供并管理生命周期的 `PipelineClient` 提交；`Source(run, *, before_admission=None)` 是上游入口，把每一代的有效性与实际作业的准入绑定。帧、deadline 与错误契约沿用 `pipeline_client` / `deadline`；请求与响应正文是 JSON（`"v": 1`），作业负载与结果（各 ≤ 4 KiB）以 base64 携带。`key`、`command_id`、`job_id` 为 1–64 字符 ASCII 标识。

**网关**

- `await activate(command_id, key) -> (status, generation)`：首次调用先把 `(command_id, key)` 持久记录，再发出**唯一一次**开通写入；同 ID 同键的并发调用或重开后的重复调用都指向同一意图。同 ID 改键抛 `CommandConflict`（零上游写入）。确认丢失（断线/`OutcomeUnknown`）时意图保持 `pending`，旧尝试绝不重发开通命令——之后只通过查询核对；想表达新意图请换新 `command_id`。
- `await reconcile(command_id) -> (status, generation)`：查询上游按命令 ID 保存的权威结果，只有它能把意图定为 `applied`（携带代）或 `not_applied`；上游暂无记录、传输失败或本地没有可信结论时保持 `pending`，绝不把待核对判成未生效。终态是历史事实，撤销不会把 `applied` 改掉。未知本地 ID 抛 `KeyError`。
- `await execute(command_id, job_id, payload) -> bytes`：只把作业提交到该命令开通的那一代。意图未生效时在任何作业提交前抛 `DependencyUnavailable`（`reason="pending"` 或 `"not_applied"`，零作业帧）；上游确认该代已撤销时抛 `DependencyUnavailable(reason="retired")`；提交后失去结果保留 `OutcomeUnknown`，绝不重发、也绝不因同键开了新代而换代提交。未知 ID 抛 `KeyError`。进入时 `deadline_scope` 的原截止约束整个调用，已到期不会发起新提交。

**上游**

- `await source.handle(body) -> bytes`：处理一条请求正文（开通/查询/作业），可在多条连接上并发调用。命令结果按命令 ID 永久保存供查询；一个键最多有一代处于开放或撤销等待，未完全退出前其它开通命令得到确定的 `not_applied`；同键新代与所有旧代可区分。
- 准入机制：作业先过 `before_admission(key, generation, job_id)` 停点（此时未获任何执行资格，撤销不等它），随后在一个不让出事件循环的区段里检查"仍是开放的当代"并登记在册——`revoke` 的关闭也是同步动作，二者因此线性化：要么登记在先（撤销等它退出），要么看到已关闭（回 `retired`）。`run` 在独立任务里执行，资格只在 `run` 真正退出时归还；响应路径消失（通道断开）不会把作业算作已退出。
- `await source.revoke(key, generation)`：立即停收未获准的工作（`is_open` 随即为 `False`），等已获准作业真正退出才返回，即使网关已断线或放弃等待；只作用于指定代，不影响同键后来的新代。`source.is_open(key, generation)` 同步查询。

### 最小本地调用示例

```python
import asyncio, struct
from deadline import deadline_scope
from pipeline_client import OutcomeUnknown, PipelineClient
from managed_execution import DependencyUnavailable, Gateway, Source

async def run_job(key, generation, job_id, payload):   # 实际作业回调
    return b"done:" + payload

class Loopback:
    """最小本地通道：每条连接按写入顺序返回响应（示例用串行处理）。"""
    def __init__(self, source): self.source = source
    async def connect(self): return _LoopbackChannel(self.source)

class _LoopbackChannel:
    def __init__(self, source):
        self.source = source; self.buf = bytearray(); self.ready = asyncio.Event()
    async def write(self, frame):
        resp = await self.source.handle(frame[4:])      # 经过实际的 handle
        self.buf += struct.pack(">I", len(resp)) + resp
        self.ready.set()
    async def read(self, limit):
        while not self.buf:
            self.ready.clear(); await self.ready.wait()
        out = bytes(self.buf[:limit]); del self.buf[:limit]
        return out
    async def close(self): pass

async def main():
    source = Source(run_job)
    client = PipelineClient(Loopback(source).connect, window=2)
    gateway = Gateway("gateway-state.json", client)     # client 生命周期归调用方

    with deadline_scope(5):
        status, generation = await gateway.activate("open-1", "key-1")
    # ("applied", 1)。若进程在收到确认前退出，用同一 path 重开后：
    #   await gateway.reconcile("open-1")  ->  ("applied", 1)，且不会重发开通命令。

    try:
        with deadline_scope(5):
            result = await gateway.execute("open-1", "job-1", b"payload")
    finally:
        await client.aclose()

asyncio.run(main())
```

### 未知结果怎样核对

- **管理命令**（开通）失去确认：不要重发，也不要改键。用同一 `command_id` 调 `reconcile`——上游按命令 ID 保存权威结果，重开网关后依然关联原命令；`("pending", None)` 表示尚无可信结论（上游没记录或传输失败），可稍后再核对，或换新 `command_id` 表达新意图。
- **依赖作业**提交后失去结果：`execute` 抛出 `OutcomeUnknown`（语义同 `pipeline_client`）。作业可能有副作用，网关绝不重发；请按业务键在上游侧核对实际效果（例如对账/查询业务状态），管理记录只覆盖开通命令、不记录作业结果。

### 旧代失效时调用方看到什么

| 情形 | `execute` 的表现 |
| --- | --- |
| 意图仍待核对 | `DependencyUnavailable(reason="pending")`，任何作业提交之前 |
| 开通确定未生效 | `DependencyUnavailable(reason="not_applied")`，任何作业提交之前 |
| 该代已被撤销（含撤销进行中、旧命令撞上同键新代） | `DependencyUnavailable(reason="retired")`，作业未被接纳 |
| 已提交后断线/到期，结果无法判定 | `OutcomeUnknown`（保留现有语义，不重发） |

调用方看到 `retired` 后，若仍需要该执行键，应换**新的** `command_id` 重新 `activate` 开出新代，再用新命令提交作业；旧命令的作业永远绑定旧代，不会被换代提交。
