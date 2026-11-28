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

