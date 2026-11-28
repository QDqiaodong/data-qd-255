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
