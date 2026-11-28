# Propagated Deadline Budget

服务入口创建基于单调时钟的绝对截止时间；嵌套调用可以进一步缩短预算，但不能通过指定较长超时扩大父请求的时限。ContextVar 让同一异步上下文中的下游适配器读取当前预算。timeout_for_call(configured_max) 返回调用方本地上限与剩余请求时间的较小值；预算耗尽在调用开始前抛出 DeadlineExceeded。scope 退出恢复父上下文，异常退出也不泄漏状态。

它提供截止时间计算与传播，不会自动中断同步工作、取消子任务或配置 socket；调用适配器必须把返回秒数应用到真实 I/O，并检查异步任务上下文传播。绝对时刻只在同一单调时钟进程内有效，不可跨机器传输。Python 3.9+，仅标准库。测试和演示注入确定时钟。运行：python3 -m unittest discover -s tests -v；python3 demo.py。
