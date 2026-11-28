import json

from deadline import DeadlineExceeded, deadline_scope, timeout_for_call
from deadline_envelope import (
    EnvelopeExhaustedError,
    deadline_scope_from_envelope,
    export_envelope,
)


class Clock:
    def __init__(self, now=100.0):
        self.now = now

    def __call__(self):
        return self.now


def local_demo():
    clock = Clock()
    with deadline_scope(8, clock=clock) as request:
        socket_timeout = timeout_for_call(5)
        clock.now += 3
        with deadline_scope(20, clock=clock):
            database_timeout = timeout_for_call(10)
        print(f"请求预算 8s；socket 上限={socket_timeout:g}s；3s 后数据库上限={database_timeout:g}s")
        assert (socket_timeout, database_timeout) == (5, 5)
        clock.now = request.expires_at
        try:
            timeout_for_call(10)
        except DeadlineExceeded:
            print("请求预算耗尽 → 后续调用在启动前拒绝")
        else:
            raise AssertionError("expired request must not start downstream call")


def boundary_demo():
    # 三台“机器”的单调时钟纪元互不相同；线上只传输相对剩余预算。
    ingress, relay, downstream = Clock(1000.0), Clock(3.0), Clock(77.0)

    with deadline_scope(1.0, clock=ingress):  # 入口：1000ms 请求预算
        hop1 = export_envelope()
    wire1 = json.dumps(hop1)  # 线上载荷：可 JSON 编码的普通数据，无单调绝对时刻

    with deadline_scope_from_envelope(json.loads(wire1), transit_ms=220, clock=relay) as relay_dl:
        relay_ms = relay_dl.remaining() * 1000
        with deadline_scope(0.9, clock=relay) as child:  # 900ms 子 scope
            child_ms = child.remaining() * 1000
        relay.now += 0.130  # 中继处理 130ms
        hop2 = export_envelope()  # 导出已收窄的剩余预算
    wire2 = json.dumps(hop2)

    with deadline_scope_from_envelope(json.loads(wire2), transit_ms=170, clock=downstream) as down_dl:
        down_ms = down_dl.remaining() * 1000

    print(f"跨边界：入口 1000ms → 中继 {relay_ms:.0f}ms（900ms 子 scope 收窄为 "
          f"{child_ms:.0f}ms）→ 下游 {down_ms:.0f}ms")
    assert abs(relay_ms - 780) < 1e-6 and abs(child_ms - 780) < 1e-6
    assert abs(hop2["budget_ms"] - 650) < 1e-6 and abs(down_ms - 480) < 1e-6

    downstream_actions = 0
    try:
        with deadline_scope_from_envelope(hop1, transit_ms=1200, clock=Clock(0.0)):
            downstream_actions += 1  # 不应到达：传输耗时已超过预算
    except EnvelopeExhaustedError as exc:
        print(f"反例：首跳耗时 1200ms > 预算 1000ms → {type(exc).__name__}；"
              f"下游动作 {downstream_actions} 次")
    assert downstream_actions == 0


def main():
    local_demo()
    boundary_demo()


if __name__ == "__main__":
    main()
