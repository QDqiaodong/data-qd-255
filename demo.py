from deadline import DeadlineExceeded, deadline_scope, timeout_for_call


class Clock:
    now=100.0
    def __call__(self): return self.now


def main():
    clock=Clock()
    with deadline_scope(8,clock=clock) as request:
        socket_timeout=timeout_for_call(5)
        clock.now += 3
        with deadline_scope(20,clock=clock):
            database_timeout=timeout_for_call(10)
        print(f"请求预算 8s；socket 上限={socket_timeout:g}s；3s 后数据库上限={database_timeout:g}s")
        assert (socket_timeout,database_timeout)==(5,5)
        clock.now=request.expires_at
        try: timeout_for_call(10)
        except DeadlineExceeded: print("请求预算耗尽 → 后续调用在启动前拒绝")
        else: raise AssertionError("expired request must not start downstream call")

if __name__ == "__main__": main()
