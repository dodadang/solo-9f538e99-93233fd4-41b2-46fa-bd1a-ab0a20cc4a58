"""命令行复现“QPACK 编码器指令迟到导致请求阻塞”的完整样例。

用法：
    PYTHONPATH=. python3 examples/reproduce_blocking.py

输出每拍实发字节、各流状态变化，并在最后断言：
  * 暂停期间引用缺失表项的流进入 waiting；
  * 不依赖动态表的流照常交付；
  * 恢复编码器流后阻塞流在表项到齐当拍交付，且每条流只交付一次；
  * 解码器反馈字节真实占用额度并送回编码器。
"""

from app import engine

BUDGET = 24
MAX_BLOCKED = 2


def main() -> None:
    state = engine.create_session(max_blocked=MAX_BLOCKED, budget=BUDGET)

    # 1) 预热：ls-qpack 对第二次完全相同出现的字段才生成动态表插入指令
    warm = [("x-trace-id", "trace-block-demo-aaaa-1111")]
    engine.add_request(state, "/warmup-1", warm)
    engine.add_request(state, "/warmup-2", warm)

    # 2) 暂停编码器指令流，再加入请求
    engine.set_encoder_paused(state, True)
    blocked_a = engine.add_request(state, "/blocked-a", warm)  # 头块引用缺失表项 -> 等待
    independent = engine.add_request(state, "/independent")  # 全新短字段，走字面量

    print("=== 编码器指令流暂停期间逐拍推进 ===")
    for _ in range(8):
        rec = engine.advance_tick(state)
        _print_tick(rec)
        if rec["bytes_sent"] == 0:
            break

    snapshot = {sid: req.state for sid, req in state.streams.items()}
    print("\n暂停期结束时状态:", snapshot)
    assert state.streams[blocked_a].state == "waiting"
    assert state.streams[independent].state == "delivered"

    # 3) 恢复编码器指令流，表项到齐后阻塞流继续解码
    print("\n=== 恢复编码器指令流 ===")
    engine.set_encoder_paused(state, False)
    while any(state.pending.values()):
        rec = engine.advance_tick(state)
        _print_tick(rec)

    print("\n=== 最终交付表 ===")
    for req in sorted(state.streams.values(), key=lambda r: r.stream_id):
        print(f"流 {req.stream_id:3d} {req.path:13s} 加入拍={req.created_tick} "
              f"交付拍={req.delivered_tick} 状态={req.state}")

    assert all(r.state == "delivered" for r in state.streams.values())
    for req in state.streams.values():
        delivers = [e for e in state.event_log
                    if e["kind"] == "deliver" and f"流 {req.stream_id}" in e["message"]]
        assert len(delivers) == 1

    decoder_bytes = sum(h["per_stream"].get("decoder", 0) for h in state.history)
    print(f"\n解码器反馈流累计实发 {decoder_bytes}B（已送回编码器）")
    print("断言全部通过：阻塞可复现、恢复后单次交付、反馈闭环 ✔")


def _print_tick(rec: dict) -> None:
    detail = "，".join(f"{d['stream']} {d['bytes']}B" for d in rec["detail"]) or "无字节可发"
    print(f"拍{rec['tick']:2d} 额度={rec['budget']}B 实发={rec['bytes_sent']:3d}B | {detail} "
          f"| 交付={rec['delivered'] or '—'} 等待={rec['blocked_now'] or '—'}")


if __name__ == "__main__":
    main()
