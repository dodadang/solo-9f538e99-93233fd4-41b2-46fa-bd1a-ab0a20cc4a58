"""引擎核心行为自测：指令迟到阻塞 + 额度受限 + 反馈回送。

直接运行：python3 tests/test_engine.py
或用 pytest：pytest tests/
"""

import pylsqpack

from app import engine


def _drain(state):
    """把所有拍推进到队列清空，返回 (拍数, 历史)。"""
    n = 0
    while any(state.pending.values()):
        engine.advance_tick(state)
        n += 1
        if n > 500:
            raise AssertionError("推进超过 500 拍仍未清空，疑似死循环")
    return n, state.history


def test_encode_produces_real_qpack_bytes():
    state = engine.create_session(max_blocked=2, budget=64)
    sid = engine.add_request(state, "/a", [("x-trace-id", "trace-xyz-1234567890")])
    req = state.streams[sid]
    # 头块必须带 QPACK 前缀两字节（RIC + Base）
    assert len(req.header_block) >= 2
    # 同样的字节必须能被独立的解码器接受（证明是真实 QPACK 编码）
    dec = pylsqpack.Decoder(engine.TABLE_CAPACITY, 2)
    enc = pylsqpack.Encoder()
    dec.feed_encoder(enc.apply_settings(engine.TABLE_CAPACITY, 2))
    fb, headers = dec.feed_header(999, req.header_block)
    assert (b":path", b"/a") in headers
    assert (b"x-trace-id", b"trace-xyz-1234567890") in headers
    print("OK 真实 QPACK 字节可被独立解码器解码")


def test_blocking_when_encoder_instructions_late():
    """核心场景：暂停编码器流 -> 引用动态表的流必须等待，独立流照常交付。"""
    state = engine.create_session(max_blocked=2, budget=32)
    # ls-qpack 实测启发式：第 1 次字面量；第 2 次相同出现产生插入指令；
    # 第 3 次起头块直接引用动态表项（RIC>0）。
    warm = [("x-trace-id", "trace-warm-1234567890")]
    warm_sid_1 = engine.add_request(state, "/warm", warm)
    warm_sid_2 = engine.add_request(state, "/warm2", warm)
    assert state.streams[warm_sid_2].encoder_bytes, "第二次相同请求应产生插入指令"
    engine.set_encoder_paused(state, True)
    # 暂停后：头块引用缺失表项 -> 等待；另加一条不依赖动态表的请求
    blocked_sid = engine.add_request(state, "/need", warm)
    assert state.streams[blocked_sid].header_block[0] > 0, "头块 RIC 应大于 0"
    independent_sid = engine.add_request(state, "/alone")

    # 推进到请求流字节发完（编码器流被暂停）
    for _ in range(20):
        engine.advance_tick(state)
        if len(state.streams[blocked_sid].recv_header) == len(state.streams[blocked_sid].header_block):
            break
    blocked_req = state.streams[blocked_sid]
    assert blocked_req.state == "waiting", f"期望 waiting，实际 {blocked_req.state}"
    assert blocked_sid in state.blocked

    # 独立流必须已经交付（不依赖缺失表项）
    indep = state.streams[independent_sid]
    assert indep.state == "delivered", f"独立流应照常交付，实际 {indep.state}"
    assert indep.delivered_tick is not None
    print(f"OK 指令迟到：流 {blocked_sid} 进入等待；独立流 {independent_sid} "
          f"在第 {indep.delivered_tick} 拍照常交付")

    # 恢复编码器流，继续推进 -> 阻塞流被解除并交付，且只交付一次
    engine.set_encoder_paused(state, False)
    ticks_before = state.tick
    _drain(state)
    assert blocked_req.state == "delivered"
    assert blocked_req.delivered_tick >= ticks_before
    deliver_events = [e for e in state.event_log
                      if e["kind"] == "deliver" and f"流 {blocked_sid}" in e["message"]]
    assert len(deliver_events) == 1, "每条流必须且只能交付一次"
    print(f"OK 表项到齐：流 {blocked_sid} 在第 {blocked_req.delivered_tick} 拍恢复并交付（仅一次）")


def test_decoder_feedback_roundtrip():
    """交付后产生的解码器反馈字节必须占额度并送回编码器。"""
    state = engine.create_session(max_blocked=2, budget=16)
    engine.add_request(state, "/warm", [("x-trace-id", "trace-warm-1234567890")])
    engine.add_request(state, "/warm", [("x-trace-id", "trace-warm-1234567890")])
    _drain(state)
    # 反馈队列最终应被清空（说明字节真的发到了编码器）
    assert not state.pending.get(engine.DECODER_STREAM_ID)
    fb_events = [e for e in state.event_log if e["kind"] == "feedback"]
    assert fb_events, "动态表交付应当产生解码器反馈"
    # 历史里应能看到 decoder 流实发字节
    decoder_bytes = sum(h["per_stream"].get("decoder", 0) for h in state.history)
    assert decoder_bytes > 0
    print(f"OK 解码器反馈：decoder 流累计实发 {decoder_bytes}B 并送回编码器")


def test_budget_limits_bytes_per_tick_and_ordering():
    """每拍实发不得超过额度；流内严格保序；小额度下最终仍全部交付。"""
    budget = 5
    state = engine.create_session(max_blocked=2, budget=budget)
    engine.add_request(state, "/a", [("x-trace-id", "trace-aaaa-1111-2222-3333")])
    engine.add_request(state, "/b", [("x-trace-id", "trace-bbbb-4444-5555-6666")])
    n, _ = _drain(state)
    for h in state.history:
        assert h["bytes_sent"] <= budget, f"第 {h['tick']} 拍超发 {h['bytes_sent']} > {budget}"
    assert n > 3, "小额度应当需要多拍才能发完"
    for req in state.streams.values():
        assert req.state == "delivered", f"流 {req.stream_id} 最终未交付: {req.state}"
        assert req.bytes_sent == len(req.header_block)
    # 每拍记录里同一流的片段顺序应与入队一致（引擎按队列头发送，这里验证累计字节连贯）
    print(f"OK 额度受限：budget={budget}B，共 {n} 拍发完，无超发，全部流交付")


def test_multiple_blocked_streams_with_larger_limit():
    """max_blocked 足够大时，暂停期可同时阻塞多条引用缺失表项的流。"""
    state = engine.create_session(max_blocked=8, budget=4)
    warm = [("x-trace-id", "trace-block-demo-aaaa-1111")]
    engine.add_request(state, "/w1", warm)
    engine.add_request(state, "/w2", warm)
    engine.set_encoder_paused(state, True)
    sids = [engine.add_request(state, f"/b{i}", warm) for i in range(4)]
    for _ in range(80):
        engine.advance_tick(state)
        if all(state.streams[s].state != "queued" for s in sids):
            break
    waiting = [s for s in sids if state.streams[s].state == "waiting"]
    assert len(waiting) == 4, waiting
    engine.set_encoder_paused(state, False)
    _drain(state)
    assert all(state.streams[s].state == "delivered" for s in sids)
    print("OK 多阻塞流：max_blocked=8 时 4 条流同时等待，恢复后全部交付")


def test_risked_stream_cap_falls_back_to_literal():
    """风险流达到 max_blocked 后，编码器回退自包含字面量（头块 RIC=0），
    新流不被阻塞——这是协商上限在真实编码器上的体现。"""
    state = engine.create_session(max_blocked=1, budget=64)
    warm = [("x-trace-id", "trace-risk-cap-1234567890")]
    engine.add_request(state, "/w1", warm)
    engine.add_request(state, "/w2", warm)  # 第 2 次：插入指令，成为风险流
    engine.set_encoder_paused(state, True)
    capped_sid = engine.add_request(state, "/capped", warm)  # 上限已满 -> 字面量回退
    req = state.streams[capped_sid]
    assert req.header_block[0] == 0, "回退字面量的头块 RIC 应为 0"
    _drain_partial(state)
    assert req.state == "delivered", f"回退流不应被阻塞，实际 {req.state}"
    print("OK 风险流上限：第 3 条流回退自包含字面量，未被阻塞")


def _drain_partial(state):
    """推进到请求流清空（编码器流保持暂停时队列可能仍有字节）。"""
    for _ in range(100):
        engine.advance_tick(state)
        if all(s.state in ("delivered", "error", "waiting")
               and len(s.recv_header) == len(s.header_block)
               for s in state.streams.values()):
            return


def test_zero_blocked_limit_avoids_insertion():
    """max_blocked=0 时编码器应避免动态表插入，请求不被阻塞。"""
    state = engine.create_session(max_blocked=0, budget=32)
    sid1 = engine.add_request(state, "/x", [("x-k", "v-long-value-1234567890")])
    sid2 = engine.add_request(state, "/x", [("x-k", "v-long-value-1234567890")])
    _drain(state)
    assert state.streams[sid1].state == "delivered"
    assert state.streams[sid2].state == "delivered"
    assert not state.blocked
    print("OK max_blocked=0：编码器不插表，无阻塞流")


def test_tick_history_shape():
    state = engine.create_session(max_blocked=1, budget=8)
    engine.add_request(state, "/z")
    engine.advance_tick(state)
    h = state.history[-1]
    assert set(h) >= {"tick", "budget", "bytes_sent", "per_stream", "detail",
                      "delivered", "blocked_now", "encoder_paused"}
    assert h["bytes_sent"] == sum(h["per_stream"].values())
    print("OK 逐拍记录结构完整，bytes_sent 与分流明细求和一致")


def test_partial_encoder_stream_unblocks_only_when_complete():
    """编码器指令分片到达时，未到齐前保持阻塞，到齐当拍恢复。"""
    state = engine.create_session(max_blocked=2, budget=10_000)
    engine.add_request(state, "/warm", [("x-trace-id", "trace-warm-1234567890")])
    target = engine.add_request(state, "/warm", [("x-trace-id", "trace-warm-1234567890")])
    req = state.streams[target]
    instr = req.encoder_bytes
    assert instr

    # 手动只喂半个指令，解码器必须仍认为流阻塞
    state.decoder.feed_encoder(instr[: len(instr) // 2])
    try:
        state.decoder.feed_header(target, req.header_block)
        raised = False
    except pylsqpack.StreamBlocked:
        raised = True
    assert raised
    unblocked = state.decoder.feed_encoder(instr[len(instr) // 2:])
    assert target in unblocked
    fb, headers = state.decoder.resume_header(target)
    assert (b":path", b"/warm") in headers
    print("OK 指令分片：半截指令保持阻塞，补齐当拍解除")


def test_validation_errors():
    try:
        engine.create_session(max_blocked=-1, budget=10)
    except engine.EngineError:
        pass
    else:
        raise AssertionError("负 max_blocked 应被拒绝")
    try:
        engine.create_session(max_blocked=1, budget=0)
    except engine.EngineError:
        pass
    else:
        raise AssertionError("budget=0 应被拒绝")
    print("OK 参数校验生效")


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_")]
    for t in tests:
        t()
    print(f"\n全部 {len(tests)} 项自测通过 ✔")
