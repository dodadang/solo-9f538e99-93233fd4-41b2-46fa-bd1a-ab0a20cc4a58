"""限额试算（admission control）自测。

直接运行：PYTHONPATH=. python3 tests/test_trial.py

覆盖：
  1. 影子编码器重放与真实编码器逐字节一致（含反馈闭环）；
  2. 超限拒收：不占流号、不留痕迹，后续请求编码与未试算时完全相同；
  3. 限额通过：真实入队、入队拍与耗时记录、流上来源标记；
  4. 一次只允许一条试算在途；
  5. 等待期间可推进拍、可加入不限额请求；
  6. 试算中别的请求先入队 -> 过期 -> 按新流号/新状态重算后通过；
  7. 试算中反馈送达编码器 -> 纪元推进 -> 重算；
  8. 取消试算不影响会话；
  9. 头块 + 编码器指令合并计入额度的口径核对。
"""

import time

from app import engine, trial


WARM = [("x-trace-id", "trace-trial-demo-aaaa-1111")]


def _wait(t: trial.TrialState, timeout: float = 5.0) -> None:
    if not t.done_event.wait(timeout):
        raise AssertionError(f"试算 #{t.trial_id} 等待超时")


def test_shadow_replay_matches_real_encoder_with_feedback():
    state = engine.create_session(max_blocked=4, budget=64)
    engine.add_request(state, "/w1", WARM)
    engine.add_request(state, "/w2", WARM)
    # 推进若干拍，让解码器反馈真实送达编码器（feedback 会改变后续编码）
    for _ in range(6):
        engine.advance_tick(state)

    _, raw = engine.build_raw_headers("/cand", WARM)
    instr, hb = trial.evaluate_trial(list(state.encoder_ops),
                                     state.next_stream_id, raw)
    real_instr, real_hb = state.encoder.encode(state.next_stream_id, raw)
    assert (instr, hb) == (real_instr, real_hb), "含反馈的重放必须与真实编码逐字节一致"
    # 纯函数试算不能改动真实会话
    assert state.next_stream_id == 8
    assert len(state.streams) == 2
    print("OK 影子重放：含 settings/encode/feed_decoder 的重放与真实编码逐字节一致")


def test_rejected_trial_is_invisible_to_later_encoding():
    # 基线会话：不试算，直接连续入队两条请求，留下编码产物作对照
    base = engine.create_session(max_blocked=2, budget=64)
    base_a = base.streams[engine.add_request(base, "/a", WARM)]
    base_b = base.streams[engine.add_request(base, "/b", WARM)]

    # 试算会话：同样先入队 /a，然后提交一条必然超限的试算
    state = engine.create_session(max_blocked=2, budget=64)
    a_sid = engine.add_request(state, "/a", WARM)
    assert state.streams[a_sid].header_block == base_a.header_block

    t = trial.submit_trial(state, "/too-big", byte_limit=1, extra_headers=WARM, delay=0)
    _wait(t)
    assert t.status == "rejected"
    assert t.need_bytes is not None and t.need_bytes > 1
    # 拒收不占流号、不留请求流
    assert state.next_stream_id == 4, f"拒收后流号应保持 4，实际 {state.next_stream_id}"
    assert set(state.streams) == {a_sid}
    # 操作流水里不得出现候选请求的 encode（影子编码器的动作不记录）
    assert all(not (op.kind == "encode" and op.stream_id == 4) for op in state.encoder_ops)

    # 后续请求的编码结果必须与没试过这条请求时完全相同
    b_sid = engine.add_request(state, "/b", WARM)
    assert state.streams[b_sid].header_block == base_b.header_block
    assert state.streams[b_sid].encoder_bytes == base_b.encoder_bytes
    print(f"OK 超限拒收：实需 {t.need_bytes}B > 1B，不占流号，后续编码与基线逐字节一致")


def test_accepted_trial_enqueues_with_tick_and_timing():
    state = engine.create_session(max_blocked=2, budget=64)
    t = trial.submit_trial(state, "/ok", byte_limit=10_000, extra_headers=WARM, delay=0)
    _wait(t)
    assert t.status == "accepted"
    assert t.stream_id == 0
    assert t.enqueued_tick == 0
    assert t.elapsed_ms is not None and t.elapsed_ms >= 0
    req = state.streams[t.stream_id]
    # 口径：头块 + 本次新增编码器指令一并计入
    assert t.need_bytes == len(req.header_block) + len(req.encoder_bytes)
    assert t.header_block_len == len(req.header_block)
    assert t.encoder_instr_len == len(req.encoder_bytes)
    assert req.source == "trial" and req.trial_id == t.trial_id
    # 推进一拍后入队拍语义仍可追溯（入队发生在第 0 拍）
    engine.advance_tick(state)
    assert req.created_tick == 0
    print(f"OK 限额通过：实需 {t.need_bytes}B（头块 {t.header_block_len}B + "
          f"指令 {t.encoder_instr_len}B），流 {t.stream_id} 于第 {t.enqueued_tick} 拍入队，"
          f"耗时 {t.elapsed_ms}ms")


def test_only_one_pending_trial_at_a_time():
    state = engine.create_session(max_blocked=2, budget=64)
    t1 = trial.submit_trial(state, "/one", byte_limit=100, delay=0.3)
    try:
        trial.submit_trial(state, "/two", byte_limit=100, delay=0)
    except trial.TrialError:
        pass
    else:
        raise AssertionError("在途试算未结束时再次提交应被拒绝")
    _wait(t1)
    # 前一条出结果后可以再提交
    t2 = trial.submit_trial(state, "/two", byte_limit=100, delay=0)
    _wait(t2)
    assert t2.status == "accepted"
    print("OK 一次一条：在途时拒绝新提交，出结果后可继续提交")


def test_ticks_and_unlimited_requests_progress_while_trial_pending():
    state = engine.create_session(max_blocked=2, budget=16)
    t = trial.submit_trial(state, "/pending", byte_limit=10_000, delay=0.6)
    # 等待期间推进拍、加入不限额请求，都必须立即生效
    tick_before = state.tick
    engine.advance_tick(state)
    assert state.tick == tick_before + 1
    sid = engine.add_request(state, "/unlimited")
    assert state.streams[sid].source == "manual"
    _wait(t)
    # 试算基于被推进后的状态重算/通过，且拿到的是当前可用流号
    assert t.status == "accepted"
    assert t.stream_id == sid + 4
    assert len(t.attempts) >= 1 and t.attempts[-1].stale is False
    print(f"OK 等待可推进：试算在途时推进了拍并加入流 {sid}，试算最终在流 {t.stream_id} 入队")


def test_stale_trial_recalculated_when_other_request_jumps_queue():
    state = engine.create_session(max_blocked=2, budget=64)
    # 先热表，让候选请求大概率产生动态表指令
    engine.add_request(state, "/warm", WARM)

    def jump_queue(_state, attempt_no):
        # 第 1 回合快照后立刻插入一条不限额请求，抢掉预期流号并推进纪元
        if attempt_no == 1:
            engine.add_request(_state, "/jumper", WARM)

    t = trial.submit_trial(state, "/cand", byte_limit=10_000,
                           extra_headers=WARM, delay=0, pre_eval=jump_queue)
    _wait(t)
    assert t.status == "accepted"
    stale = [a for a in t.attempts if a.stale]
    assert stale, "应当记录至少一次过期回合"
    # 抢队请求占用流号 4，候选请求重算后应拿到流号 8
    assert 4 in state.streams and state.streams[4].path == "/jumper"
    assert t.stream_id == 8, "通过时必须使用重算时的新可用流号"
    # 最终回合的预期流号必须等于实际入队流号
    assert t.attempts[-1].expected_stream_id == t.stream_id
    print(f"OK 抢队重算：第 {stale[0].attempt} 回合过期（{stale[0].stale_reason}），"
          f"重算后流 {t.stream_id} 入队，共 {len(t.attempts)} 回合")


def test_stale_trial_recalculated_when_feedback_arrives():
    state = engine.create_session(max_blocked=4, budget=4)
    for i in range(4):
        engine.add_request(state, f"/w{i}", WARM)

    feedback_seen = {"done": False}

    def deliver_feedback(_state, attempt_no):
        # 第 1 回合快照后、影子编码前，推进到至少一条解码器反馈送达编码器
        if attempt_no != 1 or feedback_seen["done"]:
            return
        base_epoch = _state.encoder_epoch
        for _ in range(200):
            engine.advance_tick(_state)
            if _state.encoder_epoch > base_epoch:
                feedback_seen["done"] = True
                return

    t = trial.submit_trial(state, "/cand", byte_limit=10_000,
                           extra_headers=WARM, delay=0, pre_eval=deliver_feedback)
    _wait(t)
    assert feedback_seen["done"], "钩子内应当成功制造反馈送达"
    assert t.status == "accepted"
    assert any(a.stale for a in t.attempts), "反馈到达应使在途试算过期并重算"
    assert t.stream_id == state.next_stream_id - 4
    print(f"OK 反馈重算：反馈送达使纪元推进，试算重算 {len(t.attempts)} 回合后通过")


def test_cancel_pending_trial_leaves_no_trace():
    state = engine.create_session(max_blocked=2, budget=64)
    t = trial.submit_trial(state, "/cancel-me", byte_limit=100, delay=0.5)
    trial.cancel_trial(state)
    assert t.status == "cancelled"
    streams_before = set(state.streams)
    sid_before = state.next_stream_id
    time.sleep(0.7)  # 等工作线程自己观察到取消
    assert set(state.streams) == streams_before
    assert state.next_stream_id == sid_before
    print("OK 取消试算：工作线程安静退出，不新增流、不占流号")


def test_byte_limit_accounts_for_header_block_and_instructions():
    """边界口径：上限恰好等于实需字节时通过，少 1 字节拒收。"""
    state = engine.create_session(max_blocked=2, budget=64)
    engine.add_request(state, "/warm", WARM)
    # 先试一次拿到实需字节（用独立影子，不留痕）
    _, raw = engine.build_raw_headers("/edge", WARM)
    instr, hb = trial.evaluate_trial(list(state.encoder_ops),
                                     state.next_stream_id, raw)
    need = len(instr) + len(hb)

    t_ok = trial.submit_trial(state, "/edge", byte_limit=need,
                              extra_headers=WARM, delay=0)
    _wait(t_ok)
    assert t_ok.status == "accepted" and t_ok.need_bytes == need

    # 第一次入队改变了动态表，重新影子试算求取当前状态下的实需字节
    _, raw2 = engine.build_raw_headers("/edge2", WARM)
    instr2, hb2 = trial.evaluate_trial(list(state.encoder_ops),
                                       state.next_stream_id, raw2)
    need2 = len(instr2) + len(hb2)
    t_no = trial.submit_trial(state, "/edge2", byte_limit=need2 - 1,
                              extra_headers=WARM, delay=0)
    _wait(t_no)
    assert t_no.status == "rejected" and t_no.need_bytes == need2
    print(f"OK 额度口径：实需 {need}B 卡线通过；状态变化后实需 {need2}B，"
          f"上限 {need2 - 1}B 拒收")


def test_invalid_limit_rejected():
    state = engine.create_session(max_blocked=2, budget=64)
    for bad in (0, -3):
        try:
            trial.submit_trial(state, "/x", byte_limit=bad, delay=0)
        except trial.TrialError:
            continue
        raise AssertionError(f"byte_limit={bad} 应被拒绝")
    print("OK 非法上限被拒绝")


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_")]
    for t in tests:
        t()
    print(f"\n全部 {len(tests)} 项试算自测通过 ✔")
