"""限额试算（admission control）：给待发请求设字节上限，先算后入队。

业务规则（见 README「限额试算」一节）：

1. 试算对象是一条**尚未入队**的请求，额度只针对它本次新增的字节：
   pylsqpack 真实编码出的请求头块 + 本次新产生的编码器指令，合计不超限才入队。
2. 试算全程**不触碰真实编码器**、不占用流号：pylsqpack 的 Encoder 没有快照/
   回滚接口，因此在工作线程里按 ``SimState.encoder_ops`` 操作流水重放出一个
   影子编码器，再在影子上编码。重放包含 settings/encode/feed_decoder 三类操作，
   实测与真实编码器逐字节一致（反馈会改变后续编码，不能漏放）。
3. 一次只允许一条试算在途；等待期间页面仍可推进拍、加入不限额请求。
4. 试算提交时记录编码纪元（epoch）与当时的下一个流号；出结果时若纪元变化
   （反馈送达编码器，或别的请求先入队）或流号已被占用，说明依据的状态过期，
   必须按最新操作流水重放并重算，直到基于当前状态得出结论。
5. 通过则用**真实编码器**正式编码入队（占当前可用流号），并再次核对实需字节；
   拒收则什么都不留下——后续请求的编码结果与没试过这条请求时完全相同。
"""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field
from typing import Any

import pylsqpack

from . import engine

# 模拟“异步试算”的人工延迟（秒），让等待窗口在页面上可观察；测试可传 0。
DEFAULT_DELAY = 1.0
# 同一条试算允许的最大重算次数（防止极端事件风暴下无限重算）。
MAX_ATTEMPTS = 50


class TrialError(Exception):
    """试算层面的错误（重复提交、参数非法等）。"""


@dataclass
class TrialAttempt:
    """一次试算回合（重算会产生多个回合）。"""

    attempt: int
    epoch: int
    expected_stream_id: int
    header_block_len: int
    encoder_instr_len: int
    need_bytes: int
    byte_limit: int
    stale: bool = False
    stale_reason: str | None = None
    started_at: float = 0.0
    finished_at: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        return {
            "attempt": self.attempt,
            "epoch": self.epoch,
            "expected_stream_id": self.expected_stream_id,
            "header_block_len": self.header_block_len,
            "encoder_instr_len": self.encoder_instr_len,
            "need_bytes": self.need_bytes,
            "byte_limit": self.byte_limit,
            "stale": self.stale,
            "stale_reason": self.stale_reason,
            "elapsed_ms": round((self.finished_at - self.started_at) * 1000, 1)
            if self.finished_at and self.started_at else None,
        }


@dataclass
class TrialState:
    """一条限额试算的完整状态。"""

    trial_id: int
    path: str
    method: str
    extra_headers: list[tuple[str, str]]
    byte_limit: int
    status: str = "pending"  # pending | accepted | rejected | error | cancelled
    # 最终基于当前编码状态算出的真实需求
    need_bytes: int | None = None
    header_block_len: int | None = None
    encoder_instr_len: int | None = None
    header_block_hex: str | None = None
    encoder_instr_hex: str | None = None
    # 通过入队后的结果
    stream_id: int | None = None
    enqueued_tick: int | None = None
    # 拒收/出错原因
    reason: str | None = None
    # 时间账（单调时钟，秒）
    submitted_at: float = 0.0
    completed_at: float | None = None
    attempts: list[TrialAttempt] = field(default_factory=list)
    # 测试钩子：每回合快照后、影子编码前回调（不参与序列化）
    pre_eval: Any = None
    # 工作线程同步
    done_event: threading.Event = field(default_factory=threading.Event)
    worker: threading.Thread | None = field(default=None, repr=False)

    @property
    def elapsed_ms(self) -> float | None:
        if not self.completed_at:
            return None
        return round((self.completed_at - self.submitted_at) * 1000, 1)

    def to_dict(self) -> dict[str, Any]:
        return {
            "trial_id": self.trial_id,
            "path": self.path,
            "method": self.method,
            "extra_headers": self.extra_headers,
            "byte_limit": self.byte_limit,
            "status": self.status,
            "need_bytes": self.need_bytes,
            "header_block_len": self.header_block_len,
            "encoder_instr_len": self.encoder_instr_len,
            "header_block_hex": self.header_block_hex,
            "encoder_instr_hex": self.encoder_instr_hex,
            "stream_id": self.stream_id,
            "enqueued_tick": self.enqueued_tick,
            "reason": self.reason,
            "submitted_at": self.submitted_at,
            "completed_at": self.completed_at,
            "elapsed_ms": self.elapsed_ms,
            "attempts": [a.to_dict() for a in self.attempts],
            "attempt_count": len(self.attempts),
        }


# ---- 纯函数部分：影子编码器重放与试算（不碰 SimState 的可变部分，便于单测）----

def replay_encoder(ops: list[engine.EncoderOp]) -> pylsqpack.Encoder:
    """按操作流水重放出一个与真实编码器状态一致的影子编码器。"""
    shadow = pylsqpack.Encoder()
    for op in ops:
        if op.kind == "settings":
            out = shadow.apply_settings(op.capacity, op.max_blocked)
            if op.data is not None and out != op.data:  # pragma: no cover - 防御性
                raise TrialError("影子编码器 SETTINGS 重放与历史字节不一致")
        elif op.kind == "encode":
            shadow.encode(op.stream_id, op.headers)
        elif op.kind == "decoder_feed":
            shadow.feed_decoder(op.data)
        else:  # pragma: no cover - 防御性
            raise TrialError(f"未知编码器操作类型: {op.kind}")
    return shadow


def evaluate_trial(
    ops: list[engine.EncoderOp],
    expected_stream_id: int,
    raw_headers: list[tuple[bytes, bytes]],
) -> tuple[bytes, bytes]:
    """在影子编码器上对候选请求做一次真实编码，返回 (编码器指令, 头块)。"""
    shadow = replay_encoder(ops)
    try:
        encoder_bytes, header_block = shadow.encode(expected_stream_id, raw_headers)
    except Exception as exc:  # pragma: no cover - pylsqpack 内部错误兜底
        raise TrialError(f"影子编码器失败: {exc}") from exc
    return encoder_bytes, header_block


# ---- 带状态的试算生命周期 ----

def submit_trial(
    state: engine.SimState,
    path: str,
    byte_limit: int,
    extra_headers: list[tuple[str, str]] | None = None,
    method: str = "GET",
    delay: float = DEFAULT_DELAY,
    pre_eval=None,
) -> TrialState:
    """提交一条限额试算并启动后台工作线程；同一时刻只允许一条在途。

    pre_eval: 可选回调，工作线程每个回合在锁内完成状态快照后、开始影子编码前
    调用（签名 pre_eval(state, attempt_no)），主要用于测试中确定性制造
    “试算进行中反馈到达 / 别的请求入队”的竞序；生产路径不传。
    """
    with state.lock:
        active = state.trial
        if active is not None and active.status == "pending":
            raise TrialError(
                f"试算 #{active.trial_id} 仍在进行中，请等待其出结果或取消后再提交"
            )
        if not isinstance(byte_limit, int) or byte_limit <= 0:
            raise TrialError("byte_limit 必须是正整数")
        # 复用引擎的头字段校验（非法 path/method/头名值会抛 EngineError）
        engine.build_raw_headers(path, extra_headers or [], method)

        trial_id = state.next_trial_id
        state.next_trial_id += 1
        trial = TrialState(
            trial_id=trial_id,
            path=path,
            method=method,
            extra_headers=list(extra_headers or []),
            byte_limit=byte_limit,
            submitted_at=time.monotonic(),
            pre_eval=pre_eval,
        )
        state.trial = trial
        state.log_event(
            "trial",
            f"试算 #{trial_id} 已提交：{method} {path}，字节上限 {byte_limit}B"
            "（后台异步试算，期间可继续推进或加入不限额请求）",
        )

    worker = threading.Thread(
        target=_run_trial,
        args=(state, trial, delay),
        name=f"qpack-trial-{trial_id}",
        daemon=True,
    )
    trial.worker = worker
    worker.start()
    return trial


def _run_trial(state: engine.SimState, trial: TrialState, delay: float) -> None:
    """工作线程主流程：试算 -> 过期检测 -> 重算 -> 通过入队/拒收。"""
    try:
        for attempt_no in range(1, MAX_ATTEMPTS + 1):
            with state.lock:
                if state.trial is not trial or trial.status != "pending":
                    # 会话被重置或试算被取消：安静退出，不再触碰任何状态。
                    return

                # 快照本次回合依据的编码状态
                epoch = state.encoder_epoch
                expected_stream_id = state.next_stream_id
                ops_snapshot = list(state.encoder_ops)
                _, raw_headers = engine.build_raw_headers(
                    trial.path, trial.extra_headers, trial.method
                )
                started = time.monotonic()
                # 测试钩子：在持有锁、完成快照后制造外部事件（反馈/抢队）
                if trial.pre_eval is not None:
                    trial.pre_eval(state, attempt_no)

            # 模拟异步“编码计算”的耗时，放在快照之后：这段窗口里反馈送达或
            # 别的请求入队都会让本回合快照过期，出锁核对时触发重算。
            if delay > 0:
                time.sleep(delay)

            # 重放与编码在锁外执行（CPU 操作，避免长时间挡住推进/入队请求）
            encoder_bytes, header_block = evaluate_trial(
                ops_snapshot, expected_stream_id, raw_headers
            )
            finished = time.monotonic()
            need = len(header_block) + len(encoder_bytes)

            with state.lock:
                if state.trial is not trial or trial.status != "pending":
                    return

                attempt = TrialAttempt(
                    attempt=attempt_no,
                    epoch=epoch,
                    expected_stream_id=expected_stream_id,
                    header_block_len=len(header_block),
                    encoder_instr_len=len(encoder_bytes),
                    need_bytes=need,
                    byte_limit=trial.byte_limit,
                    started_at=started,
                    finished_at=finished,
                )

                # 过期判定：编码纪元推进（反馈送达/别的请求入队）或流号已被占用
                stale_reason = None
                if state.encoder_epoch != epoch:
                    stale_reason = (
                        f"编码纪元已变化（{epoch} → {state.encoder_epoch}）："
                        "有反馈送达编码器或别的请求先入队"
                    )
                elif state.next_stream_id != expected_stream_id:
                    stale_reason = (
                        f"预期流号 {expected_stream_id} 已被占用"
                        f"（当前下一流号 {state.next_stream_id}）"
                    )

                if stale_reason is not None:
                    attempt.stale = True
                    attempt.stale_reason = stale_reason
                    trial.attempts.append(attempt)
                    state.log_event(
                        "trial",
                        f"试算 #{trial.trial_id} 第 {attempt_no} 回合过期：{stale_reason}，"
                        "将按最新编码状态和可用流号重新核算",
                    )
                    continue

                # 基于当前状态的有效结果，落定
                trial.attempts.append(attempt)
                trial.need_bytes = need
                trial.header_block_len = len(header_block)
                trial.encoder_instr_len = len(encoder_bytes)
                trial.header_block_hex = header_block.hex()
                trial.encoder_instr_hex = encoder_bytes.hex()
                trial.completed_at = time.monotonic()

                if need > trial.byte_limit:
                    trial.status = "rejected"
                    trial.reason = (
                        f"实需 {need}B（头块 {len(header_block)}B + 编码器指令 "
                        f"{len(encoder_bytes)}B）超过上限 {trial.byte_limit}B"
                    )
                    state.log_event(
                        "trial",
                        f"试算 #{trial.trial_id} 拒收：{trial.reason}；不占流号、"
                        "不留编码痕迹，后续请求编码结果与未试算时一致",
                    )
                    trial.done_event.set()
                    return

                # 通过：用真实编码器正式编码入队（这一步才真正占用流号）
                sid = engine.add_request(
                    state,
                    trial.path,
                    trial.extra_headers,
                    method=trial.method,
                    source="trial",
                )
                req = state.streams[sid]
                real_need = len(req.header_block) + len(req.encoder_bytes)
                if real_need != need:  # pragma: no cover - 重放一致性兜底
                    state.log_event(
                        "trial",
                        f"试算 #{trial.trial_id} 警告：试算实需 {need}B 与真实编码 "
                        f"{real_need}B 不一致，以真实编码为准",
                    )
                    trial.need_bytes = real_need
                    trial.header_block_len = len(req.header_block)
                    trial.encoder_instr_len = len(req.encoder_bytes)
                req.trial_id = trial.trial_id
                req.trial_need_bytes = trial.need_bytes
                trial.status = "accepted"
                trial.stream_id = sid
                trial.enqueued_tick = state.tick
                state.log_event(
                    "trial",
                    f"试算 #{trial.trial_id} 通过：实需 {trial.need_bytes}B ≤ "
                    f"上限 {trial.byte_limit}B，流 {sid} 于第 {state.tick} 拍入队；"
                    f"提交到出结果耗时 {trial.elapsed_ms}ms",
                )
                trial.done_event.set()
                return

        # 重算次数耗尽
        with state.lock:
            if state.trial is trial and trial.status == "pending":
                trial.status = "error"
                trial.reason = f"连续 {MAX_ATTEMPTS} 回合均过期，放弃试算"
                trial.completed_at = time.monotonic()
                state.log_event("trial", f"试算 #{trial.trial_id} 异常终止：{trial.reason}")
                trial.done_event.set()
    except Exception as exc:  # pragma: no cover - 工作线程兜底
        with state.lock:
            if state.trial is trial and trial.status == "pending":
                trial.status = "error"
                trial.reason = str(exc)
                trial.completed_at = time.monotonic()
                state.log_event("trial", f"试算 #{trial.trial_id} 出错：{exc}")
                trial.done_event.set()


def cancel_trial(state: engine.SimState) -> None:
    """取消仍在等待的试算（已出结果的不可取消）。"""
    with state.lock:
        trial = state.trial
        if trial is None or trial.status != "pending":
            raise TrialError("没有进行中的试算可取消")
        trial.status = "cancelled"
        trial.reason = "用户取消"
        trial.completed_at = time.monotonic()
        state.log_event("trial", f"试算 #{trial.trial_id} 已取消")
        trial.done_event.set()


def get_trial(state: engine.SimState) -> TrialState | None:
    return state.trial
