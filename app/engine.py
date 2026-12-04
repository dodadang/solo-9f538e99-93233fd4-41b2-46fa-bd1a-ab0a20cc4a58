"""QPACK 阻塞模拟引擎。

用 pylsqpack 的真实 Encoder/Decoder 产生并解析 QPACK 字节，模拟一个
逐拍（tick）推进的网络：

* 每个拍（tick）有统一的字节发送额度（budget），所有流共享该额度；
* 流之间采用固定的调度顺序（请求流按 ID 升序，然后编码器流、解码器流），
  每个流在本拍内最多把自己的待发队列发空或吃满剩余额度；
* 各流内部严格保序（字节片段按入队顺序发送）；
* 编码器指令流可以暂停 / 恢复，暂停期间其字节继续排队但不发送，
  因此引用了尚未到达的动态表项的请求流会被解码器阻塞（StreamBlocked）；
* 解码器产生的 Section Acknowledgement / Insert Count Increment 等反馈
  同样按真实字节进入解码器流，占用后续拍的额度，并送回编码器。
"""

from __future__ import annotations

import threading
from dataclasses import dataclass, field
from typing import Any

import pylsqpack

# 固定的动态表容量协商值。开场时通过 SETTINGS 向编码器通告，
# 编码器 apply_settings 返回的 Set Dynamic Table Capacity 指令走编码器流。
TABLE_CAPACITY = 4096

# 内部使用的单向流 ID（仅作展示标签，pylsqpack 不依赖其数值）。
ENCODER_STREAM_ID = 6  # HTTP/3: 0x2
DECODER_STREAM_ID = 10  # HTTP/3: 0x3（取偶数仅为内部排序方便）


class EngineError(Exception):
    """引擎层面的错误（非法参数、重复推进等）。"""


@dataclass
class Chunk:
    """一段在某条流上排队等待发送的 QPACK 字节。"""

    kind: str  # 'settings' | 'encoder_instr' | 'header_block' | 'decoder_fb'
    label: str
    data: bytes
    queued_tick: int
    ref_stream: int | None = None  # 该片段关联的请求流（如头块/对应指令）


@dataclass
class EncoderOp:
    """真实编码器的一次确定性操作，用于在影子编码器上逐字节重放。

    kind:
      * 'settings'     -> apply_settings(capacity, max_blocked)
      * 'encode'       -> encode(stream_id, headers)
      * 'decoder_feed' -> feed_decoder(wire)（反馈会改变后续编码，见 README 实测）
    """

    kind: str
    stream_id: int | None = None
    headers: list[tuple[bytes, bytes]] | None = None
    data: bytes | None = None
    capacity: int | None = None
    max_blocked: int | None = None


@dataclass
class RequestStream:
    stream_id: int
    path: str
    headers: list[tuple[str, str]]
    # 编码产物
    header_block: bytes = b""
    encoder_bytes: bytes = b""
    # 接收侧累计
    recv_header: bytes = b""
    # 状态机: queued(头块未到齐) -> waiting(被动态表阻塞) -> delivered | error
    state: str = "queued"
    delivered_tick: int | None = None
    decoded_headers: list[tuple[str, str]] | None = None
    error: str | None = None
    created_tick: int | None = None
    # 各流实发字节统计（含头块在请求流上的字节）
    bytes_sent: int = 0
    # 入队来源：manual（直接加入/不限额）或 trial（限额试算通过）
    source: str = "manual"
    # 若经由限额试算入队，记录试算单号与当时判定的实需字节
    trial_id: int | None = None
    trial_need_bytes: int | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "stream_id": self.stream_id,
            "path": self.path,
            "headers": self.headers,
            "header_block_hex": self.header_block.hex(),
            "encoder_bytes_hex": self.encoder_bytes.hex(),
            "state": self.state,
            "delivered_tick": self.delivered_tick,
            "decoded_headers": self.decoded_headers,
            "error": self.error,
            "created_tick": self.created_tick,
            "bytes_sent": self.bytes_sent,
            "recv_header_len": len(self.recv_header),
            "header_block_len": len(self.header_block),
            "source": self.source,
            "trial_id": self.trial_id,
            "trial_need_bytes": self.trial_need_bytes,
        }


@dataclass
class SimState:
    max_blocked: int
    budget: int
    tick: int = 0
    encoder_paused: bool = False
    encoder: Any = None
    decoder: Any = None
    # 引擎级可重入锁：HTTP 线程与限额试算工作线程通过它串行访问本对象。
    lock: threading.RLock = field(default_factory=threading.RLock)
    # stream_id -> RequestStream
    streams: dict[int, RequestStream] = field(default_factory=dict)
    # 每条流的待发 Chunk 队列（请求流 id / ENCODER_STREAM_ID / DECODER_STREAM_ID）
    pending: dict[int, list[Chunk]] = field(default_factory=dict)
    # 已被解码器标记阻塞、等待表项的流 id
    blocked: set[int] = field(default_factory=set)
    next_stream_id: int = 0
    # 真实编码器操作流水（settings/encode/feed_decoder），供试算影子编码器重放。
    encoder_ops: list[EncoderOp] = field(default_factory=list)
    # 编码纪元：任何会改变后续编码结果或可用流号的事件（请求入队、反馈送达）都使其 +1。
    # 试算提交时记录纪元，出结果时纪元不一致即判定试算过期，必须按新状态重算。
    encoder_epoch: int = 0
    # 限额试算（app.trial.TrialState，避免循环导入这里不写具体类型）
    trial: Any = None
    next_trial_id: int = 1
    # 逐拍历史
    history: list[dict[str, Any]] = field(default_factory=list)
    event_log: list[dict[str, Any]] = field(default_factory=list)
    # 统计
    total_bytes_sent: int = 0
    settings_sent: bool = False

    def bump_epoch(self, reason: str) -> None:
        """标记编码状态发生变化（请求入队 / 解码器反馈送达编码器）。"""
        self.encoder_epoch += 1
        self._epoch_reason = reason  # 仅便于排障，不参与序列化

    def log_event(self, kind: str, message: str) -> None:
        self.event_log.append({"tick": self.tick, "kind": kind, "message": message})

    # ---- 序列化（去掉 pylsqpack 对象、锁与线程对象）----
    def to_dict(self) -> dict[str, Any]:
        return {
            "max_blocked": self.max_blocked,
            "budget": self.budget,
            "tick": self.tick,
            "encoder_paused": self.encoder_paused,
            "encoder_epoch": self.encoder_epoch,
            "streams": [s.to_dict() for s in sorted(self.streams.values(), key=lambda x: x.stream_id)],
            "blocked": sorted(self.blocked),
            "next_stream_id": self.next_stream_id,
            "history": self.history,
            "event_log": self.event_log[-200:],
            "total_bytes_sent": self.total_bytes_sent,
            "settings_sent": self.settings_sent,
            "trial": self.trial.to_dict() if self.trial is not None else None,
            "pending": {
                str(sid): [
                    {"kind": c.kind, "label": c.label, "queued_tick": c.queued_tick,
                     "ref_stream": c.ref_stream, "len": len(c.data),
                     "hex_preview": c.data[:24].hex()}
                    for c in chunks
                ]
                for sid, chunks in sorted(self.pending.items())
                if chunks
            },
        }


def create_session(max_blocked: int, budget: int) -> SimState:
    """开场：设置阻塞流上限与每拍字节额度，完成 QPACK 能力协商。"""
    if not isinstance(max_blocked, int) or max_blocked < 0 or max_blocked > 65535:
        raise EngineError("max_blocked 必须是 0..65535 的整数")
    if not isinstance(budget, int) or budget <= 0:
        raise EngineError("budget 必须是正整数")

    encoder = pylsqpack.Encoder()
    decoder = pylsqpack.Decoder(TABLE_CAPACITY, max_blocked)

    state = SimState(max_blocked=max_blocked, budget=budget, encoder=encoder, decoder=decoder)

    # SETTINGS 通告动态表容量/阻塞上限 -> 编码器产出 Set Dynamic Table Capacity
    settings_bytes = encoder.apply_settings(TABLE_CAPACITY, max_blocked)
    # 解码器侧本地同样知晓该协商参数（构造时已传入），无需线上字节。
    state.pending.setdefault(ENCODER_STREAM_ID, []).append(
        Chunk("settings", "Set Dynamic Table Capacity (SETTINGS 协商)",
              settings_bytes, queued_tick=0)
    )
    # 记录第一条编码器操作：影子编码器重放时必须先 apply_settings 才能对齐状态。
    state.encoder_ops.append(
        EncoderOp("settings", data=settings_bytes,
                  capacity=TABLE_CAPACITY, max_blocked=max_blocked)
    )
    state.log_event("init", f"开场：max_blocked={max_blocked}，每拍额度={budget}B，"
                            f"动态表容量={TABLE_CAPACITY}B")
    return state


def _log(state: SimState, kind: str, message: str) -> None:
    state.log_event(kind, message)


def _encode_headers(raw_headers: list[tuple[str, str]]) -> list[tuple[bytes, bytes]]:
    encoded: list[tuple[bytes, bytes]] = []
    for name, value in raw_headers:
        if not isinstance(name, str) or not name:
            raise EngineError("头字段名必须是非空字符串")
        if not isinstance(value, str):
            raise EngineError("头字段值必须是字符串")
        encoded.append((name.encode("utf-8"), value.encode("utf-8")))
    return encoded


def build_raw_headers(
    path: str,
    extra_headers: list[tuple[str, str]] | None = None,
    method: str = "GET",
) -> tuple[list[tuple[str, str]], list[tuple[bytes, bytes]]]:
    """组装一个请求的完整头字段（伪头 + 附加头），返回字符串形式与字节形式。

    真实入队与限额试算共用本函数，保证两侧编码输入完全一致。
    """
    if not isinstance(path, str) or not path.startswith("/"):
        raise EngineError("path 必须以 / 开头")
    if not isinstance(method, str) or not method:
        raise EngineError("method 必须是非空字符串")
    raw = [(":method", method), (":scheme", "https"), (":authority", "example.com"),
           (":path", path)]
    if extra_headers:
        raw.extend(extra_headers)
    return raw, _encode_headers(raw)


def add_request(
    state: SimState,
    path: str,
    extra_headers: list[tuple[str, str]] | None = None,
    method: str = "GET",
    source: str = "manual",
) -> int:
    """在两拍之间加入一个请求头块，立即用 pylsqpack 真实编码并入队。

    source: 'manual'（页面直接加入/不限额）或 'trial'（限额试算通过后入队），
    仅用于事件日志与流记录展示。
    """
    raw, headers = build_raw_headers(path, extra_headers, method)

    stream_id = state.next_stream_id
    state.next_stream_id += 4  # 客户端发起的双向流在 HTTP/3 中为偶数 id

    try:
        encoder_bytes, header_block = state.encoder.encode(stream_id, headers)
    except Exception as exc:  # pragma: no cover - pylsqpack 内部错误兜底
        raise EngineError(f"编码器失败: {exc}") from exc

    # 记录真实编码器操作，试算的影子编码器据此重放；本次入队同时推进编码纪元。
    state.encoder_ops.append(
        EncoderOp("encode", stream_id=stream_id, headers=list(headers))
    )
    state.bump_epoch("enqueue")

    req = RequestStream(
        stream_id=stream_id,
        path=path,
        headers=raw,
        header_block=header_block,
        encoder_bytes=encoder_bytes,
        created_tick=state.tick,
        source=source,
    )
    state.streams[stream_id] = req

    # 编码器指令先入队、头块后入队：真实实现里编码器也是先吐指令再吐头块，
    # 且二者在不同流上，调度顺序由调度器决定；同一请求的两段字节都带 ref_stream。
    if encoder_bytes:
        state.pending.setdefault(ENCODER_STREAM_ID, []).append(
            Chunk("encoder_instr", f"编码器指令（流 {stream_id} {path}）",
                  encoder_bytes, queued_tick=state.tick, ref_stream=stream_id)
        )
    state.pending.setdefault(stream_id, []).append(
        Chunk("header_block", f"请求头块（流 {stream_id} {path}）",
              header_block, queued_tick=state.tick, ref_stream=stream_id)
    )
    src_tag = "限额试算通过" if source == "trial" else "直接加入"
    _log(state, "request",
         f"流 {stream_id}（{src_tag}）加入请求 {path}：头块 {len(header_block)}B"
         + (f"，编码器指令 {len(encoder_bytes)}B" if encoder_bytes else "（无动态表插入）"))
    return stream_id


def set_encoder_paused(state: SimState, paused: bool) -> None:
    if state.encoder_paused == paused:
        return
    state.encoder_paused = paused
    _log(state, "pause" if paused else "resume",
         "编码器指令流已" + ("暂停（指令继续排队，不发送）" if paused else "恢复"))


def set_budget(state: SimState, budget: int) -> None:
    if not isinstance(budget, int) or budget <= 0:
        raise EngineError("budget 必须是正整数")
    state.budget = budget
    _log(state, "budget", f"每拍额度调整为 {budget}B")


def _stream_order(state: SimState) -> list[int]:
    """固定调度顺序：请求流按 ID 升序，编码器流次之，解码器反馈流最后。"""
    ids = sorted(state.pending.keys())
    return [sid for sid in ids if state.pending.get(sid)]


def _send_available(state: SimState, sid: int, remaining: int,
                    sent_log: list[dict[str, Any]]) -> int:
    """从某条流的待发队列中按序发送，返回本流占用的字节数。"""
    if sid == ENCODER_STREAM_ID and state.encoder_paused:
        return 0
    used = 0
    queue = state.pending[sid]
    while queue and used < remaining:
        chunk = queue[0]
        take = min(len(chunk.data), remaining - used)
        wire = chunk.data[:take]
        chunk.data = chunk.data[take:]
        used += take

        tag = _stream_tag(sid)
        sent_log.append({"stream": tag, "stream_id": sid, "kind": chunk.kind,
                         "bytes": take, "label": chunk.label,
                         "ref_stream": chunk.ref_stream})

        # 接收侧处理
        if sid == ENCODER_STREAM_ID:
            # 编码器流允许指令分段到达，pylsqpack 内部缓存不完整指令。
            unblocked = state.decoder.feed_encoder(wire)
            for rid in unblocked:
                state.blocked.discard(rid)
                _drain_resumed(state, rid)
        elif sid == DECODER_STREAM_ID:
            state.encoder.feed_decoder(wire)
            # 反馈会改变编码器后续输出（动态表淘汰/确认计数），必须进入重放日志，
            # 同时推进纪元：等待中的限额试算据此判定自己基于的编码状态已过期。
            state.encoder_ops.append(EncoderOp("decoder_feed", data=wire))
            state.bump_epoch("decoder_feedback")
        else:
            req = state.streams[sid]
            req.recv_header += wire
            req.bytes_sent += take
            if len(req.recv_header) >= len(req.header_block):
                _try_decode(state, req)

        if not chunk.data:
            queue.pop(0)
            if chunk.kind == "settings":
                state.settings_sent = True
    return used


def _stream_tag(sid: int) -> str:
    if sid == ENCODER_STREAM_ID:
        return "encoder"
    if sid == DECODER_STREAM_ID:
        return "decoder"
    return f"request/{sid}"


def _try_decode(state: SimState, req: RequestStream) -> None:
    """头块到齐后尝试解码；缺表项则进入 waiting，表项到齐后由恢复路径交付。"""
    if req.state in ("delivered", "error"):
        return
    try:
        feedback, headers = state.decoder.feed_header(req.stream_id, req.recv_header)
    except pylsqpack.StreamBlocked:
        if req.state != "waiting":
            req.state = "waiting"
            state.blocked.add(req.stream_id)
            _log(state, "blocked",
                 f"流 {req.stream_id}（{req.path}）头块已到齐但缺少动态表项，等待编码器指令")
        return
    except (pylsqpack.DecoderStreamError, pylsqpack.DecompressionFailed,
            pylsqpack.FieldSectionTooLarge) as exc:
        req.state = "error"
        req.error = f"{type(exc).__name__}: {exc}"
        _log(state, "error", f"流 {req.stream_id} 解码失败：{req.error}")
        return

    _deliver(state, req, feedback, headers)


def _drain_resumed(state: SimState, stream_id: int) -> None:
    """编码器指令补齐后，恢复此前被阻塞的流并交付（每条流只交付一次）。"""
    req = state.streams.get(stream_id)
    if req is None or req.state in ("delivered", "error"):
        return
    try:
        feedback, headers = state.decoder.resume_header(stream_id)
    except pylsqpack.StreamBlocked:
        # 指令只到了一部分，继续等待。
        state.blocked.add(stream_id)
        return
    except (pylsqpack.DecoderStreamError, pylsqpack.DecompressionFailed,
            pylsqpack.FieldSectionTooLarge) as exc:
        req.state = "error"
        req.error = f"{type(exc).__name__}: {exc}"
        _log(state, "error", f"流 {stream_id} 恢复解码失败：{req.error}")
        return
    _deliver(state, req, feedback, headers)


def _deliver(state: SimState, req: RequestStream, feedback: bytes,
             headers: list[tuple[bytes, bytes]]) -> None:
    req.state = "delivered"
    req.delivered_tick = state.tick
    req.decoded_headers = [(n.decode("utf-8", "replace"), v.decode("utf-8", "replace"))
                           for n, v in headers]
    state.blocked.discard(req.stream_id)
    _log(state, "deliver",
         f"流 {req.stream_id}（{req.path}）在第 {state.tick} 拍交付，"
         f"共 {len(headers)} 个头字段")
    if feedback:
        state.pending.setdefault(DECODER_STREAM_ID, []).append(
            Chunk("decoder_fb", f"解码器反馈（流 {req.stream_id}）",
                  feedback, queued_tick=state.tick, ref_stream=req.stream_id)
        )
        _log(state, "feedback",
             f"解码器为流 {req.stream_id} 产生反馈 {len(feedback)}B，排入解码器流")


def advance_tick(state: SimState) -> dict[str, Any]:
    """推进一拍：在共享额度内按固定流顺序发送真实 QPACK 字节。"""
    remaining = state.budget
    sent_log: list[dict[str, Any]] = []

    # 多轮扫描：头部到齐触发的反馈可能在同拍内新入队，
    # 但反馈流排在最后，循环可保证同拍新产生的字节也参与调度（额度允许时）。
    while remaining > 0:
        order = _stream_order(state)
        if not order:
            break
        progress = False
        for sid in order:
            if remaining <= 0:
                break
            used = _send_available(state, sid, remaining, sent_log)
            if used:
                remaining -= used
                progress = True
        if not progress:
            # 剩余可调度的只有暂停中的编码器流。
            break

    sent_total = state.budget - remaining
    state.total_bytes_sent += sent_total

    per_stream: dict[str, int] = {}
    for item in sent_log:
        per_stream[item["stream"]] = per_stream.get(item["stream"], 0) + item["bytes"]

    delivered_this_tick = sorted(
        s.stream_id for s in state.streams.values() if s.delivered_tick == state.tick
    )
    record = {
        "tick": state.tick,
        "budget": state.budget,
        "bytes_sent": sent_total,
        "per_stream": per_stream,
        "detail": sent_log,
        "delivered": delivered_this_tick,
        "blocked_now": sorted(state.blocked),
        "encoder_paused": state.encoder_paused,
    }
    state.history.append(record)
    state.tick += 1
    return record
