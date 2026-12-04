"""Flask 入口：QPACK 指令迟到阻塞模拟台。

页面与 JSON API 共用同一个进程内 SimState（加锁），适合单机教学演示。
"""

from __future__ import annotations

import threading

from flask import Flask, jsonify, render_template, request

from . import engine
from . import qpack_inspect as qi

app = Flask(__name__)
_LOCK = threading.RLock()
STATE: engine.SimState | None = None


def _require_state() -> engine.SimState:
    if STATE is None:
        raise engine.EngineError("会话尚未初始化，请先设置开场参数")
    return STATE


@app.errorhandler(engine.EngineError)
def _engine_error(exc: Exception):
    return jsonify({"error": str(exc)}), 400


@app.get("/")
def index():
    return render_template("index.html")


@app.post("/api/session")
def create_session():
    """开场：阻塞流数上限 + 每拍可发字节数。"""
    global STATE
    body = request.get_json(force=True, silent=True) or {}
    max_blocked = int(body.get("max_blocked", 2))
    budget = int(body.get("budget", 32))
    with _LOCK:
        STATE = engine.create_session(max_blocked, budget)
        return jsonify(STATE.to_dict())


@app.get("/api/state")
def get_state():
    with _LOCK:
        return jsonify(_require_state().to_dict())


@app.post("/api/tick")
def tick():
    """推进一拍。"""
    with _LOCK:
        record = engine.advance_tick(_require_state())
        return jsonify({"tick_record": record, "state": _require_state().to_dict()})


@app.post("/api/request")
def add_request():
    """两拍之间加入请求头。body: {path, method?, headers?}"""
    with _LOCK:
        state = _require_state()
        body = request.get_json(force=True, silent=True) or {}
        path = str(body.get("path", "/"))
        method = str(body.get("method", "GET"))
        extra = _parse_extra_headers(body.get("headers"))
        sid = engine.add_request(state, path, extra, method=method)
        return jsonify({"stream_id": sid, "state": state.to_dict()})


@app.post("/api/encoder/pause")
def encoder_pause():
    with _LOCK:
        engine.set_encoder_paused(_require_state(), True)
        return jsonify(_require_state().to_dict())


@app.post("/api/encoder/resume")
def encoder_resume():
    with _LOCK:
        engine.set_encoder_paused(_require_state(), False)
        return jsonify(_require_state().to_dict())


@app.post("/api/budget")
def update_budget():
    with _LOCK:
        state = _require_state()
        body = request.get_json(force=True, silent=True) or {}
        engine.set_budget(state, int(body.get("budget", state.budget)))
        return jsonify(state.to_dict())


@app.post("/api/sample/blocking")
def sample_blocking():
    """一键载入可重现阻塞的样例（只入队，不推进；随后逐拍点击即可观察）。"""
    global STATE
    with _LOCK:
        body = request.get_json(force=True, silent=True) or {}
        max_blocked = int(body.get("max_blocked", 2))
        budget = int(body.get("budget", 24))
        STATE = engine.create_session(max_blocked, budget)
        # ls-qpack 的启发式（实测）：
        #   第 1 次出现的 name+value 只发字面量（自包含，RIC=0）；
        #   第 2 次出现时生成 Insert With Name Reference 指令，头块 RIC>0；
        #   第 3 次起头块直接引用该动态表项；
        #   引用未确认表项的“风险流”数量达到 max_blocked 后，编码器回退为
        #   自包含字面量（RIC=0），从源头避免超过协商的阻塞流上限。
        warm = [("x-trace-id", "trace-block-demo-aaaa-1111")]
        engine.add_request(STATE, "/warmup-1", warm)
        engine.add_request(STATE, "/warmup-2", warm)
        engine.set_encoder_paused(STATE, True)
        # 暂停期间：插入指令滞留在编码器流上，后续相同请求的头块引用缺失表项 -> 等待
        engine.add_request(STATE, "/blocked-a", warm)
        # 这条请求不引用任何缺失表项（全新短字段走字面量），应照常交付。
        engine.add_request(STATE, "/independent", method="GET")
        STATE.log_event(
            "sample",
            "样例已载入：恢复编码器流并继续推进，即可看到 blocked-a 表项到齐后交付；"
            "把开场 max_blocked 调大后可再加入相同请求观察更多并发阻塞流")
        return jsonify(STATE.to_dict())


@app.get("/api/decode")
def decode_bytes():
    """解析任意 QPACK 字节用于展示。?kind=header|encoder|decoder&hex=..."""
    kind = request.args.get("kind", "header")
    hex_text = (request.args.get("hex") or "").replace(" ", "").strip()
    try:
        data = bytes.fromhex(hex_text)
    except ValueError:
        return jsonify({"error": "非法十六进制"}), 400
    parser = {
        "header": qi.parse_header_block,
        "encoder": qi.parse_encoder_stream,
        "decoder": qi.parse_decoder_stream,
    }.get(kind)
    if parser is None:
        return jsonify({"error": "kind 必须是 header/encoder/decoder"}), 400
    return jsonify(parser(data).to_dict())


def _parse_extra_headers(raw) -> list[tuple[str, str]]:
    """支持 [["name","value"], ...] 或 "name: value\n..." 两种形式。"""
    if not raw:
        return []
    if isinstance(raw, list):
        out = []
        for item in raw:
            if not (isinstance(item, (list, tuple)) and len(item) == 2):
                raise engine.EngineError("headers 数组元素必须是 [name, value]")
            out.append((str(item[0]), str(item[1])))
        return out
    if isinstance(raw, str):
        out = []
        for line in raw.splitlines():
            line = line.strip()
            if not line:
                continue
            if ":" not in line:
                raise engine.EngineError(f"无法解析头字段行：{line!r}（需要 name: value）")
            name, value = line.split(":", 1)
            out.append((name.strip(), value.strip()))
        return out
    raise engine.EngineError("headers 必须是数组或 name: value 多行文本")


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8000, debug=False)
