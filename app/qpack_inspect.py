"""轻量 QPACK 字节解析器，仅用于教学展示（不做 Huffman 解码）。

覆盖：
* 请求头块前缀（Required Insert Count / Base）与字段表示
  （Indexed / Literal With Name Reference / Literal With Literal Name）；
* 编码器指令流（Set Dynamic Table Capacity / Insert With Name Reference /
  Insert With Literal Name / Duplicate）；
* 解码器反馈流（Section Acknowledgement / Insert Count Increment / Stream Cancellation）。

遇到不完整输入时返回目前能解析出的部分并标注 truncated=True。
"""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass
class ParseResult:
    items: list[dict] = field(default_factory=list)
    truncated: bool = False
    error: str | None = None

    def to_dict(self) -> dict:
        return {"items": self.items, "truncated": self.truncated, "error": self.error}


class _Reader:
    def __init__(self, data: bytes):
        self.data = data
        self.pos = 0

    def eof(self) -> bool:
        return self.pos >= len(self.data)

    def byte(self) -> int:
        b = self.data[self.pos]
        self.pos += 1
        return b

    def peek(self) -> int | None:
        return self.data[self.pos] if self.pos < len(self.data) else None

    def integer(self, prefix_bits: int, first_byte: int,
                leading_bits: int = 0) -> int:
        """QPACK 前缀整数。leading_bits 为该整数前缀前面的固定标志位数
        （如头块 Literal Name 的长度前缀前有 001+N+H 共 4 个固定位）。"""
        mask = (1 << prefix_bits) - 1
        value = first_byte & mask
        if value < mask:
            return value
        shift = 0
        while True:
            if self.eof():
                raise EOFError("整数被截断")
            b = self.byte()
            value += (b & 0x7F) << shift
            if not (b & 0x80):
                return value
            shift += 7

    def string(self) -> dict:
        # 标准字符串字面量：H 位 + 7 位前缀长度（无前导固定位）
        if self.eof():
            raise EOFError("字符串长度被截断")
        return self._string_with_prefix(7, self.byte(), leading_bits=0)

    def _string_with_prefix(self, prefix_bits: int, first_byte: int,
                            leading_bits: int = 0) -> dict:
        """带 H 位的字符串字面量。H 位位于长度前缀的紧邻高位，
        leading_bits 给出 H 位之前的固定标志位数。"""
        huff_bit = leading_bits + prefix_bits  # H 位的位序号
        huffman = bool(first_byte & (1 << huff_bit))
        length = self.integer(prefix_bits, first_byte)
        if self.pos + length > len(self.data):
            raise EOFError("字符串负载被截断")
        raw = self.data[self.pos:self.pos + length]
        self.pos += length
        return {"huffman": huffman, "length": length, "hex": raw.hex(),
                "preview": _preview(raw, huffman)}


def _preview(raw: bytes, huffman: bool) -> str:
    if huffman:
        return f"<huffman {len(raw)}B>"
    try:
        text = raw.decode("utf-8")
        if len(text) > 40:
            return text[:37] + "..."
        return text
    except UnicodeDecodeError:
        return f"<binary {len(raw)}B>"


def parse_header_block(data: bytes) -> ParseResult:
    """解析请求头块（含 8/7 位前缀的 Required Insert Count 与 Base）。"""
    res = ParseResult()
    r = _Reader(data)
    try:
        if r.eof():
            return res
        first = r.byte()
        ric = r.integer(8, first)
        if r.eof():
            res.truncated = True
            return res
        base_first = r.byte()
        sign = bool(base_first & 0x40)
        base_delta = r.integer(7, base_first)
        base = -base_delta if sign else base_delta
        res.items.append({"name": "头块前缀", "detail": {
            "required_insert_count": ric, "base": base,
            "meaning": "引用动态表的门槛：RIC>0 表示需要编码器指令先到达"}})

        while not r.eof():
            start = r.pos
            b = r.byte()
            if b & 0x80:
                # RFC 9204 §4.5.2：1 T Index(6+)，T=1 静态表，T=0 动态表
                idx = r.integer(6, b)
                table = "静态表" if b & 0x40 else "动态表"
                res.items.append({"name": "Indexed Field Line", "offset": start,
                                  "detail": {"table": table, "index": idx}})
            elif b & 0xF0 == 0x10:
                # §4.5.3：0001 Index(4+)，Post-Base 动态表索引
                idx = r.integer(4, b)
                res.items.append({"name": "Indexed Field Line (Post-Base)", "offset": start,
                                  "detail": {"table": "动态表", "index": idx}})
            elif b & 0xC0 == 0x40:
                # §4.5.4：01 N T NameIdx(4+)，N=bit5 禁止中介插表，T=bit4 表选择
                dynamic = not bool(b & 0x10)
                idx = r.integer(4, b)
                value = r.string()
                res.items.append({"name": "Literal With Name Reference", "offset": start,
                                  "detail": {"table": "动态表" if dynamic else "静态表",
                                             "index": idx, "value": value,
                                             "never_index": bool(b & 0x20)}})
            elif b & 0xF0 == 0x00:
                # §4.5.5：0000 N NameIdx(3+)，Post-Base 名字引用
                idx = r.integer(3, b)
                value = r.string()
                res.items.append({"name": "Literal With Post-Base Name Reference",
                                  "offset": start,
                                  "detail": {"table": "动态表", "index": idx, "value": value,
                                             "never_index": bool(b & 0x08)}})
            elif b & 0xE0 == 0x20:
                # §4.5.6：001 N H NameLen(3+)；长度前缀前有 4 个固定位（001+N），
                # H 是第 4 位，名字串为 3 位前缀
                name = r._string_with_prefix(3, b, leading_bits=4)
                value = r.string()
                res.items.append({"name": "Literal With Literal Name", "offset": start,
                                  "detail": {"name": name, "value": value,
                                             "never_index": bool(b & 0x10)}})
            else:
                res.items.append({"name": "未知表示", "offset": start,
                                  "detail": {"byte": f"0x{b:02x}"}})
                res.error = f"无法解析的头块字节 0x{b:02x} @ {start}"
                break
    except EOFError:
        res.truncated = True
    return res


def parse_encoder_stream(data: bytes) -> ParseResult:
    """解析编码器指令流字节。"""
    res = ParseResult()
    r = _Reader(data)
    try:
        while not r.eof():
            start = r.pos
            b = r.byte()
            if b & 0x80:
                # §4.3.2：1 T NameIdx(6+)，T=1 静态表，T=0 动态表
                dynamic = not bool(b & 0x40)
                idx = r.integer(6, b)
                value = r.string()
                res.items.append({"name": "Insert With Name Reference", "offset": start,
                                  "detail": {"table": "动态表" if dynamic else "静态表",
                                             "index": idx, "value": value}})
            elif b & 0xC0 == 0x40:
                # §4.3.3：01 H NameLen(5+)；长度前缀前有 2 个固定位（01）
                name = r._string_with_prefix(5, b, leading_bits=2)
                value = r.string()
                res.items.append({"name": "Insert With Literal Name", "offset": start,
                                  "detail": {"name": name, "value": value}})
            elif b & 0xE0 == 0x20:
                # §4.3.1：001 Capacity(5+)
                cap = r.integer(5, b)
                res.items.append({"name": "Set Dynamic Table Capacity", "offset": start,
                                  "detail": {"capacity": cap}})
            elif not (b & 0xE0):
                # §4.3.4：000 Index(5+)
                idx = r.integer(5, b)
                res.items.append({"name": "Duplicate", "offset": start,
                                  "detail": {"index": idx}})
            else:
                res.items.append({"name": "未知指令", "offset": start,
                                  "detail": {"byte": f"0x{b:02x}"}})
                res.error = f"无法解析的编码器指令 0x{b:02x} @ {start}"
                break
    except EOFError:
        res.truncated = True
    return res


def parse_decoder_stream(data: bytes) -> ParseResult:
    """解析解码器反馈流字节。"""
    res = ParseResult()
    r = _Reader(data)
    try:
        while not r.eof():
            start = r.pos
            b = r.byte()
            if b & 0x80:
                # §4.4.1：1 Stream ID (7+) Section Acknowledgement
                sid = r.integer(7, b)
                res.items.append({"name": "Section Acknowledgement", "offset": start,
                                  "detail": {"stream_id": sid}})
            elif b & 0xC0 == 0x40:
                # §4.4.2：01 Increment (6+) Insert Count Increment
                inc = r.integer(6, b)
                res.items.append({"name": "Insert Count Increment", "offset": start,
                                  "detail": {"increment": inc}})
            elif b & 0xE0 == 0x20:
                # §4.4.3：001 Stream ID (5+) Stream Cancellation
                sid = r.integer(5, b)
                res.items.append({"name": "Stream Cancellation", "offset": start,
                                  "detail": {"stream_id": sid}})
            else:
                res.items.append({"name": "未知反馈", "offset": start,
                                  "detail": {"byte": f"0x{b:02x}"}})
                res.error = f"无法解析的解码器反馈 0x{b:02x} @ {start}"
                break
    except EOFError:
        res.truncated = True
    return res
