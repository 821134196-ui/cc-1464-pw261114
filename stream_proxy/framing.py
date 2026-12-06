"""帧解析层：HTTP/1.1 头部行 + 三种正文分帧。

分帧模式：
  * NoBody                 —— HEAD / 204 / 304 等无正文响应
  * ("length", n)          —— Content-Length，定长正文
  * "chunked"              —— Transfer-Encoding: chunked，带 chunk 大小状态机
  * "close"                —— 既无 CL 也无 chunked，正文一直延续到连接关闭

所有读取都基于 asyncio.StreamReader：它内部维护接收缓冲区，一次 recv 拿到的
多余字节不会丢，上游“故意停在帧中间”时，半截 chunk 大小行 / 半截 chunk 数据
会自然留在缓冲区内，下一次 read 从断点续上——帧解析因此可以被任意暂停、
取消、再恢复（恢复只发生在连接仍被当前请求持有的期间）。
"""

from __future__ import annotations

import asyncio
from typing import Optional, Tuple, List

# 无正文的哨兵模式
NO_BODY = "no-body"

READ_CHUNK = 65536


class ProtocolError(Exception):
    """对端违反 HTTP 分帧协议。"""


class DrainBudgetExceeded(Exception):
    """受限预算内没能把剩余正文排空到帧边界。"""

    def __init__(self, kind: str, used: int, budget: float):
        self.kind = kind  # "bytes" | "time"
        self.used = used
        self.budget = budget
        super().__init__(f"drain budget exceeded: {kind} (used={used}, budget={budget})")


async def read_head(reader: asyncio.StreamReader) -> Optional[bytes]:
    """读取一个完整的 HTTP 头部块（到 \\r\\n\\r\\n 为止）。

    返回含结尾 CRLF 的原始头部字节；连接干净结束且一个字节都没读到时返回 None；
    头部读到一半 EOF 抛 IncompleteReadError（由 asyncio 提供）。
    """
    first = await reader.read(1)
    if first == b"":
        return None
    tail = await reader.readuntil(b"\r\n\r\n")
    return first + tail


def parse_head(raw: bytes) -> Tuple[bytes, List[Tuple[str, bytes]]]:
    """把原始头部切成 (起始行, [(name, value), ...])，name 转小写便于查表。"""
    lines = raw.split(b"\r\n")
    start_line = lines[0]
    headers: List[Tuple[str, bytes]] = []
    for line in lines[1:]:
        if not line:
            continue
        if b":" not in line:
            raise ProtocolError(f"畸形头部行: {line!r}")
        name, value = line.split(b":", 1)
        headers.append((name.strip().decode("latin1").lower(), value.strip()))
    return start_line, headers


def header_dict(headers: List[Tuple[str, bytes]]) -> dict:
    return {name: value for name, value in headers}


def request_body_mode(headers: List[Tuple[str, bytes]], method: str):
    """决定请求正文的分帧模式（本代理只完整缓冲短请求正文）。"""
    h = header_dict(headers)
    te = h.get("transfer-encoding", b"").lower()
    if b"chunked" in te:
        return "chunked"
    if "content-length" in h:
        n = int(h["content-length"])
        if n == 0:
            return NO_BODY
        return ("length", n)
    return NO_BODY


def response_body_mode(headers: List[Tuple[str, bytes]], method: str, status: int):
    """按 RFC 7230 3.3.3 决定响应正文的分帧模式。"""
    h = header_dict(headers)
    te = h.get("transfer-encoding", b"").lower()
    if b"chunked" in te:
        return "chunked"
    if "content-length" in h:
        return ("length", int(h["content-length"]))
    if method == "HEAD" or status in (204, 304) or 100 <= status < 200:
        return NO_BODY
    # 没有任何长度信号：正文持续到连接关闭
    return "close"


class BodyReader:
    """按帧从 StreamReader 读正文，对外只暴露 read_some() / drain() / eof。

    关键不变量：只有 read_some() 返回 b""（eof=True）时，底层连接才正好停在
    一个响应的帧边界上，此后才允许交还给连接池复用。
    """

    def __init__(self, reader: asyncio.StreamReader, mode, on_eof=None):
        self._r = reader
        self._mode = mode
        self._on_eof = on_eof
        self._eof = False
        # length 模式剩余字节数
        self._remaining = mode[1] if isinstance(mode, tuple) and mode[0] == "length" else None
        # chunked 状态机
        self._chunk_state = "size"   # size -> data -> crlf -> size ...
        self._chunk_remaining = 0

    @property
    def mode(self):
        return self._mode

    @property
    def eof(self) -> bool:
        return self._eof

    def remaining_estimate(self) -> Optional[int]:
        """定长正文给出精确剩余量；chunked/close 无法预知，返回 None。"""
        return self._remaining

    async def read_some(self) -> bytes:
        """返回一帧中的一段数据；b"" 表示正文精确结束在帧边界。"""
        if self._eof:
            return b""
        if self._mode == NO_BODY:
            self._finish()
            return b""
        if self._mode == "close":
            data = await self._r.read(READ_CHUNK)
            if data == b"":
                self._finish()
            return data
        if self._mode == "chunked":
            return await self._read_chunked()
        # length 模式
        n = min(self._remaining, READ_CHUNK)
        data = await self._r.read(n)
        if data == b"":
            raise asyncio.IncompleteReadError(b"", n)
        self._remaining -= len(data)
        if self._remaining == 0:
            self._finish()
        return data

    async def _read_chunked(self) -> bytes:
        if self._chunk_state == "size":
            line = await self._r.readline()
            if line == b"":
                raise asyncio.IncompleteReadError(b"", None)
            try:
                size = int(line.split(b";", 1)[0].strip(), 16)
            except ValueError as exc:
                raise ProtocolError(f"畸形 chunk 大小行: {line!r}") from exc
            if size == 0:
                # 吞掉 trailer（直到空行），正文到此精确结束
                while True:
                    trailer = await self._r.readline()
                    if trailer == b"":
                        raise asyncio.IncompleteReadError(b"", None)
                    if trailer in (b"\r\n", b"\n"):
                        break
                self._finish()
                return b""
            self._chunk_remaining = size
            self._chunk_state = "data"

        if self._chunk_state == "data":
            n = min(self._chunk_remaining, READ_CHUNK)
            # readexactly 保证跨 recv 拼够 n 个字节——停在 chunk 中间也能续上
            data = await self._r.readexactly(n)
            self._chunk_remaining -= n
            if self._chunk_remaining == 0:
                self._chunk_state = "crlf"
            return data

        # crlf：chunk 数据后面必须紧跟 CRLF
        crlf = await self._r.readexactly(2)
        if crlf != b"\r\n":
            raise ProtocolError("chunk 数据后缺少 CRLF")
        self._chunk_state = "size"
        return await self.read_some()

    async def drain(self, byte_budget: int, time_budget: float) -> int:
        """下游取消后，在【字节 + 时间】双预算内把剩余正文读完。

        成功返回排空字节数（连接停在帧边界，可复用）；超预算抛
        DrainBudgetExceeded（连接可能停在帧中间，调用方必须关闭连接）。
        """
        loop = asyncio.get_running_loop()
        deadline = loop.time() + time_budget
        drained = 0
        while not self._eof:
            if drained >= byte_budget:
                raise DrainBudgetExceeded("bytes", drained, byte_budget)
            timeout = deadline - loop.time()
            if timeout <= 0:
                raise DrainBudgetExceeded("time", drained, time_budget)
            try:
                data = await asyncio.wait_for(self.read_some(), timeout)
            except asyncio.TimeoutError as exc:
                raise DrainBudgetExceeded("time", drained, time_budget) from exc
            drained += len(data)
        return drained

    def _finish(self):
        if self._eof:
            return
        self._eof = True
        if self._on_eof:
            self._on_eof()
