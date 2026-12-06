"""本机流式代理：上游连接复用 + 取消协调完整链路。

链路：
  下游连接 → 读请求（短请求正文整体缓冲）→ 连接池取上游连接
          → 写请求、读响应头（BodyReader 按帧解析正文）
          → 逐帧转发给下游；下游取消时进入取消协调器

连接复用的唯一入口：BodyReader.eof 为真，即上游连接精确停在帧边界。
取消后的两条路（代价在接近结束时差异极大，见 cancel_decision / 输出日志）：
  1. 预算内把剩余帧 drain 干净 → 归还连接池，下个请求复用；
  2. 超预算或无法估算且直接放弃 → 关闭整条 TCP 连接。
"""

from __future__ import annotations

import asyncio
import contextlib
import time
from dataclasses import dataclass, field
from typing import List, Optional, Tuple

from urllib.parse import urlsplit

from framing import (
    NO_BODY,
    BodyReader,
    DrainBudgetExceeded,
    ProtocolError,
    header_dict,
    parse_head,
    read_head,
    request_body_mode,
    response_body_mode,
)

# RFC 7230 6.1 逐跳头部：转发时一律剥除
HOP_BY_HOP = {
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
}


@dataclass
class UpstreamConn:
    """一条上游 TCP 连接及其状态。"""

    cid: int
    reader: asyncio.StreamReader
    writer: asyncio.StreamWriter
    # busy：正被某个请求持有；idle：已读完上一份响应、停在帧边界
    state: str = "busy"


class ConnectionPool:
    """按 (host, port) 复用上游连接；只接受停在帧边界的连接。"""

    def __init__(self, upstream: Tuple[str, int], max_idle: int = 4):
        self.upstream = upstream
        self.max_idle = max_idle
        self._idle: List[UpstreamConn] = []
        self._next_cid = 0
        self.created = 0
        self.reused = 0
        self.closed_by_proxy = 0

    def _new_cid(self) -> int:
        self._next_cid += 1
        return self._next_cid

    async def acquire(self) -> UpstreamConn:
        while self._idle:
            conn = self._idle.pop()
            if conn.writer.is_closing():
                self._silent_close(conn)
                continue
            conn.state = "busy"
            self.reused += 1
            log(f"[pool ] 复用上游连接 #{conn.cid}（池里取出，上一响应已读到帧边界）")
            return conn
        reader, writer = await asyncio.open_connection(*self.upstream)
        conn = UpstreamConn(self._new_cid(), reader, writer, state="busy")
        self.created += 1
        log(f"[pool ] 新建上游连接 #{conn.cid} -> {self.upstream[0]}:{self.upstream[1]}")
        return conn

    def release(self, conn: UpstreamConn):
        """归还的前提：调用方已经确认连接停在帧边界。"""
        if conn.writer.is_closing():
            self._silent_close(conn)
            return
        conn.state = "idle"
        if len(self._idle) >= self.max_idle:
            self.close(conn, "空闲连接超过池上限")
            return
        self._idle.append(conn)
        log(f"[pool ] 连接 #{conn.cid} 归还连接池（干净帧边界，可复用）")

    def close(self, conn: UpstreamConn, reason: str):
        if not conn.writer.is_closing():
            conn.writer.close()
            self.closed_by_proxy += 1
        conn.state = "closed"
        log(f"[pool ] 关闭上游连接 #{conn.cid}：{reason}")

    def _silent_close(self, conn: UpstreamConn):
        if not conn.writer.is_closing():
            conn.writer.close()
        conn.state = "closed"

    async def aclose_all(self):
        for conn in list(self._idle):
            conn.writer.close()
        self._idle.clear()


@dataclass
class Decision:
    """一次请求结束时连接去向的记录（测试与日志共用）。"""

    label: str
    reply_id: Optional[int]
    cid: Optional[int]
    action: str          # REUSE / CLOSE
    reason: str
    drained: int = 0
    note: str = ""


@dataclass
class Proxy:
    upstream: Tuple[str, int]
    drain_byte_budget: int = 64 * 1024
    drain_time_budget: float = 0.8
    stats: List[Decision] = field(default_factory=list)

    def __post_init__(self):
        self.pool = ConnectionPool(self.upstream)
        self._server: Optional[asyncio.AbstractServer] = None

    async def start(self, host: str = "127.0.0.1", port: int = 0) -> Tuple[str, int]:
        self._server = await asyncio.start_server(self._downstream, host, port)
        sock = self._server.sockets[0].getsockname()
        return sock[0], sock[1]

    async def serve_forever(self):
        async with self._server:
            await self._server.serve_forever()

    async def aclose(self):
        self._server.close()
        await self._server.wait_closed()
        await self.pool.aclose_all()

    # ------------------------------------------------------------------ #
    # 下游入口
    # ------------------------------------------------------------------ #
    async def _downstream(self, d_reader: asyncio.StreamReader,
                          d_writer: asyncio.StreamWriter):
        try:
            while True:
                raw = await read_head(d_reader)
                if raw is None:
                    return
                start_line, headers = parse_head(raw)
                parts = start_line.split(b" ")
                method, target = parts[0].decode(), parts[1]
                hd = header_dict(headers)
                conn_hdr = hd.get("connection", b"").lower()
                keepalive = (b"keep-alive" in conn_hdr
                             or (b"close" not in conn_hdr))  # HTTP/1.1 默认 keep-alive

                # 短请求：正文整体读完再转发，保证连接 EOF 重试时请求可重放
                mode = request_body_mode(headers, method)
                body_reader = BodyReader(d_reader, mode)
                body = b""
                while not body_reader.eof:
                    body += await body_reader.read_some()

                status = await self._handle_request(
                    method, target, headers, body, d_reader, d_writer)
                if status is None or not keepalive:
                    return
        except (asyncio.IncompleteReadError, ProtocolError) as exc:
            log(f"[down ] 下游协议错误，断开：{exc!r}")
        except (ConnectionResetError, BrokenPipeError):
            pass
        finally:
            with contextlib.suppress(Exception):
                d_writer.close()

    # ------------------------------------------------------------------ #
    # 单请求：取连接 → 转发 → 流式回写 → 取消协调
    # ------------------------------------------------------------------ #
    async def _handle_request(self, method, target, headers, body,
                              d_reader, d_writer) -> Optional[int]:
        label = f"{method} {target.decode()}"
        conn: Optional[UpstreamConn] = None
        upstream_body: Optional[BodyReader] = None
        decision: Optional[Decision] = None

        try:
            conn = await self.pool.acquire()
            await self._send_request(conn, method, target, headers, body)
            status, resp_headers, upstream_body = await self._read_response_head(
                conn, method)
            await self._write_response_head(d_writer, status, resp_headers)

            reply_id = self._reply_id(resp_headers)
            is_chunked = upstream_body.mode == "chunked"
            # 下游断开哨兵：客户端 FIN 不会让阻塞在【上游读】上的转发循环
            # 自己醒来（上游可能永久停住）。哨兵返回一个在下游关闭时完成的
            # Future，与上游读竞速，保证取消被及时发现，且不消费任何字节。
            closed_fut = self._downstream_closed_future(d_reader)
            try:
                # 正常路径：逐帧转发，直到正文精确结束（eof）
                while not upstream_body.eof:
                    read_task = asyncio.create_task(upstream_body.read_some())
                    await asyncio.wait({read_task, closed_fut},
                                       return_when=asyncio.FIRST_COMPLETED)
                    # 关键判定：必须是【上游还没读完】且【下游已关闭】才算取消。
                    # 若上游 read 已完成（哪怕哨兵同一轮也完成），以数据为准，
                    # 避免响应正常结束的瞬间被误判成下游取消。
                    if closed_fut.done() and not read_task.done():
                        read_task.cancel()
                        with contextlib.suppress(Exception):
                            await read_task
                        raise asyncio.CancelledError
                    chunk = read_task.result()
                    if chunk:
                        if is_chunked:
                            # 上游的 chunk 分帧已被 BodyReader 解掉，这里给下游
                            # 重新封装成合法的 chunk 帧
                            d_writer.write(
                                f"{len(chunk):X}\r\n".encode() + chunk + b"\r\n")
                        else:
                            d_writer.write(chunk)
                        await d_writer.drain()

                if is_chunked:
                    # 上游的 0 终止块被 BodyReader 吞掉用于判定 eof，
                    # 必须给下游补发，否则下游的 chunked 解析永远到不了帧边界
                    d_writer.write(b"0\r\n\r\n")
                    await d_writer.drain()
            finally:
                self._remove_closed_future(d_reader, closed_fut)

            # 完整读完 → 连接停在帧边界，复用
            self.pool.release(conn)
            decision = Decision(label, reply_id, conn.cid, "REUSE",
                                "响应完整读到帧边界（eof），连接干净")
            self.stats.append(decision)
            log(f"[flow ] {label} reply#{reply_id} 连接#{conn.cid}: "
                f"REUSE —— {decision.reason}")
            return status

        except (ConnectionResetError, BrokenPipeError, asyncio.CancelledError) as exc:
            # 下游取消：读者已走，进入取消协调器决定 drain 还是 close。
            # 若是任务级 CancelledError，必须先 uncancel() 清掉待决取消，
            # 否则协调器里的每个 await（含 shield 内的 drain）都会被再次
            # 立即打断，受限预算根本没机会运行。
            if isinstance(exc, asyncio.CancelledError):
                asyncio.current_task().uncancel()
            decision = await self._coordinate_cancel(
                label, conn, upstream_body,
                cause=type(exc).__name__)
            self.stats.append(decision)
            return None
        except (asyncio.IncompleteReadError, ProtocolError) as exc:
            reason = f"上游分帧错误（连接停在帧中间）：{exc!r}"
            if conn is not None:
                self.pool.close(conn, reason)
            self.stats.append(Decision(label, None,
                                       conn.cid if conn else None,
                                       "CLOSE", reason))
            with contextlib.suppress(Exception):
                await self._send_simple(d_writer, 502, b"bad gateway\n")
            return 502
        except Exception as exc:  # 防御性兜底
            reason = f"未预期异常：{exc!r}"
            if conn is not None:
                self.pool.close(conn, reason)
            self.stats.append(Decision(label, None,
                                       conn.cid if conn else None,
                                       "CLOSE", reason))
            return None

    # ------------------------------------------------------------------ #
    # 取消协调器：drain（复用）还是 close
    # ------------------------------------------------------------------ #
    def _downstream_closed_future(self,
                                  d_reader: asyncio.StreamReader) -> "asyncio.Future":
        """创建一个在下游连接关闭（FIN/RST）时完成的 Future。

        不读取、不消费任何下游字节——这对 keep-alive 至关重要，否则会偷走
        流水线下一个请求的字节。对端 close()/发 FIN 时协议的 eof_received
        立即回调；RST/异常断连走 connection_lost。协议对象必须从
        transport.get_protocol() 取——StreamReader 本身没有 _protocol 属性。
        返回 (future, 钩子状态)，由 _remove_closed_future 负责清理。
        """
        protocol = d_reader._transport.get_protocol()
        fut = asyncio.get_running_loop().create_future()

        def signal(_exc=None):
            if not fut.done():
                fut.set_result(None)

        orig_eof = protocol.eof_received
        orig_lost = protocol.connection_lost

        def on_eof():
            signal()
            return orig_eof()

        def on_lost(exc):
            signal(exc)
            return orig_lost(exc)

        protocol.eof_received = on_eof
        protocol.connection_lost = on_lost
        fut._proxy_hooks = (protocol, on_eof, on_lost, orig_eof, orig_lost)
        if d_reader.at_eof() and not fut.done():
            fut.set_result(None)
        return fut

    def _remove_closed_future(self, d_reader: asyncio.StreamReader,
                              fut: "asyncio.Future"):
        """转发结束后还原协议钩子，仅当钩子仍是本次安装的版本。"""
        hooks = getattr(fut, "_proxy_hooks", None)
        if hooks is None:
            return
        protocol, on_eof, on_lost, orig_eof, orig_lost = hooks
        if protocol.eof_received is on_eof:
            protocol.eof_received = orig_eof
        if protocol.connection_lost is on_lost:
            protocol.connection_lost = orig_lost

    async def _coordinate_cancel(self, label, conn: Optional[UpstreamConn],
                                 body: Optional[BodyReader],
                                 cause: str) -> Decision:
        if conn is None:
            return Decision(label, None, None, "CLOSE", "上游连接尚未建立")
        if body is None:
            self.pool.close(conn, "响应头未读完，连接状态未知")
            return Decision(label, None, conn.cid, "CLOSE",
                            "响应头未读完，连接状态未知")
        if body.eof:
            self.pool.release(conn)
            return Decision(label, None, conn.cid, "REUSE",
                            "取消时正文已到帧边界")

        mode = body.mode
        remaining = body.remaining_estimate()

        # 决策一：定长正文且剩余量已知，超过字节预算——读一个字节都浪费，直接关
        if remaining is not None and remaining > self.drain_byte_budget:
            reason = (f"下游取消（{cause}）；定长正文还剩 {remaining}B "
                      f"> 字节预算 {self.drain_byte_budget}B，drain 代价大于新建，"
                      f"直接关闭")
            self.pool.close(conn, reason)
            return Decision(label, None, conn.cid, "CLOSE", reason)

        # 决策二：剩余量未知（chunked/close），或剩余量在预算内——尝试受限 drain
        if remaining is None:
            why = f"分帧={mode} 剩余量未知，尝试在预算内 drain"
        else:
            why = (f"定长正文还剩 {remaining}B ≤ 预算 "
                   f"{self.drain_byte_budget}B，接近结束，drain 后复用更划算")
        log(f"[cancel] {label} 连接#{conn.cid} 下游取消（{cause}）：{why}")
        # 关键：drain 跑在【独立后台任务】里，不隶属于当前下游请求协程。
        # 下游协程可能因客户端 FIN 被 asyncio 反复取消；若 drain 直接在本
        # 协程里 await，取消会穿透 shield 打断上游读取。独立任务只受预算约束，
        # 预算（字节/时间双限）保证它一定结束，不会泄漏。
        drain_task = asyncio.create_task(
            body.drain(self.drain_byte_budget, self.drain_time_budget))
        # 下游协程在客户端 FIN 后会被 asyncio 反复投递 CancelledError。
        # 这里把每一次取消都吸收掉（uncancel），持续等到【独立】drain 任务
        # 自行结束——预算（字节/时间双限）保证它必然结束，不会无限等待或泄漏。
        while not drain_task.done():
            try:
                # shield 让 drain_task 不随当前协程一起被取消
                await asyncio.shield(drain_task)
            except asyncio.CancelledError:
                # 吸收下游协程的取消，drain_task 仍在后台独立运行
                asyncio.current_task().uncancel()
                continue
            except Exception:
                # drain_task 以异常完成时 shield 会把异常重抛给这里；
                # 不在此处理，循环条件已为 done，跳出后统一用 result() 取
                break
        # 任务已 done，result() 同步返回，不再有 await 点，不会被取消打断
        try:
            drained = drain_task.result()
        except DrainBudgetExceeded as exc:
            reason = (f"drain 超预算（{exc.kind}，已排空 {exc.used}B），"
                      f"连接停在帧中间，绝不放回池中，关闭")
            self.pool.close(conn, reason)
            d = Decision(label, None, conn.cid, "CLOSE", reason,
                         drained=exc.used)
            log(f"[cancel] 连接#{conn.cid}: CLOSE —— {reason}")
            return d
        except (asyncio.IncompleteReadError, ProtocolError) as exc:
            reason = f"drain 中上游分帧断裂：{exc!r}"
            self.pool.close(conn, reason)
            return Decision(label, None, conn.cid, "CLOSE", reason)

        reason = (f"预算内 drain {drained}B 到帧边界（字节预算 "
                  f"{self.drain_byte_budget}B / 时间预算 "
                  f"{self.drain_time_budget}s），连接可复用")
        self.pool.release(conn)
        d = Decision(label, None, conn.cid, "REUSE", reason, drained=drained)
        log(f"[cancel] 连接#{conn.cid}: REUSE —— {reason}")
        return d

    # ------------------------------------------------------------------ #
    # 报文构造
    # ------------------------------------------------------------------ #
    async def _send_request(self, conn: UpstreamConn, method, target,
                            headers, body: bytes):
        # 绝对形式（http://host/path）统一转成 origin-form（/path?query）
        if target.startswith(b"http://") or target.startswith(b"https://"):
            u = urlsplit(target)
            origin_target = (u.path or "/").encode()
            if u.query:
                origin_target += b"?" + u.query.encode()
        else:
            origin_target = target
        w = conn.writer
        w.write(f"{method} {origin_target.decode()} HTTP/1.1\r\n".encode())
        host_seen = False
        for name, value in headers:
            if name in HOP_BY_HOP:
                continue  # 逐跳头部剥除，TE/CL 由我们重写
            if name == "host":
                host_seen = True
            w.write(f"{name}: ".encode() + value + b"\r\n")
        if not host_seen:
            w.write(b"host: " + self.upstream[0].encode()
                    + f":{self.upstream[1]}\r\n".encode())
        # 短请求已整体缓冲：统一改写成 Content-Length，分帧最简单
        w.write(f"content-length: {len(body)}\r\n".encode())
        w.write(b"connection: keep-alive\r\n\r\n")
        if body:
            w.write(body)
        await w.drain()

    async def _read_response_head(self, conn: UpstreamConn, method: str):
        raw = await read_head(conn.reader)
        if raw is None:
            raise asyncio.IncompleteReadError(b"", None)
        start_line, headers = parse_head(raw)
        status = int(start_line.split(b" ")[1])
        mode = response_body_mode(headers, method, status)

        def on_eof():
            pass

        body = BodyReader(conn.reader, mode, on_eof=on_eof)
        return status, headers, body

    async def _write_response_head(self, d_writer, status: int,
                                   resp_headers):
        reason = {200: "OK", 204: "No Content", 502: "Bad Gateway"}.get(
            status, "OK")
        d_writer.write(f"HTTP/1.1 {status} {reason}\r\n".encode())
        for name, value in resp_headers:
            if name in HOP_BY_HOP:
                # content-length / transfer-encoding 是响应分帧语义，必须原样
                # 保留（它们在 HOP_BY_HOP 集合里仅用于剥除请求侧的对应头，
                # 由代理自己重写请求）；真正逐跳的连接级头才剥除
                if name in ("transfer-encoding",):
                    d_writer.write(b"transfer-encoding: " + value + b"\r\n")
                continue
            d_writer.write(f"{name}: ".encode() + value + b"\r\n")
        d_writer.write(b"connection: keep-alive\r\n\r\n")
        await d_writer.drain()

    async def _send_simple(self, d_writer, status: int, payload: bytes):
        head = (f"HTTP/1.1 {status} Bad Gateway\r\n"
                f"content-length: {len(payload)}\r\n"
                "connection: close\r\n\r\n").encode()
        d_writer.write(head + payload)
        await d_writer.drain()

    @staticmethod
    def _reply_id(headers) -> Optional[int]:
        for name, value in headers:
            if name == "x-reply-id":
                return int(value)
        return None


def log(msg: str):
    print(f"{time.strftime('%H:%M:%S')} {msg}", flush=True)
