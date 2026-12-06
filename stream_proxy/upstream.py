"""故意“停在帧中间”的上游。

行为开关全部由查询参数控制，便于重放：
  /small?n=N            128B 小正文，Content-Length
  /large?n=N            N 字节正文，每写一块就 sleep，制造真实流式节奏
  /cl-stall?n=N&at=K    定长正文写到 K 字节后永久停住（停在 length 帧中间）
  /chunk-stall?n=N&at=K chunked 编码，at 字节落在某个 chunk 内部时永久停住
                        （TCP 里只剩半截 chunk，连 chunk 边界都没到）
  /chunk?n=N            完整 chunked 正文，每个 chunk 之间 sleep
  /echo                 回显请求正文，验证 POST 转发
  /metrics              连接创建/关闭计数

每条 TCP 连接都带递增的 x-upstream-conn 头：代理是否复用连接，看两次响应的
连接号是否相同即可。
"""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass
from urllib.parse import parse_qs, urlsplit

from framing import parse_head, read_head, BodyReader, request_body_mode

CHUNK = 4096


@dataclass
class UpstreamStats:
    created: int = 0
    closed: int = 0
    requests: int = 0
    next_reply: int = 0


class Upstream:
    def __init__(self, host: str = "127.0.0.1", port: int = 0):
        self.host, self.port = host, port
        self.stats = UpstreamStats()
        self._server = None
        self._next_cid = 0

    async def start(self):
        self._server = await asyncio.start_server(self._conn, self.host,
                                                  self.port)
        self.host, self.port = self._server.sockets[0].getsockname()
        return self.host, self.port

    async def serve_forever(self):
        async with self._server:
            await self._server.serve_forever()

    def close(self):
        self._server.close()

    # ------------------------------------------------------------------ #
    async def _conn(self, reader, writer):
        self._next_cid += 1
        cid = self._next_cid
        self.stats.created += 1
        peer = writer.get_extra_info("peername")
        print(f"{time.strftime('%H:%M:%S')} [up   ] 接受连接 #{cid} {peer}",
              flush=True)
        try:
            while True:
                raw = await read_head(reader)
                if raw is None:  # 干净 EOF
                    break
                start_line, headers = parse_head(raw)
                method, target = start_line.split(b" ")[:2]
                self.stats.requests += 1
                self.stats.next_reply += 1
                rid = self.stats.next_reply

                # 短请求正文读完（复用帧解析层）
                mode = request_body_mode(headers, method.decode())
                br = BodyReader(reader, mode)
                req_body = b""
                while not br.eof:
                    req_body += await br.read_some()

                keep = await self._route(method.decode(), target, rid, cid,
                                         req_body, writer)
                if not keep:
                    break
        except (asyncio.IncompleteReadError, ConnectionResetError,
                BrokenPipeError):
            pass
        except Exception as exc:  # noqa: BLE001 - 测试桩，打印即可
            print(f"[up   ] 连接 #{cid} 异常：{exc!r}", flush=True)
        finally:
            self.stats.closed += 1
            writer.close()
            print(f"[up   ] 关闭连接 #{cid}（累计创建 {self.stats.created}，"
                  f"关闭 {self.stats.closed}）", flush=True)

    # ------------------------------------------------------------------ #
    async def _route(self, method, target, rid, cid, req_body, writer) -> bool:
        if isinstance(target, bytes):
            target = target.decode("latin1")
        u = urlsplit(target)
        q = {k: v[0] for k, v in parse_qs(u.query).items()}
        n = int(q.get("n", "8"))
        path = u.path

        if path == "/metrics":
            payload = (f"created={self.stats.created}\n"
                       f"closed={self.stats.closed}\n"
                       f"requests={self.stats.requests}\n").encode()
            await self._head(writer, rid, cid, "length", len(payload))
            writer.write(payload)
            await writer.drain()
            return True

        if path == "/echo":
            payload = b"echo:" + req_body
            await self._head(writer, rid, cid, "length", len(payload))
            writer.write(payload)
            await writer.drain()
            return True

        marker = f"<<REPLY-{rid:03d}>>".encode()
        # 正文由重复 marker 构成，下游可精确校验有没有读到别人的响应；
        # 向上取整保证实际长度 >= n，再截断到恰好 n
        repeats = (n + len(marker) - 1) // len(marker)
        body = (marker * repeats)[:n]

        if path == "/large":
            delay = float(q.get("delay", "0.002"))
            await self._head(writer, rid, cid, "length", n)
            await self._paced_write(writer, body, delay)
            return True

        if path == "/small":
            await self._head(writer, rid, cid, "length", n)
            writer.write(body)
            await writer.drain()
            return True

        if path == "/chunk":
            await self._head(writer, rid, cid, "chunked")
            await self._paced_chunks(writer, body, stall_at=None)
            return True

        if path == "/cl-stall":
            at = int(q.get("at", str(n // 2)))
            await self._head(writer, rid, cid, "length", n)
            await self._paced_write(writer, body[:at])
            print(f"[up   ] 连接 #{cid} reply#{rid}: 定长帧写了 {at}B 后"
                  f"永久停住（共 {n}B）", flush=True)
            await self._stall_forever(writer)
            return False  # 停住期间连接关闭后本循环也结束

        if path == "/chunk-stall":
            at = int(q.get("at", str(n // 2)))
            await self._head(writer, rid, cid, "chunked")
            await self._paced_chunks(writer, body, stall_at=at)
            return False

        await self._head(writer, rid, cid, "length", len(b"not found\n"))
        writer.write(b"not found\n")
        await writer.drain()
        return True

    # ------------------------------------------------------------------ #
    async def _head(self, writer, rid: int, cid: int, framing: str,
                    length: int = 0):
        lines = [b"HTTP/1.1 200 OK",
                 f"x-reply-id: {rid}".encode(),
                 f"x-upstream-conn: {cid}".encode(),
                 b"x-framing: " + framing.encode()]
        if framing == "chunked":
            lines.append(b"transfer-encoding: chunked")
        else:
            lines.append(f"content-length: {length}".encode())
        writer.write(b"\r\n".join(lines) + b"\r\n\r\n")
        await writer.drain()

    async def _paced_write(self, writer, body: bytes, delay: float = 0.002):
        for i in range(0, len(body), CHUNK):
            writer.write(body[i:i + CHUNK])
            await writer.drain()
            await asyncio.sleep(delay)

    async def _paced_chunks(self, writer, body: bytes,
                            stall_at: "int | None"):
        sent = 0
        i = 0
        while i < len(body):
            piece = body[i:i + CHUNK]
            writer.write(f"{len(piece):X}\r\n".encode() + piece + b"\r\n")
            await writer.drain()
            sent += len(piece)
            i += len(piece)
            if stall_at is not None and sent >= stall_at:
                # 关键：只写了半截 chunk 数据就停，chunk 尾部 CRLF 和后续
                # chunk 全部不发——连接停在 chunk 帧的正中间
                print(f"[up   ] chunked 已写 {sent}B（半截 chunk）后永久"
                      f"停住，未发 chunk 边界", flush=True)
                await self._stall_forever(writer)
                return
            await asyncio.sleep(0.002)
        writer.write(b"0\r\n\r\n")  # 正常结束块 + 空 trailer
        await writer.drain()

    async def _stall_forever(self, writer):
        try:
            # 保持写半区打开、永不发数据；对端关闭时写 drain 会抛错退出
            while True:
                await asyncio.sleep(3600)
                writer.write(b"")
                await writer.drain()
        except (ConnectionResetError, BrokenPipeError,
                asyncio.CancelledError):
            pass
