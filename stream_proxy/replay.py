"""短请求重放：验证复用/关闭决策与“第二请求读不到前一份响应”。

通过代理依次发起一组请求，部分请求在读到一半时取消。每一步都断言：
  1. 上游连接号与代理决策一致（复用=同号，关闭后新建=换号）；
  2. 每个响应正文里的 <<REPLY-nnn>> 标记全部属于当前响应，且完整读取时
     长度精确等于声明长度——证明帧边界正确，没有前一份响应的残字节；
  3. 每个响应的第一个字节就是新报文的 HTTP/1.1 状态行。
"""

from __future__ import annotations

import asyncio
import os
import re
import sys

# -I 隔离模式不自动加入脚本目录，入口处基于 __file__ 显式引导
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from framing import BodyReader, parse_head, read_head, response_body_mode, header_dict
from proxy import Proxy, log
from upstream import Upstream

MARKER_RE = re.compile(rb"<<REPLY-(\d{3})>>")
DRAIN_BYTE_BUDGET = 64 * 1024
DRAIN_TIME_BUDGET = 0.8


# ---------------------------------------------------------------------- #
# 原始 TCP 客户端工具
# ---------------------------------------------------------------------- #
async def open_conn(host, port):
    return await asyncio.open_connection(host, port)


def write_request(writer, method: str, target: str, body: bytes = b""):
    head = (f"{method} {target} HTTP/1.1\r\n"
            f"host: test.local\r\n"
            f"connection: keep-alive\r\n")
    if body:
        head += f"content-length: {len(body)}\r\n"
    writer.write(head.encode() + b"\r\n" + body)


async def read_full_response(reader):
    """完整读到帧边界，返回 (起始行, 头部, 正文, 原始首块)。"""
    raw_head = await read_head(reader)
    start_line, headers = parse_head(raw_head)
    status = int(start_line.split(b" ")[1])
    mode = response_body_mode(headers, "GET", status)
    br = BodyReader(reader, mode)
    chunks = []
    while not br.eof:
        chunks.append(await br.read_some())
    return start_line, headers, b"".join(chunks), raw_head


async def read_then_cancel(reader, writer, want_bytes: int):
    """读响应头 + 至多 want_bytes 正文后立刻关闭下游连接（模拟取消）。"""
    raw_head = await read_head(reader)
    start_line, headers = parse_head(raw_head)
    status = int(start_line.split(b" ")[1])
    mode = response_body_mode(headers, "GET", status)
    br = BodyReader(reader, mode)
    got = 0
    while got < want_bytes and not br.eof:
        data = await br.read_some()
        got += len(data)
    writer.close()  # 下游取消：直接关连接
    return status, headers, got


def reply_id(headers):
    return int(header_dict(headers)["x-reply-id"])


def upstream_cid(headers):
    return int(header_dict(headers)["x-upstream-conn"])


def check_purity(body: bytes, expected_rid: int, expected_len: int | None):
    """响应纯净度校验：标记只属于本响应；长度精确（完整读取时）。

    标记集为空是合法的（正文结尾的半截 marker 不构成完整标记），
    关键是【不得出现任何属于其他响应的标记】。
    """
    ids = {int(m) for m in MARKER_RE.findall(body)}
    assert not (ids - {expected_rid}), (
        f"响应 #{expected_rid} 混入了其他响应的标记: {ids - {expected_rid}}")
    if expected_len is not None:
        assert len(body) == expected_len, (
            f"响应 #{expected_rid} 长度 {len(body)} != 声明 {expected_len}")
    return ids


async def wait_decision(proxy: Proxy, count: int):
    for _ in range(200):
        if len(proxy.stats) >= count:
            return proxy.stats[count - 1]
        await asyncio.sleep(0.02)
    raise TimeoutError("代理迟迟没有产出决策记录")


# ---------------------------------------------------------------------- #
# 重放场景
# ---------------------------------------------------------------------- #
async def run() -> int:
    upstream = Upstream()
    await upstream.start()
    proxy = Proxy(upstream_addr := (upstream.host, upstream.port),
                  drain_byte_budget=DRAIN_BYTE_BUDGET,
                  drain_time_budget=DRAIN_TIME_BUDGET)
    phost, pport = await proxy.start()
    log(f"[test ] 上游 {upstream.host}:{upstream.port}，代理 {phost}:{pport}")
    log(f"[test ] 取消预算 = {DRAIN_BYTE_BUDGET}B / {DRAIN_TIME_BUDGET}s\n")

    failures = []
    expected_cid = None
    expected_rid = 0
    decisions_seen = 0

    def expect(cond, msg):
        if cond:
            log(f"[assert] OK  {msg}")
        else:
            failures.append(msg)
            log(f"[assert] FAIL {msg}")

    try:
        # --- S1/S2：同一条下游 keep-alive 连接上两个完整请求 -------------
        r, w = await open_conn(phost, pport)
        write_request(w, "GET", "/small?n=4096")
        line, headers, body, raw = await read_full_response(r)
        expected_rid += 1
        rid, cid = reply_id(headers), upstream_cid(headers)
        expected_cid = cid
        expect(raw.startswith(b"HTTP/1.1 200"), "S1 首字节即新响应状态行")
        check_purity(body, rid, 4096)
        expect(rid == expected_rid, f"S1 reply 序号 {rid}")
        d = await wait_decision(proxy, 1)
        expect(d.action == "REUSE", "S1 完整读取 → 复用")

        write_request(w, "GET", "/chunk?n=20000")
        line, headers, body, raw = await read_full_response(r)
        expected_rid += 1
        rid2, cid2 = reply_id(headers), upstream_cid(headers)
        expect(raw.startswith(b"HTTP/1.1 200"), "S2 下游复用连接，第二响应从头开始")
        check_purity(body, rid2, 20000)
        expect(cid2 == cid, f"S2 上游连接复用（#{cid} → #{cid2}）")
        d = await wait_decision(proxy, 2)
        expect(d.action == "REUSE", "S2 chunked 完整读取 → 复用")
        w.close()

        # --- S3：大响应中途取消，剩余远超预算 → 立即关闭 ------------------
        r, w = await open_conn(phost, pport)
        write_request(w, "GET", "/large?n=2097152")
        status, headers, got = await read_then_cancel(r, w, 64 * 1024)
        expected_rid += 1
        expect(reply_id(headers) == expected_rid, "S3 reply 序号正确")
        d = await wait_decision(proxy, 3)
        expect(d.action == "CLOSE" and "字节预算" in d.reason,
               "S3 剩余 2MB 超字节预算 → 直接关闭，不 drain")
        expect(upstream_cid(headers) == expected_cid, "S3 用的是被复用的旧连接")

        # --- S4：接近结束才取消，剩余在预算内 → drain 后复用 --------------
        # 慢节奏（每 4KB 停 15ms）保证取消时上游确实还没发完，真正走 drain 路径
        r, w = await open_conn(phost, pport)
        write_request(w, "GET", "/large?n=102400&delay=0.015")  # 100KB
        status, headers, got = await read_then_cancel(r, w, 60 * 1024)
        expected_rid += 1
        rid_s4 = reply_id(headers)
        cid_s4 = upstream_cid(headers)
        expect(cid_s4 != expected_cid, f"S4 池空，新建连接 #{cid_s4}")
        d = await wait_decision(proxy, 4)
        expect(d.action == "REUSE" and d.drained > 0,
               f"S4 接近结束取消，预算内 drain {d.drained}B → 复用")
        expected_cid = cid_s4

        # --- S5：chunked 停在 chunk 中间，drain 撞【时间预算】→ 关闭 ------
        # 上游只发 8KB 就永久停在半截 chunk：代理很快排空缓冲后阻塞等数据，
        # 字节预算根本用不完，是 0.8s 时间预算先到——专门验证时间这条路
        r, w = await open_conn(phost, pport)
        t5 = asyncio.get_running_loop().time()
        write_request(w, "GET", "/chunk-stall?n=262144&at=8192")
        status, headers, got = await read_then_cancel(r, w, 4096)
        expected_rid += 1
        expect(upstream_cid(headers) == expected_cid, "S5 复用 S4 归还的连接")
        d = await wait_decision(proxy, 5)
        s5_elapsed = asyncio.get_running_loop().time() - t5
        expect(d.action == "CLOSE" and "time" in d.reason,
               "S5 上游停在 chunk 中间，缓冲排空后等不到数据 → 时间预算耗尽关闭")
        expect(s5_elapsed >= DRAIN_TIME_BUDGET * 0.8,
               f"S5 决策耗时 {s5_elapsed:.2f}s ≈ 时间预算 {DRAIN_TIME_BUDGET}s")
        t0 = asyncio.get_running_loop().time()

        # --- S6：定长帧中间停住，剩余已知且超预算 → 立即关闭（不等待） ----
        r, w = await open_conn(phost, pport)
        write_request(w, "GET", "/cl-stall?n=131072&at=61440")
        status, headers, got = await read_then_cancel(r, w, 16 * 1024)
        expected_rid += 1
        cid_s6 = upstream_cid(headers)
        expect(cid_s6 != expected_cid, f"S6 新建连接 #{cid_s6}")
        d = await wait_decision(proxy, 6)
        elapsed = asyncio.get_running_loop().time() - t0
        expect(d.action == "CLOSE" and "字节预算" in d.reason,
               "S6 定长剩余 112KB 超预算，无需等待立即关闭")
        expect(elapsed < DRAIN_TIME_BUDGET / 2,
               f"S6 决策耗时 {elapsed:.3f}s，证明没有傻等时间预算")
        expected_cid = cid_s6

        # --- S7：chunked 临近结束取消，未知剩余量但 drain 很快 → 复用 ------
        r, w = await open_conn(phost, pport)
        write_request(w, "GET", "/chunk?n=65536")
        status, headers, got = await read_then_cancel(r, w, 48 * 1024)
        expected_rid += 1
        cid_s7 = upstream_cid(headers)
        expect(cid_s7 != expected_cid, f"S7 新建连接 #{cid_s7}")
        d = await wait_decision(proxy, 7)
        expect(d.action == "REUSE", "S7 chunked 临近结束，drain 到 0 块 → 复用")
        expected_cid = cid_s7

        # --- S8：POST 短请求 + 再跟一个 GET，验证正文转发与连接复用 --------
        r, w = await open_conn(phost, pport)
        payload = b"ping-" * 1000
        write_request(w, "POST", "/echo", payload)
        line, headers, body, raw = await read_full_response(r)
        expected_rid += 1
        expect(body == b"echo:" + payload, "S8 POST 正文完整转发并回显")
        expect(upstream_cid(headers) == expected_cid, "S8 复用 S7 的连接")
        d = await wait_decision(proxy, 8)
        expect(d.action == "REUSE", "S8 → 复用")

        write_request(w, "GET", "/small?n=128")
        line, headers, body, raw = await read_full_response(r)
        expected_rid += 1
        check_purity(body, reply_id(headers), 128)
        expect(raw.startswith(b"HTTP/1.1 200"),
               "S8 后续 GET 响应干净，没有 echo 响应残留")
        expect(upstream_cid(headers) == expected_cid, "同一条上游连接连续复用")
        w.close()

        # --- 全局指标 ------------------------------------------------------
        await asyncio.sleep(0.3)  # 等关闭信号传到上游
        r, w = await open_conn(phost, pport)
        write_request(w, "GET", "/metrics")
        _, _, metrics_body, _ = await read_full_response(r)
        w.close()
        metrics = dict(
            line.split(b"=", 1) for line in metrics_body.strip().split(b"\n"))
        created = int(metrics[b"created"])
        log(f"[test ] 上游指标：{metrics_body.decode().strip()}")
        expect(created == 4, f"全链路只新建 4 条上游连接（实际 {created}）")
        expect(proxy.pool.closed_by_proxy == 3,
               f"代理主动关闭 3 条（S3/S5/S6，实际 {proxy.pool.closed_by_proxy}）")
        reuse_n = sum(1 for x in proxy.stats if x.action == "REUSE")
        close_n = sum(1 for x in proxy.stats if x.action == "CLOSE")
        expect(reuse_n == 7 and close_n == 3,
               f"决策统计 REUSE={reuse_n} CLOSE={close_n}")

    finally:
        proxy._server.close()
        await proxy.aclose()
        upstream.close()
        await asyncio.sleep(0.2)

    # ------------------------------------------------------------------ #
    print("\n" + "=" * 78)
    print("连接去向决策表（复用/关闭原因）")
    print("=" * 78)
    for i, d in enumerate(proxy.stats, 1):
        print(f"{i}. {d.label:<32} 连接#{d.cid}  {d.action:<5} "
              f"drained={d.drained}B")
        print(f"   原因: {d.reason}")
    print("=" * 78)

    if failures:
        print(f"\n{len(failures)} 项断言失败：")
        for f in failures:
            print(" -", f)
        return 1
    print("\n全部断言通过：")
    print(" * 每个响应只含本响应的 <<REPLY-nnn>> 标记，长度精确，状态行从头开始")
    print(" * 所有复用都发生在帧边界（BodyReader.eof）；帧中间的连接一律关闭")
    print(" * 第二个请求从未读到前一份响应的任何字节")
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(run()))
