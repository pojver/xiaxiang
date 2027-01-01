#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
信号前线 · 局域网联机服务器（电脑端本地联机文件）
====================================================
零第三方依赖：只用 Python 标准库（asyncio），Python 3.8+ 即可运行。

它做三件事：
  1. 把优化版游戏网页通过 HTTP 发布到局域网：电脑/手机浏览器打开
     http://<本机IP>:8765/ 就能玩（不需要传文件，APK 里也能直接连）。
  2. 提供 WebSocket 房间信令服务（/ws）：创建房间 → 得到 4 位房间码 →
     对方输入房间码加入 → 服务器自动帮两边交换 WebRTC 握手码。
     棋局数据本身走 WebRTC DataChannel 点对点直传（和原来"局域网联机"
     的邀请码模式是同一套通道，只是握手不用再复制粘贴）。
  3. 附带聊天/心跳与房间清理；服务端不保存、不转发棋局内容。

用法：
  python sf_lan_server.py                 # 默认 0.0.0.0:8765，自动打开浏览器
  python sf_lan_server.py --port 9000 --no-open
  python sf_lan_server.py --html "C:/path/to/信号前线.html"
"""
import argparse
import asyncio
import base64
import hashlib
import json
import os
import secrets
import socket
import struct
import sys
import time
import webbrowser

WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
ROOM_ALPHABET = "ABCDEFGHJKMNPQRSTUVWXYZ23456789"  # 去掉 0/O/1/I/L 等易混字符
PROTO_VERSION = 1


# --------------------------------------------------------------------------
# 小工具
# --------------------------------------------------------------------------
def find_default_html():
    """在脚本目录（以及上一级目录）里找优化版游戏 HTML。"""
    here = os.path.dirname(os.path.abspath(__file__))
    cands = []
    for d in (here, os.path.dirname(here)):
        try:
            for fn in os.listdir(d):
                if fn.lower().endswith((".html", ".htm")):
                    cands.append(os.path.join(d, fn))
        except OSError:
            pass
    if not cands:
        return ""
    # 优先选名字里带“联机/优化/信号前线”的
    def score(p):
        n = os.path.basename(p)
        s = 0
        if "联机" in n or "优化" in n:
            s += 4
        if "信号前线" in n:
            s += 2
        if "perf" in n.lower() or "lan" in n.lower():
            s += 1
        return s
    cands.sort(key=score, reverse=True)
    return cands[0]


def lan_ips():
    """尽量列出本机在局域网里的 IPv4 地址。"""
    ips = []
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            s.connect(("10.255.255.255", 1))
            ips.append(s.getsockname()[0])
        except OSError:
            pass
        finally:
            s.close()
    except OSError:
        pass
    try:
        for info in socket.getaddrinfo(socket.gethostname(), None, socket.AF_INET):
            ip = info[4][0]
            if ip not in ips and not ip.startswith("127."):
                ips.append(ip)
    except OSError:
        pass
    if "127.0.0.1" not in ips:
        ips.append("127.0.0.1")
    return ips


def new_room_code(rooms):
    for _ in range(200):
        code = "".join(secrets.choice(ROOM_ALPHABET) for _ in range(4))
        if code not in rooms:
            return code
    raise RuntimeError("无法分配房间码")


# --------------------------------------------------------------------------
# WebSocket 极简实现（RFC 6455，仅服务端需要的能力：文本/二进制/分片/控制帧）
# --------------------------------------------------------------------------
class WSClosed(Exception):
    pass


async def ws_read_frame(reader):
    """返回 (fin, opcode, payload)."""
    try:
        head = await reader.readexactly(2)
    except (asyncio.IncompleteReadError, ConnectionError):
        raise WSClosed()
    b1, b2 = head[0], head[1]
    fin = bool(b1 & 0x80)
    opcode = b1 & 0x0F
    masked = bool(b2 & 0x80)
    ln = b2 & 0x7F
    if ln == 126:
        ln = struct.unpack("!H", await reader.readexactly(2))[0]
    elif ln == 127:
        ln = struct.unpack("!Q", await reader.readexactly(8))[0]
    if ln > 4 * 1024 * 1024:
        raise WSClosed()
    mask = await reader.readexactly(4) if masked else b"\x00\x00\x00\x00"
    data = bytearray(await reader.readexactly(ln)) if ln else bytearray()
    if masked and ln:
        for i in range(ln):
            data[i] ^= mask[i & 3]
    return fin, opcode, bytes(data)


def ws_build_frame(opcode, payload=b""):
    if isinstance(payload, str):
        payload = payload.encode("utf-8")
    n = len(payload)
    head = bytearray([0x80 | (opcode & 0x0F)])
    if n < 126:
        head.append(n)
    elif n < 65536:
        head.append(126)
        head += struct.pack("!H", n)
    else:
        head.append(127)
        head += struct.pack("!Q", n)
    return bytes(head) + payload


async def ws_send(writer, lock, obj):
    """发送 JSON 文本帧（带写锁，避免并发写花帧）。"""
    raw = json.dumps(obj, ensure_ascii=False, separators=(",", ":"))
    async with lock:
        writer.write(ws_build_frame(0x1, raw))
        try:
            await writer.drain()
        except ConnectionError:
            raise WSClosed()


# --------------------------------------------------------------------------
# 房间与连接
# --------------------------------------------------------------------------
class Client:
    def __init__(self, writer, reader):
        self.writer = writer
        self.reader = reader
        self.lock = asyncio.Lock()
        self.room = None
        self.role = None  # 'host' | 'guest'
        self.alive = True
        self.name = ""

    async def send(self, obj):
        if not self.alive:
            return
        try:
            await ws_send(self.writer, self.lock, obj)
        except (WSClosed, ConnectionError, RuntimeError):
            self.alive = False
            raise WSClosed()

    async def close(self):
        self.alive = False
        try:
            self.writer.close()
        except Exception:
            pass


class Room:
    def __init__(self, code):
        self.code = code
        self.host = None
        self.guest = None
        self.created = time.time()
        self.guest_joins = 0

    def peer_of(self, c):
        return self.guest if c is self.host else self.host


class Hub:
    def __init__(self, html_path):
        self.rooms = {}
        self.html_path = html_path
        self.started = time.time()

    # ---------- 房间操作 ----------
    def leave_room(self, c, notify=True, reason="left"):
        room = c.room
        if not room:
            return
        c.room = None
        old_role = c.role
        c.role = None
        peer = room.guest if old_role == "host" else room.host
        if old_role == "host":
            room.host = None
            # 房主走了：房间直接解散，通知客人
            if room.guest:
                g = room.guest
                room.guest = None
                g.room = None
                g.role = None
                if notify:
                    asyncio.ensure_future(self._safe_send(g, {"t": "peer", "event": "closed", "reason": "房主已离开，房间解散"}))
            self.rooms.pop(room.code, None)
        else:
            room.guest = None
            if notify and peer:
                asyncio.ensure_future(self._safe_send(peer, {"t": "peer", "event": "left", "reason": "对方已离开房间"}))

    async def _safe_send(self, c, obj):
        try:
            await c.send(obj)
        except WSClosed:
            pass

    async def handle(self, c, msg):
        t = msg.get("t")
        if t == "ping":
            await c.send({"t": "pong", "ts": msg.get("ts", 0)})
        elif t == "create":
            if c.room:
                self.leave_room(c)
            code = new_room_code(self.rooms)
            room = Room(code)
            room.host = c
            c.room = room
            c.role = "host"
            self.rooms[code] = room
            await c.send({"t": "room", "code": code, "role": "host", "v": PROTO_VERSION})
            log(f"房间 {code} 已创建（房主 {c.name or '?'}），当前房间数 {len(self.rooms)}")
        elif t == "join":
            code = str(msg.get("code", "")).strip().upper()
            room = self.rooms.get(code)
            if not room or not room.host:
                await c.send({"t": "error", "msg": "房间不存在或已解散，请核对房间码"})
                return
            if room.guest and room.guest is not c:
                await c.send({"t": "error", "msg": "这个房间已经有另一位玩家了"})
                return
            if c.room:
                self.leave_room(c)
            room.guest = c
            room.guest_joins += 1
            c.room = room
            c.role = "guest"
            await c.send({"t": "joined", "code": code, "role": "guest", "v": PROTO_VERSION})
            await self._safe_send(room.host, {"t": "peer", "event": "joined"})
            log(f"玩家 {c.name or '?'} 加入房间 {code}（自动握手开始）")
        elif t == "signal":
            room = c.room
            if not room:
                return
            peer = room.peer_of(c)
            if peer:
                await self._safe_send(peer, {"t": "signal", "data": msg.get("data"), "from": c.role})
        elif t == "leave":
            self.leave_room(c)
            await c.send({"t": "bye"})
        elif t == "who":
            await c.send({"t": "who", "role": c.role, "room": c.room.code if c.room else None})


def log(msg):
    line = time.strftime("[%H:%M:%S] ") + msg
    try:
        print(line, flush=True)
    except Exception:
        pass


# --------------------------------------------------------------------------
# HTTP + WS 服务
# --------------------------------------------------------------------------
STATUS_TEXT = {
    200: "OK", 101: "Switching Protocols", 204: "No Content",
    400: "Bad Request", 403: "Forbidden", 404: "Not Found", 405: "Method Not Allowed",
    426: "Upgrade Required", 500: "Internal Server Error",
}


async def http_reply(writer, status, body=b"", ctype="text/plain; charset=utf-8", extra=None):
    if isinstance(body, str):
        body = body.encode("utf-8")
    head = [
        f"HTTP/1.1 {status} {STATUS_TEXT.get(status, 'OK')}",
        f"Content-Type: {ctype}",
        f"Content-Length: {len(body)}",
        "Cache-Control: no-store, no-cache, must-revalidate",
        "Connection: close",
    ]
    if extra:
        head.extend(extra)
    writer.write(("\r\n".join(head) + "\r\n\r\n").encode("latin-1") + body)
    try:
        await writer.drain()
    except ConnectionError:
        pass


async def handle_conn(reader, writer, hub, port):
    peer = writer.get_extra_info("peername") or ("?", 0)
    try:
        try:
            head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), timeout=15)
        except (asyncio.IncompleteReadError, asyncio.LimitOverrunError, asyncio.TimeoutError, ConnectionError):
            return
        try:
            text = head.decode("latin-1")
        except Exception:
            return
        lines = text.split("\r\n")
        parts = lines[0].split(" ")
        if len(parts) < 2:
            return
        method, target = parts[0].upper(), parts[1]
        headers = {}
        for ln in lines[1:]:
            if ":" in ln:
                k, v = ln.split(":", 1)
                headers[k.strip().lower()] = v.strip()
        path = target.split("?", 1)[0]

        # ---------------- WebSocket 升级 ----------------
        if path == "/ws":
            key = headers.get("sec-websocket-key", "")
            upg = headers.get("upgrade", "").lower()
            if upg != "websocket" or not key:
                await http_reply(writer, 426, "需要 WebSocket 升级")
                return
            accept = base64.b64encode(hashlib.sha1((key + WS_GUID).encode("ascii")).digest()).decode("ascii")
            writer.write((
                "HTTP/1.1 101 Switching Protocols\r\n"
                "Upgrade: websocket\r\n"
                "Connection: Upgrade\r\n"
                f"Sec-WebSocket-Accept: {accept}\r\n\r\n"
            ).encode("latin-1"))
            await writer.drain()
            await ws_session(reader, writer, hub, peer)
            return

        # ---------------- 普通 HTTP ----------------
        if method not in ("GET", "HEAD"):
            await http_reply(writer, 405, "只支持 GET")
            return

        if path in ("/", "/index.html", "/game.html", "/lan"):
            if not hub.html_path or not os.path.isfile(hub.html_path):
                await http_reply(writer, 404, "找不到游戏 HTML 文件。请用 --html 指定路径，或把本脚本和游戏 HTML 放在同一目录。")
                return
            try:
                with open(hub.html_path, "rb") as f:
                    data = f.read()
            except OSError as e:
                await http_reply(writer, 500, f"读取游戏文件失败：{e}")
                return
            if method == "HEAD":
                await http_reply(writer, 200, b"", "text/html; charset=utf-8", extra=[f"X-SF-File-Size: {len(data)}"])
            else:
                await http_reply(writer, 200, data, "text/html; charset=utf-8")
            return

        if path == "/api/info":
            info = {
                "name": "信号前线 LAN 服务器", "proto": PROTO_VERSION,
                "rooms": len(hub.rooms), "uptime": int(time.time() - hub.started),
                "html": os.path.basename(hub.html_path) if hub.html_path else None,
                "htmlBytes": os.path.getsize(hub.html_path) if hub.html_path and os.path.isfile(hub.html_path) else 0,
            }
            await http_reply(writer, 200, json.dumps(info, ensure_ascii=False), "application/json; charset=utf-8")
            return

        if path == "/favicon.ico":
            await http_reply(writer, 204, b"", "image/x-icon")
            return

        await http_reply(writer, 404, "404 Not Found")
    except (ConnectionError, WSClosed):
        pass
    except Exception as e:  # 单个连接出错不能拖垮整个服务
        try:
            log(f"连接异常 {peer}: {e!r}")
        except Exception:
            pass
    finally:
        try:
            writer.close()
        except Exception:
            pass


async def ws_session(reader, writer, hub, peer):
    c = Client(writer, reader)
    c.name = f"{peer[0]}:{peer[1]}"
    try:
        await c.send({"t": "hello", "name": "信号前线 LAN 服务器", "proto": PROTO_VERSION, "rooms": len(hub.rooms)})
    except WSClosed:
        return
    frag = bytearray()
    frag_op = 0
    try:
        while True:
            fin, opcode, payload = await ws_read_frame(reader)
            if opcode == 0x8:  # close
                try:
                    async with c.lock:
                        writer.write(ws_build_frame(0x8, payload[:2]))
                        await writer.drain()
                except Exception:
                    pass
                break
            if opcode == 0x9:  # ping -> pong
                async with c.lock:
                    writer.write(ws_build_frame(0xA, payload))
                    await writer.drain()
                continue
            if opcode == 0xA:  # pong
                continue
            if opcode in (0x1, 0x2):
                frag = bytearray(payload)
                frag_op = opcode
            elif opcode == 0x0:
                frag += payload
            else:
                continue
            if not fin:
                continue
            data = bytes(frag)
            frag = bytearray()
            if frag_op != 0x1:
                continue
            try:
                msg = json.loads(data.decode("utf-8"))
            except Exception:
                continue
            if not isinstance(msg, dict):
                continue
            try:
                await hub.handle(c, msg)
            except WSClosed:
                break
            except Exception as e:
                log(f"处理消息出错: {e!r}")
    except (WSClosed, ConnectionError, asyncio.IncompleteReadError):
        pass
    finally:
        c.alive = False
        try:
            hub.leave_room(c)
        except Exception:
            pass
        try:
            writer.close()
        except Exception:
            pass


async def amain(args):
    html = args.html or find_default_html()
    if html:
        html = os.path.abspath(html)
        if not os.path.isfile(html):
            log(f"⚠ 找不到 HTML 文件：{html}")
            html = ""
    if not html:
        log("⚠ 未找到游戏 HTML —— 服务器仍会运行，但首页会提示缺文件。可用 --html 指定。")
    hub = Hub(html)
    port = args.port
    server = None
    for p in range(port, port + 20):
        try:
            server = await asyncio.start_server(lambda r, w: handle_conn(r, w, hub, p), args.host, p, reuse_address=True)
            port = p
            break
        except OSError as e:
            if p == port + 19:
                log(f"无法监听端口：{e}")
                return 1
            log(f"端口 {p} 被占用，尝试 {p + 1} …")
    ips = lan_ips()
    log("=" * 58)
    log("  信号前线 · 局域网联机服务器 已启动")
    log(f"  游戏页面：{os.path.basename(html) if html else '（未找到 HTML）'}")
    log(f"  房间信令：ws://<本机IP>:{port}/ws")
    log("  同一 Wi-Fi 下的电脑 / 手机浏览器 / APK 打开下面地址即可：")
    for ip in ips:
        log(f"    ➜  http://{ip}:{port}/")
    log("  用法：一人点「创建房间」得 4 位房间码，另一人输入房间码「加入房间」")
    log("  按 Ctrl+C 停止服务器")
    log("=" * 58)
    if args.open and not args.no_open:
        try:
            webbrowser.open(f"http://127.0.0.1:{port}/")
        except Exception:
            pass
    try:
        async with server:
            await server.serve_forever()
    except (KeyboardInterrupt, asyncio.CancelledError):
        pass
    finally:
        log("服务器已停止。")
    return 0


def main():
    ap = argparse.ArgumentParser(description="信号前线 · 局域网联机服务器（零依赖）")
    ap.add_argument("--port", type=int, default=8765, help="监听端口（默认 8765）")
    ap.add_argument("--host", default="0.0.0.0", help="监听地址（默认 0.0.0.0，局域网可访问）")
    ap.add_argument("--html", default="", help="游戏 HTML 路径（默认自动在脚本目录里找）")
    ap.add_argument("--open", action="store_true", default=True, help="启动后打开本机浏览器（默认开）")
    ap.add_argument("--no-open", dest="open", action="store_false", help="启动后不打开浏览器")
    args = ap.parse_args()
    try:
        if sys.platform.startswith("win"):
            try:
                sys.stdout.reconfigure(encoding="utf-8", errors="replace")
            except Exception:
                pass
        asyncio.run(amain(args))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
