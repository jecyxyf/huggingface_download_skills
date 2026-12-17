"""Serve fixed Hugging Face byte ranges to the Xunlei SDK over loopback."""

import errno
import ipaddress
import json
import os
import re
import socket
import ssl
import subprocess
import sys
import time
from contextlib import closing
from dataclasses import dataclass, field
from http.client import HTTPException, HTTPSConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from random import shuffle
from threading import Lock, Thread
from urllib.error import HTTPError
from urllib.parse import urljoin, urlsplit
from urllib.request import HTTPRedirectHandler, HTTPSHandler, Request, build_opener

MACOS_IP_BOUND_IF = 25
REDIRECTS = {301, 302, 303, 307, 308}
REFRESH_ERRORS = {401, 403, 404}
DELIVERY_TTL = 300


def delivery_address(url):
    address = urlsplit(url)
    host = address.hostname or ""
    if (
        address.scheme != "https"
        or address.netloc != host
        or not (host == "huggingface.co" or host.endswith((".huggingface.co", ".hf.co")))
    ):
        raise ValueError("Hugging Face 返回了无法校验的文件分发地址。")
    return url, address


def request_path(address):
    return address.path + (f"?{address.query}" if address.query else "")


def physical_interface(name):
    if name and (sys.platform != "darwin" or not re.fullmatch(r"en\d+", name)):
        raise ValueError("请用 macOS 的物理网卡名称，例如 en0。")
    if not name:
        return None
    ports = subprocess.check_output(["/usr/sbin/networksetup", "-listallhardwareports"], text=True)
    for section in ports.split("\n\n"):
        if f"Device: {name}" in section.splitlines() and re.search(
            r"Ethernet|\bLAN\b|以太网", section, re.IGNORECASE
        ):
            return socket.if_nametoindex(name)
    raise ValueError(f"未确认 {name} 是有线网卡，已暂停。")


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


def metadata_head(url, context):
    # The system proxy is allowed only for metadata. Never follow a signed redirect here.
    opener = build_opener(HTTPSHandler(context=context), NoRedirect())
    try:
        return opener.open(Request(url, method="HEAD"), timeout=20)
    except HTTPError as response:
        return response


@dataclass
class Source:
    url: str
    size: int
    checksum: str
    lock: Lock = field(default_factory=Lock)
    endpoint: tuple = None
    expires_at: float = 0
    retry_after: float = 0

    def resolve(self, context, stale=None):
        with self.lock:
            if self.endpoint and self.endpoint is not stale and time.monotonic() < self.expires_at:
                return self.endpoint
            if time.monotonic() < self.retry_after:
                raise OSError("等待重新获取分发地址")
            try:
                return self.refresh(context)
            except (OSError, HTTPException):
                # One failed metadata request must not serialize a timeout per SDK connection.
                self.retry_after = time.monotonic() + 2
                raise

    def refresh(self, context):
        _, origin = delivery_address(self.url)
        if origin.hostname != "huggingface.co":
            raise ValueError("文件清单来源无效")
        with closing(metadata_head(self.url, context)) as response:
            if response.status not in REDIRECTS and response.status != 200:
                raise OSError(f"请求 Hugging Face 分发地址失败（HTTP {response.status}）")
            size = response.headers.get("X-Linked-Size")
            if response.status == 200 and size is None:
                size = response.headers.get("Content-Length")
            checksum = response.headers.get("X-Linked-ETag")
            if size is not None and size != str(self.size):
                raise ValueError("分发地址的文件大小与已锁定版本不一致。")
            if checksum and checksum.strip('"') != self.checksum:
                raise ValueError("分发地址的文件校验值与已锁定版本不一致。")
            location = response.headers.get("Location") if response.status in REDIRECTS else self.url
            if not location:
                raise ValueError("Hugging Face 未返回文件分发地址。")
            self.endpoint = delivery_address(urljoin(self.url, location))
        self.expires_at = time.monotonic() + DELIVERY_TTL
        return self.endpoint


@dataclass
class Segment:
    file_key: Path
    source: Source
    start: int
    stop: int
    mirror: Path
    spans: list = field(default_factory=list)
    last_io: float = field(default_factory=time.monotonic)
    sock: socket.socket = None
    retired: bool = False
    fatal: Exception = None
    lock: Lock = field(default_factory=Lock)

    @property
    def size(self):
        return self.stop - self.start

    def covered(self):
        high = 0
        for start, stop in sorted(self.spans):
            if start > high:
                return False
            high = max(high, stop)
        return high == self.size

    def disconnect(self):
        sock = self.sock
        if sock is not None:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass


def dns_nodes(host):
    addresses = socket.getaddrinfo(host, 443, socket.AF_INET, socket.SOCK_STREAM)
    return list(dict.fromkeys(addr[0] for *_, addr in addresses if ipaddress.ip_address(addr[0]).is_global))


def alternate_nodes(host):
    # Only the public hostname is sent to DNS, never the signed URL or a repository path.
    if not host.endswith((".hf.co", ".huggingface.co")):
        return []
    try:
        raw = subprocess.check_output(
            [
                "curl",
                "-q",
                "--proto",
                "=https",
                "-fsS",
                "--max-time",
                "8",
                "https://dns.google/resolve?type=A&edns_client_subnet=0.0.0.0/0&name=" + host,
            ],
            stderr=subprocess.DEVNULL,
            timeout=10,
        )
        return [
            a["data"]
            for a in json.loads(raw).get("Answer", [])
            if a["type"] == 1 and a["name"].rstrip(".") == host and ipaddress.IPv4Address(a["data"]).is_global
        ]
    except (subprocess.SubprocessError, ValueError, OSError, KeyError, TypeError):
        return []


class NodePool:
    """Try another address pool using real pending ranges, without a separate test download."""

    def __init__(self):
        self.hosts = set()
        self.preferred = {}
        self.previous = None
        self.baseline = 0

    def addresses(self, host):
        self.hosts.add(host)
        nodes = list(self.preferred.get(host, ())) or dns_nodes(host)
        shuffle(nodes)
        return nodes

    def try_alternate(self, speed):
        trial = {}
        for host in self.hosts.copy():
            if not host.endswith((".hf.co", ".huggingface.co")):
                continue
            try:
                local = dns_nodes(host)
            except OSError:
                local = []
            current = self.preferred.get(host, local)
            nodes = [ip for ip in (local + alternate_nodes(host)) if ip not in current]
            if not nodes and len(local) > 1:
                shuffle(local)
                nodes = local[: max(1, len(local) // 2)]
            if nodes:
                trial[host] = nodes
        if not trial:
            return False
        self.previous, self.baseline = self.preferred, speed
        self.preferred = {**self.preferred, **trial}
        return True

    def finish_trial(self, speed):
        faster = speed > self.baseline * 1.25
        if not faster:
            self.preferred = self.previous
        self.previous = None
        return faster


class RelayServer(ThreadingHTTPServer):
    request_queue_size = 128

    daemon_threads = True

    def handle_error(self, request, client_address):
        if not isinstance(sys.exc_info()[1], OSError):
            super().handle_error(request, client_address)


class RangeHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    timeout = 60

    def log_message(self, *args):
        pass

    def do_HEAD(self):
        self.serve_range(False)

    def do_GET(self):
        self.serve_range(True)

    def serve_range(self, body):
        relay = self.server.relay
        segment = relay.segments.get(self.path)
        if segment is None:
            self.send_error(404)
            return

        start, end = 0, segment.size - 1
        requested = self.headers.get("Range")
        if body and requested:
            match = re.fullmatch(r"bytes=(\d+)-(\d*)", requested)
            if not match:
                self.send_error(416)
                return
            start = int(match[1])
            if match[2]:
                end = min(end, int(match[2]))
            if not 0 <= start <= end:
                self.send_error(416)
                return

        def send_headers():
            partial = start != 0 or end != segment.size - 1
            self.send_response(206 if partial else 200)
            self.send_header("Content-Length", str(end - start + 1))
            self.send_header("Content-Type", "application/octet-stream")
            # A fresh segment uses one stream. Partial requests still support resuming.
            self.send_header("Accept-Ranges", "bytes" if partial else "none")
            if partial:
                self.send_header("Content-Range", f"bytes {start}-{end}/{segment.size}")
            self.end_headers()

        if not body:
            send_headers()
            return

        with segment.lock:
            if segment.retired:
                self.send_error(410)
                return
            try:
                connection, response = relay.open_range(segment, start, end)
            except (OSError, ValueError, HTTPException) as error:
                if isinstance(error, ValueError):
                    segment.fatal = error
                relay.record_error(segment.file_key, str(error))
                self.send_error(502)
                return

            relay.adjust_connections(segment.file_key, 1)
            try:
                segment.sock = connection.sock
                with closing(connection), closing(response):
                    send_headers()
                    self.forward(segment, start, response)
            except (OSError, HTTPException):
                self.close_connection = True
            finally:
                segment.sock = None
                relay.adjust_connections(segment.file_key, -1)

    def forward(self, segment, start, response):
        # The SDK can resume an arbitrary subrange. Reconstruct the exact network
        # bytes separately so a full-size but corrupt SDK output cannot be accepted.
        pos = start
        try:
            with segment.mirror.open("r+b") as mirror:
                mirror.seek(start)
                while not segment.retired:
                    block = response.read(256 * 1024)
                    if not block:
                        break
                    if pos + len(block) > segment.size:
                        raise OSError("分块越界")
                    mirror.write(block)
                    pos += len(block)
                    segment.last_io = time.monotonic()
                    self.server.relay.transferred(segment.file_key, len(block))
                    self.wfile.write(block)
                if segment.retired or response.length not in (None, 0):
                    self.close_connection = True
        except OSError as error:
            if error.errno in (errno.ENOSPC, errno.EIO, errno.EROFS, errno.EACCES):
                segment.fatal = error
            raise
        finally:
            segment.spans.append((start, pos))


class RangeRelay:
    def __init__(self, interface=None):
        self.interface = physical_interface(interface)
        self.context = ssl.create_default_context()
        roots = Path("/etc/ssl/cert.pem")
        if roots.is_file():
            self.context.load_verify_locations(str(roots))
        self.segments = {}
        self.lock = Lock()
        self.connections = {}
        self.errors = {}
        self.traffic = {}
        self.nodes = NodePool()

    def __enter__(self):
        self.server = RelayServer(("127.0.0.1", 0), RangeHandler)
        self.server.relay = self
        self.port = self.server.server_port
        self.thread = Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        return self

    def __exit__(self, *exc):
        for segment in list(self.segments.values()):
            segment.retired = True
            segment.disconnect()
        for path in list(self.segments):
            self.remove(path)
        self.server.shutdown()
        self.server.server_close()
        self.thread.join()

    def add_segment(self, file_key, source, start, stop, mirror):
        path = f"/{os.urandom(16).hex()}.bin"
        mirror.touch(exist_ok=False)
        segment = Segment(file_key, source, start, stop, mirror)
        self.segments[path] = segment
        return f"http://127.0.0.1:{self.port}{path}", segment

    def remove(self, url):
        segment = self.segments.pop(urlsplit(url).path)
        segment.retired = True
        segment.disconnect()
        with segment.lock:
            return segment

    def reconnect(self):
        for segment in list(self.segments.values()):
            segment.disconnect()

    def transferred(self, key, amount):
        with self.lock:
            self.traffic[key] = self.traffic.get(key, 0) + amount

    def bytes_received(self, key=None):
        with self.lock:
            return sum(self.traffic.values()) if key is None else self.traffic.get(key, 0)

    def adjust_connections(self, key, amount):
        with self.lock:
            self.connections[key] = self.connections.get(key, 0) + amount

    def count(self, key):
        with self.lock:
            return self.connections.get(key, 0)

    def record_error(self, key, error):
        with self.lock:
            self.errors[key] = error

    def last_error(self, key):
        with self.lock:
            return self.errors.get(key)

    def connect(self, host):
        # Never allow http.client to silently reconnect on an unbound socket.
        connection = HTTPSConnection(host, timeout=20, context=self.context)
        connection.auto_open = False
        failure = None
        for ip in self.nodes.addresses(host)[:3]:
            outgoing = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            try:
                outgoing.settimeout(6)
                if self.interface is not None:
                    outgoing.setsockopt(socket.IPPROTO_IP, MACOS_IP_BOUND_IF, self.interface)
                outgoing.connect((ip, 443))
                outgoing = self.context.wrap_socket(outgoing, server_hostname=host)
                if (
                    self.interface is not None
                    and outgoing.getsockopt(socket.IPPROTO_IP, MACOS_IP_BOUND_IF) != self.interface
                ):
                    raise OSError("下载连接未绑定指定网卡")
                outgoing.settimeout(20)
                connection.sock = outgoing
                return connection
            except OSError as error:
                failure = error
                outgoing.close()
        raise OSError(f"无法直连 {host}（{failure or '没有公网 IPv4 地址'}）")

    def open_range(self, segment, start, end):
        low, high = segment.start + start, segment.start + end
        source = segment.source
        stale = None
        for _ in range(2):
            endpoint = source.resolve(self.context, stale)
            if segment.retired:
                raise OSError("分块任务已关闭")
            _, address = endpoint
            connection = self.connect(address.hostname)
            try:
                connection.request(
                    "GET",
                    request_path(address),
                    headers={
                        "Range": f"bytes={low}-{high}",
                        "Accept-Encoding": "identity",
                    },
                )
                response = connection.getresponse()
                expected_length = str(high - low + 1)
                expected_range = f"bytes {low}-{high}/{source.size}"
                matching_range = (
                    response.status == 206 and response.getheader("Content-Range") == expected_range
                )
                full_file = response.status == 200 and low == 0 and high == source.size - 1
                if (
                    (matching_range or full_file)
                    and response.getheader("Content-Length") == expected_length
                    and response.getheader("Content-Encoding", "identity").lower() == "identity"
                ):
                    return connection, response
                if response.status not in REFRESH_ERRORS:
                    raise OSError(f"分发站返回的文件范围不符（HTTP {response.status}）")
                stale = endpoint
            except BaseException:
                connection.close()
                raise
            connection.close()
        raise OSError("分发地址刷新后仍无法获取文件。")
