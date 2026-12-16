"""Serve fixed Hugging Face byte ranges to the Xunlei SDK over loopback."""

from contextlib import closing
from dataclasses import dataclass, field
from http.client import HTTPException, HTTPSConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from random import shuffle
import re
import socket
import ssl
import sys
from threading import Lock, Thread
import time
from urllib.parse import urljoin, urlsplit


MACOS_IP_BOUND_IF = 25
REDIRECTS = {301, 302, 303, 307, 308}
REFRESH_ERRORS = {401, 403, 404}
DELIVERY_TTL = 300


def delivery_address(url):
    address = urlsplit(url)
    host = address.hostname or ""
    if (address.scheme != "https" or address.netloc != host
            or not (host == "huggingface.co" or host.endswith((".huggingface.co", ".hf.co")))):
        raise ValueError("Hugging Face 返回了无法校验的文件分发地址。")
    return url, address


def request_path(address):
    return address.path + (f"?{address.query}" if address.query else "")


def physical_interface(name):
    if name and (sys.platform != "darwin" or not re.fullmatch(r"en\d+", name)):
        raise ValueError("请用 macOS 的物理网卡名称，例如 en0。")
    return socket.if_nametoindex(name) if name else None


@dataclass
class Source:
    url: str
    size: int
    checksum: str
    lock: Lock = field(default_factory=Lock)
    endpoint: tuple = None
    expires_at: float = 0

    def resolve(self, connect, stale=None):
        with self.lock:
            if self.endpoint and self.endpoint is not stale and time.monotonic() < self.expires_at:
                return self.endpoint

            _, origin = delivery_address(self.url)
            with closing(connect(origin.hostname)) as connection:
                connection.request("HEAD", request_path(origin))
                with closing(connection.getresponse()) as response:
                    if response.status not in REDIRECTS and response.status != 200:
                        raise OSError(f"请求 Hugging Face 分发地址失败（HTTP {response.status}）")
                    size = response.getheader("X-Linked-Size")
                    if response.status == 200 and size is None:
                        size = response.getheader("Content-Length")
                    checksum = response.getheader("X-Linked-ETag")
                    if size is not None and size != str(self.size):
                        raise ValueError("分发地址的文件大小与已锁定版本不一致。")
                    if checksum and checksum.strip('"') != self.checksum:
                        raise ValueError("分发地址的文件校验值与已锁定版本不一致。")
                    location = response.getheader("Location") if response.status in REDIRECTS else self.url
                    if not location:
                        raise OSError("Hugging Face 未返回文件分发地址。")
                    self.endpoint = delivery_address(urljoin(self.url, location))
            self.expires_at = time.monotonic() + DELIVERY_TTL
            return self.endpoint


@dataclass
class Segment:
    file_key: str
    source: Source
    start: int
    stop: int
    lock: Lock = field(default_factory=Lock)

    @property
    def size(self):
        return self.stop - self.start


class RelayServer(ThreadingHTTPServer):
    request_queue_size = 128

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
            try:
                connection, response = relay.open_range(segment, start, end)
            except (OSError, ValueError, HTTPException) as error:
                relay.record_error(segment.file_key, str(error))
                self.send_error(502)
                return

            relay.adjust_connections(segment.file_key, 1)
            try:
                with closing(connection), closing(response):
                    send_headers()
                    while block := response.read(256 * 1024):
                        self.wfile.write(block)
                    if response.length not in (None, 0):
                        self.close_connection = True
            except (OSError, HTTPException):
                self.close_connection = True
            finally:
                relay.adjust_connections(segment.file_key, -1)


class RangeRelay:
    def __init__(self, port_file, interface=None):
        self.interface = physical_interface(interface)
        self.port_file = port_file
        self.context = ssl.create_default_context()
        roots = Path("/etc/ssl/cert.pem")
        if roots.is_file():
            self.context.load_verify_locations(str(roots))
        self.segments = {}
        self.lock = Lock()
        self.connections = {}
        self.errors = {}

    def __enter__(self):
        port = int(self.port_file.read_text(encoding="ascii")) if self.port_file.exists() else 0
        try:
            self.server = RelayServer(("127.0.0.1", port), RangeHandler)
        except OSError as error:
            raise OSError(f"无法开启本机 SDK 续传端口 {port}：{error}") from error
        try:
            self.port = self.server.server_port
            self.server.relay = self
            if port == 0:
                self.port_file.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
                temporary = self.port_file.with_suffix(".tmp")
                temporary.write_text(f"{self.port}\n", encoding="ascii")
                temporary.replace(self.port_file)
            self.thread = Thread(target=self.server.serve_forever, daemon=True)
            self.thread.start()
        except BaseException:
            self.server.server_close()
            raise
        return self

    def __exit__(self, *exc):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join()

    def add_segment(self, file_key, source, index, start, stop):
        path = f"/{file_key}/{index:02d}.bin"
        self.segments[path] = Segment(file_key, source, start, stop)
        return f"http://127.0.0.1:{self.port}{path}"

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
        connection = HTTPSConnection(host, timeout=20, context=self.context)
        if self.interface is None:
            return connection
        failure = None
        addresses = socket.getaddrinfo(host, 443, socket.AF_INET, socket.SOCK_STREAM)
        shuffle(addresses)
        for _, _, _, _, address in addresses:
            outgoing = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            try:
                outgoing.settimeout(20)
                outgoing.setsockopt(socket.IPPROTO_IP, MACOS_IP_BOUND_IF, self.interface)
                outgoing.connect(address)
                connection.sock = self.context.wrap_socket(outgoing, server_hostname=host)
                return connection
            except OSError as error:
                failure = error
                outgoing.close()
        raise OSError(f"无法通过指定网卡连接 {host}（{failure or '没有 IPv4 地址'}）")

    def open_range(self, segment, start, end):
        low, high = segment.start + start, segment.start + end
        source = segment.source
        stale = None
        for _ in range(2):
            endpoint = source.resolve(self.connect, stale)
            _, address = endpoint
            connection = self.connect(address.hostname)
            try:
                connection.request("GET", request_path(address), headers={
                    "Range": f"bytes={low}-{high}", "Accept-Encoding": "identity",
                })
                response = connection.getresponse()
                expected_length = str(high - low + 1)
                expected_range = f"bytes {low}-{high}/{source.size}"
                matching_range = (response.status == 206 and response.getheader("Content-Range") == expected_range)
                full_file = response.status == 200 and low == 0 and high == source.size - 1
                if ((matching_range or full_file) and response.getheader("Content-Length") == expected_length
                        and response.getheader("Content-Encoding", "identity").lower() == "identity"):
                    return connection, response
                if response.status not in REFRESH_ERRORS:
                    raise OSError(f"分发站返回的文件范围不符（HTTP {response.status}）")
                stale = endpoint
            except BaseException:
                connection.close()
                raise
            connection.close()
        raise OSError("分发地址刷新后仍无法获取文件。")
