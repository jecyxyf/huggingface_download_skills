#!/usr/bin/env python3
"""Download public Hugging Face files with the Xunlei SDK."""
import argparse
import base64
from collections import deque
from contextlib import ExitStack, closing
import ctypes
from dataclasses import dataclass, field
from datetime import datetime
import errno
import hashlib
import http.client
from importlib.resources import files as package_files
from itertools import zip_longest
import json
from math import ceil
import os
from pathlib import Path, PurePosixPath, PureWindowsPath
import re
import shutil
import signal
import subprocess
import sys
import sysconfig
import tempfile
from threading import Event, Lock, Thread
import time
from urllib.parse import quote, unquote, urlsplit

from sdk_ranges import RangeRelay, Source, physical_interface

WINDOWS = os.name == "nt"
if WINDOWS:
    import msvcrt
else:
    import fcntl

HOST = "https://huggingface.co"
SKILL_DIR = Path(__file__).resolve().parent.parent
CACHE_DIR = SKILL_DIR / ".cache" / "downloads"
STATE_NAME = ".hf-download"
SDK_CONCURRENT_DOWNLOADS = 20
SDK_CONNECTIONS_PER_FILE = 20
SDK_MIN_SEGMENT_BYTES = 4 * 1024**2
SDK_PREVIEW_SECONDS = 15
MAX_RATE = 100_000_000
REPORT_INTERVAL = 30
SPEED_WINDOW = 60
RETRIES = 3
CURL = (
    "curl", "-q", "--proxy", "", "--noproxy", "*", "--silent", "--show-error",
    "--fail", "--location", "--proto", "=https", "--proto-redir", "=https",
    "--connect-timeout", "10", "--ipv4",
)


def parse_url(url):
    parsed = urlsplit(url)
    bits = [unquote(part) for part in parsed.path.strip("/").split("/")]
    if (
        parsed.scheme != "https" or parsed.netloc.lower() != "huggingface.co"
        or len(bits) < 2
        or not all(re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", bit) for bit in bits[:2])
    ):
        raise ValueError("需要 Hugging Face 模型仓库、目录或文件网址。")
    repo = "/".join(bits[:2])
    if len(bits) == 2:
        return repo, None, "tree", ""
    if len(bits) < 4 or bits[2] not in ("tree", "blob", "resolve"):
        raise ValueError("网址应指向模型仓库、tree、blob 或 resolve。")
    # A revision containing slashes must encode them as %2F in the URL.
    revision = bits[3]
    selection = "/".join(bits[4:])
    mode = "tree" if bits[2] == "tree" else "file"
    if not revision or (mode == "file" and not selection):
        raise ValueError("网址缺少版本或文件路径。")
    if selection:
        checked_path(selection)
    return repo, revision, mode, selection


def checked_path(name):
    parts = name.split("/")
    if (
        any(part in ("", ".", "..") for part in parts) or parts[0] == STATE_NAME
        or "\\" in name or any(ord(char) < 32 for char in name)
    ):
        raise ValueError(f"无效文件路径 {name!r}")
    if WINDOWS and any(
        PureWindowsPath(part).is_reserved() or part.endswith((" ", "."))
        or any(char in '<>:"|?*' for char in part)
        for part in parts
    ):
        raise ValueError(f"Windows 不支持此文件路径 {name!r}")
    return PurePosixPath(*parts)


def source_files(repo, revision, mode, selection, curl=CURL):
    root = f"{HOST}/api/models/{repo}"

    def fetch(endpoint):
        response = subprocess.check_output(
            (*curl, "--max-time", "18", "--retry", "3", "--retry-all-errors", endpoint + "?blobs=true")
        )
        return json.loads(response)

    endpoint = root + "/revision/" + quote(revision, safe="") if revision else root
    info = fetch(endpoint)
    commit = info["sha"]
    if (
        info["id"].lower() != repo.lower()
        or not re.fullmatch(r"[0-9a-f]{40}", commit)
        or (revision and re.fullmatch(r"[0-9a-f]{40}", revision) and commit != revision)
    ):
        raise ValueError("Hugging Face 返回的仓库或版本与请求不符。")
    files = []
    for entry in info["siblings"]:
        remote = entry["rfilename"]
        if mode == "file" and remote != selection:
            continue
        if mode == "tree" and selection and not remote.startswith(selection + "/"):
            continue
        if mode == "file":
            name = checked_path(remote).name
        else:
            name = remote[len(selection) + 1:] if selection else remote
        checked_path(name)
        checked_path(remote)
        lfs = entry.get("lfs")
        checksum = lfs["sha256"] if lfs else entry["blobId"]
        size = entry["size"]
        if not isinstance(size, int) or size < 0:
            raise ValueError(f"文件大小无效 {remote!r}")
        if not re.fullmatch(r"[0-9a-f]{64}" if lfs else r"[0-9a-f]{40}", checksum):
            raise ValueError(f"文件缺少可用的校验值 {remote!r}")
        files.append({"name": name, "remote": remote, "size": size, "checksum": checksum})
    if not files:
        raise ValueError("网址没有匹配到文件。")
    files.sort(key=lambda item: item["name"])
    if len({os.path.normcase(item["name"]) for item in files}) != len(files):
        raise ValueError("网址包含重名文件。")
    return commit, files


@dataclass
class Download:
    target: Path
    staging: Path
    url: str
    size: int
    checksum: str

    def hasher(self):
        if len(self.checksum) == 64:
            return hashlib.sha256()
        return hashlib.sha1(f"blob {self.size}\0".encode())


def digest_file(item, path=None, on_chunk=None):
    digest = item.hasher()
    with (item.target if path is None else path).open("rb") as incoming:
        for block in iter(lambda: incoming.read(4 * 1024**2), b""):
            digest.update(block)
            if on_chunk:
                on_chunk()
    return digest.hexdigest()


def acquire_lock(path, locks, directory):
    lock = locks.enter_context(path.open("a+b"))
    try:
        if WINDOWS:
            lock.seek(0)
            msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError as failure:
        if failure.errno not in (errno.EACCES, errno.EAGAIN, errno.EDEADLK):
            raise
        raise ValueError(f"已有下载正在使用 {directory}") from failure


def check_manifest(manifest, source, directory):
    saved = manifest["source"]
    same_selection = saved[0].lower() == source[0].lower() and saved[2:] == list(source[2:])
    pinned_url = saved[1] == manifest["revision"]
    acceptable_revision = source[1] in (saved[1], manifest["revision"])
    if not same_selection or not (acceptable_revision or (pinned_url and source[1] in (None, "main"))):
        raise ValueError(f"{directory} 已绑定另一个下载网址，请选择另一个目录。")


def move_legacy_cache(directory, state, source):
    legacy = directory / STATE_NAME
    if legacy == state or state.exists() or not legacy.exists():
        return
    if legacy.is_symlink() or not (legacy / "manifest.json").is_file():
        raise ValueError(f"无法识别旧下载缓存 {legacy}")
    with ExitStack() as legacy_locks:
        acquire_lock(legacy / "lock", legacy_locks, directory)
        check_manifest(json.loads((legacy / "manifest.json").read_text(encoding="utf-8")), source, directory)
        if not WINDOWS:
            try:
                legacy.rename(state)
                return
            except OSError as failure:
                if failure.errno != errno.EXDEV:
                    raise
        with tempfile.TemporaryDirectory(prefix="migrate-", dir=state.parent) as temporary:
            copy = Path(temporary) / "state"
            shutil.copytree(legacy, copy, symlinks=True, ignore=shutil.ignore_patterns("lock"))
            copy.rename(state)
    shutil.rmtree(legacy)


def prepare(url, directory, locks, state=None, curl=CURL, progress=None):
    source = parse_url(url)
    directory = Path(directory).expanduser().resolve()
    directory.mkdir(parents=True, exist_ok=True)
    state = directory / STATE_NAME if state is None else state
    if state.is_symlink():
        raise ValueError(f"续传目录不能是符号链接 {state}")
    move_legacy_cache(directory, state, source)
    state.mkdir(mode=0o700, exist_ok=True)
    if state == directory / STATE_NAME:
        acquire_lock(state / "lock", locks, directory)
    manifest_path = state / "manifest.json"
    if manifest_path.exists():
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        check_manifest(manifest, source, directory)
    else:
        commit, files = source_files(*source, curl=curl)
        manifest = {"source": list(source), "revision": commit, "files": files}
        temporary = state / "manifest.tmp"
        temporary.write_text(json.dumps(manifest, ensure_ascii=False) + "\n", encoding="utf-8")
        temporary.replace(manifest_path)

    remaining = []
    verified = []
    complete = 0
    for index, entry in enumerate(manifest["files"]):
        target = directory / checked_path(entry["name"])
        if target.is_symlink() or not target.resolve().is_relative_to(directory):
            raise ValueError(f"目标路径指向目录外 {target}")
        item = Download(
            target, state / str(index),
            f"{HOST}/{source[0]}/resolve/{manifest['revision']}/{quote(entry['remote'])}",
            entry["size"], entry["checksum"],
        )
        if target.exists():
            if not target.is_file() or target.stat().st_size != item.size or digest_file(item) != item.checksum:
                raise ValueError(f"已有文件与这个版本不一致 {target}")
            complete += item.size
            verified.append(item)
            print(f"已校验 {target.name}", flush=True)
            continue
        if item.staging.is_symlink():
            raise ValueError(f"续传目录不能是符号链接 {item.staging}")
        item.staging.mkdir(exist_ok=True)
        remaining.append(item)
    if progress is not None:
        progress.set_sdk_files(state, remaining, verified)
    print(f"{source[0]} @ {manifest['revision']} → {directory}", flush=True)
    return remaining, complete


@dataclass
class SdkTaskProgress:
    name: str
    total: int = None
    verified: int = 0
    files: dict = field(default_factory=dict)
    sample_at: float = None
    sample_bytes: int = 0

    def row(self, now, phase):
        name = self.name.replace("|", "\\|")
        if self.total is None:
            status = phase if phase in ("已暂停", "失败") else "准备"
            return f"| {name} | — | — | — | — | — | {status} |"

        received = self.verified + sum(count for count, _, _ in self.files.values())
        rate = max(0, received - self.sample_bytes) / max(now - self.sample_at, 0.001)
        self.sample_at, self.sample_bytes = now, received
        percent = 100 * received / self.total if self.total else 100
        statuses = {status for _, status, _ in self.files.values()}
        status = next((state for state in ("校验中", "下载中", "重试中", "等待") if state in statuses), "已完成")
        if phase in ("已暂停", "失败") and status != "已完成":
            status = phase
        remaining = "—"
        stopped = status in ("已完成", "已暂停", "失败")
        if stopped or status == "校验中":
            rate = 0
        elif rate > 0 and received < self.total:
            hours, minutes = divmod(ceil((self.total - received) / rate / 60), 60)
            remaining = f"{hours} 小时 {minutes} 分" if hours else f"{minutes} 分钟"
        size = f"{self.total} B"
        for divisor, unit in ((1e9, "GB"), (1e6, "MB"), (1e3, "KB")):
            if self.total >= divisor:
                size = f"{self.total / divisor:.2f} {unit}"
                break
        measured = [count for _, _, count in self.files.values() if count is not None]
        connections = "0" if stopped else str(sum(measured)) if measured else "—"
        return f"| {name} | {size} | {percent:.2f}% | {rate / 1e6:.2f} MB/s | {connections} | {remaining} | {status} |"


class Progress:
    def __init__(self, per_file=False):
        self.lock = Lock()
        self.ended = Event()
        self.phase = "准备"
        self.total = None
        self.received = 0
        self.rate = 0
        self.per_file = per_file
        self.sdk_tasks = {}

    def __enter__(self):
        self.show()
        self.thread = Thread(target=self.follow, daemon=True)
        self.thread.start()
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.ended.set()
        self.thread.join()
        if exc_type is not None and self.sdk_tasks:
            self.show("已暂停" if issubclass(exc_type, KeyboardInterrupt) else "失败", report_tasks=True)

    def follow(self):
        while not self.ended.wait(REPORT_INTERVAL):
            self.show()

    def update(self, received, rate=None):
        with self.lock:
            self.received = received
            if rate is not None:
                self.rate = rate

    def set_total(self, total, complete):
        with self.lock:
            self.total = total
            self.received = complete

    def set_sdk_tasks(self, tasks):
        with self.lock:
            for url, _, state in tasks:
                repo, _, _, selection = parse_url(url)
                self.sdk_tasks[state] = {None: SdkTaskProgress(f"{repo}/{selection}" if selection else repo)}

    def set_sdk_files(self, state, items, verified):
        with self.lock:
            now = time.monotonic()
            if self.per_file:
                rows = {}
                for item in items:
                    rows[item.target] = SdkTaskProgress(
                        item.target.name, item.size, files={item.target: (0, "等待", 0)}, sample_at=now
                    )
                for item in verified:
                    rows[item.target] = SdkTaskProgress(
                        item.target.name, item.size, verified=item.size, sample_at=now, sample_bytes=item.size
                    )
                self.sdk_tasks[state] = dict(sorted(rows.items()))
                return
            task = self.sdk_tasks[state][None]
            complete = sum(item.size for item in verified)
            task.total = complete + sum(item.size for item in items)
            task.verified = complete
            task.files = {item.target: (0, "等待", None) for item in items}
            task.sample_at, task.sample_bytes = now, complete

    def update_sdk_file(self, item, received, phase, from_cache=False, connections=None):
        with self.lock:
            task = self.sdk_tasks[item.staging.parent][item.target if self.per_file else None]
            if from_cache:
                task.sample_bytes += received - task.files[item.target][0]
            task.files[item.target] = received, phase, connections

    def show(self, phase=None, report_tasks=False):
        with self.lock:
            if phase:
                self.phase = phase
            if self.total is None:
                status = "进度待确认"
            else:
                percent = 100 * self.received / self.total if self.total else 100
                status = f"{percent:.2f}% | {self.received / 1e9:.2f}/{self.total / 1e9:.2f} GB"
            print(f"{self.phase} | {status} | {self.rate / 1e6:.2f} MB/s", flush=True)
            if self.sdk_tasks and (phase is None or report_tasks):
                now = time.monotonic()
                timestamp = datetime.now().astimezone().strftime("%Y-%m-%d %H:%M:%S %Z (UTC%z)")
                lines = [
                    "", f"**{timestamp}**", "",
                    "| 下载任务 | 文件大小 | 进度 | 速度 | 线程数 | 预计剩余 | 状态 |",
                    "|---|---:|---:|---:|---:|---:|---|",
                ]
                lines.extend(task.row(now, self.phase) for rows in self.sdk_tasks.values() for task in rows.values())
                print("\n".join(lines), flush=True)


def publish_file(source, target, on_chunk=None):
    target.parent.mkdir(parents=True, exist_ok=True)
    publish = Path.rename if WINDOWS else os.link
    try:
        publish(source, target)
    except OSError as failure:
        if failure.errno != errno.EXDEV and getattr(failure, "winerror", None) != 17:
            raise
    else:
        return
    # The file must be closed before renaming it on Windows.
    with tempfile.NamedTemporaryFile(prefix=".hf-publish-", dir=target.parent, delete=False) as pending:
        pending_path = Path(pending.name)
    try:
        with source.open("rb") as incoming, pending_path.open("wb") as output:
            for block in iter(lambda: incoming.read(4 * 1024**2), b""):
                output.write(block)
                if on_chunk:
                    on_chunk()
        publish(pending_path, target)
    finally:
        pending_path.unlink(missing_ok=True)


def xunlei_credentials(connect=None):
    key = os.environ.get("XUNLEI_API_KEY", "").strip()
    local_config = SKILL_DIR / ".env.local"
    if not key and local_config.is_file():
        for line in local_config.read_text(encoding="utf-8-sig").splitlines():
            name, separator, value = line.partition("=")
            if separator and name.strip() == "XUNLEI_API_KEY":
                key = value.strip()
                break
    if not key or not key.isascii() or not key.isprintable() or any(char.isspace() for char in key):
        raise ValueError("请在技能目录的 .env.local 或环境变量中填写有效的 XUNLEI_API_KEY。")

    host = "open.xunlei.com"
    login = connect(host) if connect else http.client.HTTPSConnection(host, timeout=20)
    with closing(login) as connection:
        connection.request(
            "POST", "/api/v1/sdk/login_token",
            body=json.dumps({"scopes": ["xtask.p2sp", "xindex.query"]}),
            headers={"Content-Type": "application/json", "X-API-Key": key},
        )
        response = connection.getresponse()
        if response.status != 200:
            raise RuntimeError(f"迅雷令牌申请失败（HTTP {response.status}）")
        result = json.load(response)

    data = result.get("data") if isinstance(result, dict) else None
    token = data.get("token") if isinstance(data, dict) else None
    if not isinstance(token, str) or not token:
        raise RuntimeError("迅雷未签发登录令牌，请检查开放平台 API Key。")
    try:
        payload = token.split(".")[1]
        claims = json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))
        # The token issuer puts the application ID in the JWT audience.
        app_id = claims.get("aud")
        if isinstance(app_id, list) and len(app_id) == 1:
            app_id = app_id[0]
    except (IndexError, AttributeError, ValueError):
        raise RuntimeError("无法解析迅雷登录令牌。") from None
    if not isinstance(app_id, str) or not app_id:
        raise RuntimeError("迅雷登录令牌缺少应用 ID。")
    return app_id, token


def load_xunlei_api(api):
    if not WINDOWS or os.environ.get("XL_DL_NATIVE_PATH"):
        return api.XLDownloadAPI()
    # Select the DLL by the Python interpreter's architecture, including WOW64.
    platform = sysconfig.get_platform()
    arch = {"win-amd64": "x64", "win32": "x86"}.get(platform)
    if arch is None:
        raise OSError(f"迅雷 SDK 不支持此 Windows Python 架构 {platform}")
    library = package_files(f"xl_dl_python_native_windows_{arch}") / "dk.dll"
    os.environ["XL_DL_NATIVE_PATH"] = str(library)
    try:
        return api.XLDownloadAPI()
    finally:
        del os.environ["XL_DL_NATIVE_PATH"]


class Xunlei:
    def __init__(self, directory, locks, concurrent_downloads=SDK_CONCURRENT_DOWNLOADS, connect=None):
        try:
            from xl_dl import api as xl_dl

            self.sdk = load_xunlei_api(xl_dl)
        except (ImportError, OSError, RuntimeError):
            raise RuntimeError("无法加载迅雷 SDK，请在技能的 .venv 中安装 requirements.txt。") from None
        self.succeeded = xl_dl.TASK_STATUS_SUCCEEDED
        self.failed = xl_dl.TASK_STATUS_FAILED
        self.stopped = xl_dl.TASK_STATUS_STOPPED
        self.started = xl_dl.TASK_STATUS_STARTED
        self.running = {xl_dl.TASK_STATUS_START_WAITING, xl_dl.TASK_STATUS_START_PENDING, self.started}
        self.stopping = xl_dl.TASK_STATUS_STOP_PENDING
        app_id, token = xunlei_credentials(connect)
        directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.check(self.sdk.init(app_id, "1.0", str(directory), save_tasks=True), "初始化")
        locks.callback(self.sdk.uninit)
        result, _ = self.sdk.login(token)
        self.check(result, "登录")
        settings = (
            ("设置并行数", "xl_dl_set_concurrent_task_count", concurrent_downloads),
            ("设置限速", "xl_dl_set_download_speed_limit", max(32, MAX_RATE // 1024)),
            ("关闭上传", "xl_dl_set_upload_switch", 0),
        )
        for label, name, value in settings:
            self.check(self.bind(name, ctypes.c_uint32)(value), label)
        self.get_task_info = self.bind(
            "xl_dl_get_task_info", ctypes.c_uint64, ctypes.c_char_p, ctypes.c_void_p,
            ctypes.POINTER(ctypes.c_uint32),
        )

    def bind(self, name, *argtypes):
        # The Python wrapper omits these documented C SDK functions.
        function = getattr(self.sdk._lib, name)
        function.argtypes = list(argtypes)
        function.restype = ctypes.c_int32
        return function

    def check(self, result, action):
        if result:
            raise RuntimeError(f"迅雷 SDK {action}失败（错误码 {result}）")

    def state(self, task):
        result, state = self.sdk.get_task_state(task)
        self.check(result, "查询任务")
        return state

    def unfinished(self):
        list_tasks = self.bind(
            "xl_dl_get_unfinished_tasks", ctypes.POINTER(ctypes.c_uint64), ctypes.POINTER(ctypes.c_uint32)
        )
        count = ctypes.c_uint32()
        self.check(list_tasks(None, ctypes.byref(count)), "查询续传任务")
        if not count.value:
            return {}
        tasks = (ctypes.c_uint64 * count.value)()
        self.check(list_tasks(tasks, ctypes.byref(count)), "读取续传任务")
        return {
            (Path(self.task_info(task, b"save_path")), self.task_info(task, b"save_name"),
             self.task_info(task, b"url")): task
            for task in tasks[:count.value]
        }

    def task_info(self, task, field):
        length = ctypes.c_uint32()
        self.check(self.get_task_info(task, field, None, ctypes.byref(length)), "查询续传信息")
        buffer = ctypes.create_string_buffer(length.value)
        self.check(self.get_task_info(task, field, buffer, ctypes.byref(length)), "读取续传信息")
        return buffer.value.decode("utf-8")

    def traffic(self, task):
        # The SDK reports origin, P2P, P2S, and one reserved uint64 counter.
        counters = (ctypes.c_uint64 * 4)()
        length = ctypes.c_uint32(ctypes.sizeof(counters))
        result = self.get_task_info(task, b"traffic", counters, ctypes.byref(length))
        if result == 0 and length.value >= 3 * ctypes.sizeof(ctypes.c_uint64):
            return tuple(counters[:3])
        return None

    def stop_pending(self, tasks):
        pending = []
        for task in tasks:
            result, state = self.sdk.get_task_state(task)
            if not result and state.state_code in self.running:
                self.sdk.stop_task(task)
                pending.append(task)
            elif not result and state.state_code == self.stopping:
                pending.append(task)
        deadline = time.monotonic() + 5
        while pending and time.monotonic() < deadline:
            time.sleep(0.2)
            states = ((task, self.sdk.get_task_state(task)) for task in pending)
            pending = [task for task, (code, status) in states
                       if not code and status.state_code in self.running | {self.stopping}]


@dataclass
class XunleiJob:
    item: Download
    payload: Path
    url: str
    size: int
    task: int = None
    received: int = 0
    attempts: int = 0
    last_progress: float = 0
    traffic_start: tuple = None
    phase: str = "等待"

    def start(self, xunlei, sample_traffic=False):
        if self.task is None:
            result, self.task = xunlei.sdk.create_p2sp_task(
                self.url, str(self.payload.parent), self.payload.name,
            )
            xunlei.check(result, f"创建 {self.item.target.name} 的任务")
        if sample_traffic and self.attempts == 0:
            self.traffic_start = xunlei.traffic(self.task)
        if xunlei.state(self.task).state_code not in xunlei.running:
            xunlei.check(xunlei.sdk.start_task(self.task), f"启动 {self.item.target.name}")
        self.attempts += 1
        self.last_progress = time.monotonic()


@dataclass
class SdkFile:
    item: Download
    jobs: list
    relay_key: str = None
    pending: dict = field(default_factory=dict)

    @property
    def received(self):
        return sum(job.received for job in self.jobs)


def check_sdk_payload(job):
    path = job.payload
    if path.is_symlink() or not path.is_file():
        raise ValueError(f"无效的 SDK 下载缓存 {path}")
    if path.stat().st_size != job.size:
        path.unlink()
        raise RuntimeError(f"分段大小校验失败，请重新下载 {job.item.target.name}")
    job.received = job.size


def finish_sdk(file):
    item = file.item
    print(f"校验 {item.target.name}", flush=True)
    if len(file.jobs) == 1:
        output = file.jobs[0].payload
        checksum = digest_file(item, output)
    else:
        output = item.staging / "assembling"
        if output.is_symlink():
            raise ValueError(f"合并缓存不能是符号链接 {output}")
        digest = item.hasher()
        with output.open("wb") as destination:
            for job in file.jobs:
                check_sdk_payload(job)
                with job.payload.open("rb") as incoming:
                    for block in iter(lambda: incoming.read(4 * 1024**2), b""):
                        digest.update(block)
                        destination.write(block)
        checksum = digest.hexdigest()

    if checksum != item.checksum:
        output.unlink(missing_ok=True)
        for job in file.jobs:
            job.payload.unlink(missing_ok=True)
        raise RuntimeError(f"文件校验失败，请重新下载 {item.target.name}")
    publish_file(output, item.target)
    output.unlink(missing_ok=True)
    for job in file.jobs:
        job.payload.unlink(missing_ok=True)
    print(f"完成并校验 {item.target}", flush=True)


def ranged_sdk_file(item, relay):
    folder = item.staging / "sdk-ranges-v1"
    if folder.is_symlink():
        raise ValueError(f"分段缓存不能是符号链接 {folder}")
    folder.mkdir(mode=0o700, exist_ok=True)
    key = hashlib.sha256(os.fsencode(folder)).hexdigest()
    source = Source(item.url, item.size, item.checksum)
    count = min(SDK_CONNECTIONS_PER_FILE, max(1, ceil(item.size / SDK_MIN_SEGMENT_BYTES)))
    jobs = []
    for index in range(count):
        start = item.size * index // count
        stop = item.size * (index + 1) // count
        url = relay.add_segment(key, source, index, start, stop) if stop > start else ""
        jobs.append(XunleiJob(item, folder / f"{index:02d}.bin", url, stop - start))
    return SdkFile(item, jobs, key)


def run_sdk_download(downloads, complete, progress, direct_interface=None):
    legacy = {}
    pending = []
    for item in downloads:
        folder = item.staging.parent / "xunlei"
        if not folder.is_dir():
            pending.append(item)
            continue
        config = folder / "config"
        if not config.is_dir():
            config = CACHE_DIR / "xunlei-config"
        payload = folder / "files" / item.staging.name / item.target.name
        payload.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        legacy.setdefault(config, []).append(SdkFile(item, [XunleiJob(item, payload, item.url, item.size)]))

    if legacy and direct_interface:
        raise ValueError("旧 SDK 缓存绑定了原下载地址，无法为续传任务切换网卡。缓存已保留。")
    for config, files in legacy.items():
        complete = run_sdk_batch(files, complete, config, progress)

    if pending:
        config = CACHE_DIR / "xunlei-ranges-config"
        with RangeRelay(config / "relay.port", direct_interface) as relay:
            files = [ranged_sdk_file(item, relay) for item in pending]
            run_sdk_batch(files, complete, config, progress, relay)


def run_sdk_batch(files, complete, config, progress, relay=None):
    def update_file(file, phase, from_cache=False):
        connections = relay.count(file.relay_key) if relay else None
        progress.update_sdk_file(file.item, file.received, phase, from_cache, connections)

    waiting = deque()
    for file in files:
        for job in file.jobs:
            if job.payload.is_symlink():
                raise ValueError(f"下载缓存不能是符号链接 {job.payload}")
            if job.size == 0 and not job.payload.exists():
                job.payload.touch()
            if job.payload.exists():
                check_sdk_payload(job)
            else:
                file.pending[job.payload] = job
        if file.pending:
            waiting.append(file)
        else:
            update_file(file, "校验中", from_cache=True)
            finish_sdk(file)
            update_file(file, "已完成")
            complete += file.item.size
    if not waiting:
        progress.update(complete)
        return complete

    simultaneous = sorted((len(file.pending) for file in waiting), reverse=True)[:SDK_CONCURRENT_DOWNLOADS]
    with ExitStack() as sdk_lifetime:
        xunlei = Xunlei(config, sdk_lifetime, sum(simultaneous), relay.connect if relay else None)
        if relay:
            xunlei.check(xunlei.sdk.set_dynamic_link_acceleration(False), "设置源站分段下载")
        recovered = xunlei.unfinished()
        for file in waiting:
            for job in file.pending.values():
                job.task = recovered.get((job.payload.parent, job.payload.name, job.url))
                if job.task is not None:
                    job.received = min(xunlei.state(job.task).downloaded_size, job.size)
            update_file(file, "等待", from_cache=True)

        active = {}
        active_files = {}
        preview_pending = True
        preview_traffic = [0, 0, 0]
        traffic_available = False
        previous_bytes = complete + sum(file.received for file in waiting)
        previous_time = time.monotonic()
        print(f"正在短测迅雷 SDK，最多 {SDK_PREVIEW_SECONDS} 秒，短测数据保留在缓存中。", flush=True)
        progress.update(previous_bytes)
        progress.show("短测")

        def record_preview_traffic(job):
            nonlocal traffic_available
            counts = xunlei.traffic(job.task)
            if counts is not None:
                traffic_available = True
                for index, (count, initial) in enumerate(zip(counts, job.traffic_start or (0, 0, 0))):
                    preview_traffic[index] += max(0, count - initial)

        def report_progress(force=False):
            nonlocal previous_bytes, previous_time, preview_pending
            now = time.monotonic()
            received = complete + sum(file.received for file in awaiting_or_active())
            rate = max(0, received - previous_bytes) / max(now - previous_time, 0.001)
            progress.update(received, rate)
            interval = SDK_PREVIEW_SECONDS if preview_pending else REPORT_INTERVAL
            if not force and now - previous_time < interval:
                return
            if preview_pending:
                for _, job in active.values():
                    record_preview_traffic(job)
                if traffic_available and (any(preview_traffic) or received == previous_bytes):
                    origin, p2p, p2s = preview_traffic
                    sources = f"源站 {origin:,} B | P2P {p2p:,} B | P2S {p2s:,} B"
                else:
                    sources = "SDK 暂未提供有效的流量来源统计"
                print(f"SDK 短测结果 | {rate / 1e6:.2f} MB/s | {sources}", flush=True)
                preview_pending = False
                progress.show("下载")
            previous_bytes, previous_time = received, now

        def awaiting_or_active():
            yield from waiting
            yield from active_files.values()

        try:
            while waiting or active:
                while waiting and len(active_files) < SDK_CONCURRENT_DOWNLOADS:
                    file = waiting.popleft()
                    active_files[file.item.target] = file
                    for job in file.pending.values():
                        job.start(xunlei, sample_traffic=preview_pending)
                        active[job.task] = file, job

                for task, (file, job) in tuple(active.items()):
                    status = xunlei.state(task)
                    now = time.monotonic()
                    received = min(status.downloaded_size, job.size)
                    if received > job.received:
                        job.last_progress = now
                    job.received = received
                    if status.state_code == xunlei.succeeded:
                        if preview_pending:
                            record_preview_traffic(job)
                        xunlei.check(xunlei.sdk.delete_task(task, False), f"关闭 {job.item.target.name} 的任务")
                        del active[task]
                        check_sdk_payload(job)
                        del file.pending[job.payload]
                    elif status.state_code in {xunlei.failed, xunlei.stopped} or now - job.last_progress >= SPEED_WINDOW:
                        job.phase = "重试中"
                        if job.attempts > RETRIES:
                            reason = relay.last_error(file.relay_key) if relay else None
                            detail = reason or f"错误码 {status.task_err_code}"
                            raise RuntimeError(f"{job.item.target.name} 重试后仍未完成（{detail}），已保留缓存。")
                        print(f"{job.item.target.name} 分段 {job.payload.stem} 正在重新连接"
                              f"（{job.attempts}/{RETRIES}）。", flush=True)
                        xunlei.stop_pending([task])
                        job.start(xunlei)
                    else:
                        job.phase = "下载中" if status.state_code == xunlei.started else "等待"

                for target, file in tuple(active_files.items()):
                    if file.pending:
                        states = {job.phase for job in file.pending.values()}
                        phase = next(state for state in ("下载中", "重试中", "等待") if state in states)
                        update_file(file, phase)
                        continue
                    update_file(file, "校验中")
                    progress.update(complete + sum(queued.received for queued in awaiting_or_active()))
                    progress.show("校验")
                    finish_sdk(file)
                    update_file(file, "已完成")
                    complete += file.item.size
                    del active_files[target]
                    if waiting or active:
                        progress.show("短测" if preview_pending else "下载")

                report_progress(force=not (waiting or active))
                if active:
                    time.sleep(0.5)
        finally:
            xunlei.stop_pending(active)
    return complete


def download_state(directory):
    key = hashlib.sha256(os.fsencode(os.path.normcase(directory))).hexdigest()
    return CACHE_DIR / key


def check_sdk_cache(directory, state):
    if not state.exists():
        state = directory / STATE_NAME
    if any(state.glob("*/*.part")) or any(state.glob("*/aria2/*")):
        raise ValueError(f"{directory} 有旧下载器的缓存，请为迅雷 SDK 选用另一个保存目录。")


def run_download(url, directory, backend=None, extra_tasks=(), direct_interface=None, per_file=False):
    if backend not in (None, "xunlei"):
        raise ValueError("下载仅支持迅雷 SDK。")
    if sys.platform == "darwin":
        direct_interface = direct_interface or "en0"
    physical_interface(direct_interface)
    curl = (*CURL, "--interface", direct_interface) if direct_interface else CURL
    tasks = []
    for source, target in ((url, directory), *extra_tasks):
        target = Path(target).expanduser().resolve()
        tasks.append((source, target, download_state(target)))
    if len({state for _, _, state in tasks}) != len(tasks):
        raise ValueError("同一批任务需要分别使用不同的保存目录。")
    lock_dir = CACHE_DIR / "locks"
    lock_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    with Progress(per_file) as progress, ExitStack() as locks:
        acquire_lock(lock_dir / "active-batch", locks, "共享下载队列")
        for _, target, state in tasks:
            acquire_lock(lock_dir / state.name, locks, target)
        for _, target, state in tasks:
            check_sdk_cache(target, state)
        progress.set_sdk_tasks(tasks)
        progress.show()
        groups = []
        complete = 0
        for source, target, state in tasks:
            items, already_complete = prepare(source, target, locks, state, curl=curl, progress=progress)
            groups.append(items)
            complete += already_complete
        downloads = [item for row in zip_longest(*groups) for item in row if item]
        if len({item.target.resolve() for item in downloads}) != len(downloads):
            raise ValueError("同一批任务包含相同的目标文件，请使用不同的保存位置。")
        total = complete + sum(item.size for item in downloads)
        progress.set_total(total, complete)
        run_sdk_download(downloads, complete, progress, direct_interface)
        for _, _, state in tasks:
            shutil.rmtree(state)
        progress.update(total, 0)
        progress.show("校验完成", report_tasks=True)


def interrupt(_signal, _frame):
    raise KeyboardInterrupt


def main(url, directory, backend=None, extra_tasks=(), direct_interface=None, per_file=False):
    signal.signal(signal.SIGTERM, interrupt)
    if WINDOWS:
        signal.signal(signal.SIGBREAK, interrupt)
    try:
        run_download(url, directory, backend, extra_tasks, direct_interface, per_file)
    except KeyboardInterrupt:
        raise SystemExit("下载已暂停，续传进度已保留。")
    except (OSError, ValueError, KeyError, RuntimeError, http.client.HTTPException, subprocess.SubprocessError) as failure:
        raise SystemExit(str(failure))


if __name__ == "__main__":
    if WINDOWS:
        sys.stdout.reconfigure(encoding="utf-8")
        sys.stderr.reconfigure(encoding="utf-8")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("url", help="Hugging Face 模型仓库、目录或文件网址")
    parser.add_argument("directory", help="保存目录")
    parser.add_argument(
        "--backend", choices=("xunlei",),
        help=f"使用迅雷 SDK，最多同时下载 {SDK_CONCURRENT_DOWNLOADS} 个文件，每个文件最多 {SDK_CONNECTIONS_PER_FILE} 条连接",
    )
    parser.add_argument("--task", nargs=2, action="append", default=[], metavar=("URL", "DIRECTORY"),
                        help="加入同批下载的另一个网址及保存目录，可重复使用")
    parser.add_argument("--direct-interface", help="指定 macOS 源站下载网卡，默认 en0")
    parser.add_argument("--per-file", action="store_true", help="进度表逐文件显示")
    args = parser.parse_args()
    main(args.url, args.directory, args.backend, args.task, args.direct_interface, args.per_file)
