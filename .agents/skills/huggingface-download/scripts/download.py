#!/usr/bin/env python3
"""Download public Hugging Face files with the Xunlei SDK."""

import argparse
import base64
import ctypes
import errno
import hashlib
import http.client
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import sysconfig
import tempfile
import time
from collections import defaultdict, deque
from contextlib import ExitStack, closing
from dataclasses import dataclass, field
from importlib.resources import files as package_files
from itertools import zip_longest
from math import ceil
from pathlib import Path, PurePosixPath, PureWindowsPath
from urllib.parse import quote, unquote, urlsplit

from progress import Progress
from sdk_ranges import RangeRelay, Segment, Source, physical_interface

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
BLOCK_BYTES = 128 * 1024**2
MAX_RATE = 100_000_000
RETRIES = 120
CURL = (
    "curl",
    "-q",
    "--silent",
    "--show-error",
    "--fail",
    "--location",
    "--proto",
    "=https",
    "--proto-redir",
    "=https",
    "--connect-timeout",
    "10",
    "--ipv4",
)


def parse_url(url):
    parsed = urlsplit(url)
    bits = [unquote(part) for part in parsed.path.strip("/").split("/")]
    if (
        parsed.scheme != "https"
        or parsed.netloc.lower() != "huggingface.co"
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
        any(part in ("", ".", "..") for part in parts)
        or parts[0] == STATE_NAME
        or "\\" in name
        or any(ord(char) < 32 for char in name)
    ):
        raise ValueError(f"无效文件路径 {name!r}")
    if WINDOWS and any(
        PureWindowsPath(part).is_reserved()
        or part.endswith((" ", "."))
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
            name = remote[len(selection) + 1 :] if selection else remote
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
    verified_stat: tuple = None

    def hasher(self):
        if len(self.checksum) == 64:
            return hashlib.sha256()
        return hashlib.sha1(f"blob {self.size}\0".encode())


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
    for revision in (source[1], saved[1]):
        if revision and re.fullmatch("[0-9a-f]{40}", revision) and revision != manifest["revision"]:
            raise ValueError("续传清单与指定的固定版本不一致")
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


@dataclass(frozen=True)
class Settings:
    block_bytes: int = BLOCK_BYTES
    connections: int = SDK_CONNECTIONS_PER_FILE
    files: int = SDK_CONCURRENT_DOWNLOADS
    retries: int = RETRIES
    stall: int = 90
    slow_window: int = 180
    slow_rate: int = 1_000_000
    offline: int = 600

    def __post_init__(self):
        if self.block_bytes <= 0 or not 1 <= self.connections <= 20 or not 1 <= self.files <= 20:
            raise ValueError("分块大小须为正数，文件数和连接数须为 1 到 20。")
        if (
            not 0 <= self.retries <= RETRIES
            or min(self.stall, self.slow_window, self.slow_rate, self.offline) <= 0
        ):
            raise ValueError("重试次数须为 0 到 120，超时和低速阈值须为正数。")


def identity(info):
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns


def verify_disk(item, progress, phase):
    progress.update(item, phase=phase, checked=0, connections=0)
    if item.target.is_symlink() or not item.target.is_file() or item.target.stat().st_size != item.size:
        raise ValueError(f"落盘文件大小或类型不符 {item.target}")
    digest = item.hasher()
    count = 0
    with item.target.open("rb") as incoming:
        initial = identity(os.fstat(incoming.fileno()))
        for block in iter(lambda: incoming.read(4 * 1024**2), b""):
            digest.update(block)
            count += len(block)
            progress.update(item, checked=count)
    if digest.hexdigest() != item.checksum or initial != identity(item.target.stat()):
        raise ValueError(f"落盘文件校验失败，保留缓存 {item.target}")
    item.verified_stat = initial
    progress.update(item, phase="已完成", received=item.size)
    print(f"已校验 {item.target} {item.checksum}", flush=True)


def prepare(url, directory, state, progress, settings):
    source = parse_url(url)
    directory = Path(directory).expanduser().resolve()
    directory.mkdir(parents=True, exist_ok=True)
    if state.is_symlink():
        raise ValueError(f"续传目录不能是符号链接 {state}")
    move_legacy_cache(directory, state, source)
    state.mkdir(mode=0o700, exist_ok=True)
    print(f"续传缓存 {state}", flush=True)
    manifest_path = state / "manifest.json"
    if manifest_path.exists():
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        check_manifest(manifest, source, directory)
    else:
        commit, files = source_files(*source)
        manifest = {"source": list(source), "revision": commit, "files": files}
        temporary = state / "manifest.tmp"
        temporary.write_text(json.dumps(manifest, ensure_ascii=False) + "\n", encoding="utf-8")
        temporary.replace(manifest_path)

    revision = manifest["revision"]
    if not re.fullmatch("[0-9a-f]{40}", revision) or not manifest["files"]:
        raise ValueError("下载清单缺少固定版本或文件")
    remaining = []
    verified = []
    for index, entry in enumerate(manifest["files"]):
        remote = checked_path(entry["remote"])
        expected_name = remote.name if source[2] == "file" else str(remote.relative_to(source[3] or "."))
        if (
            expected_name != entry["name"]
            or (source[2] == "file" and str(remote) != source[3])
            or not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", entry["checksum"])
            or not isinstance(entry["size"], int)
            or entry["size"] < 0
        ):
            raise ValueError("下载清单中的文件信息无效")
        target = directory / checked_path(entry["name"])
        if target.is_symlink() or not target.resolve().is_relative_to(directory):
            raise ValueError(f"目标路径指向目录外 {target}")
        item = Download(
            target,
            state / str(index),
            f"{HOST}/{source[0]}/resolve/{manifest['revision']}/{quote(entry['remote'])}",
            entry["size"],
            entry["checksum"],
        )
        progress.register(
            item, 0 if target.exists() else ceil(item.size / settings.block_bytes), settings.connections
        )
        if target.exists():
            verified.append(item)
            continue
        if item.staging.is_symlink():
            raise ValueError(f"续传目录不能是符号链接 {item.staging}")
        item.staging.mkdir(exist_ok=True)
        remaining.append(item)
    for item in verified:
        verify_disk(item, progress, "复核已有文件")
    print(f"{source[0]} @ {manifest['revision']} → {directory}", flush=True)
    return remaining, verified


def publish_file(source, target):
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
            "POST",
            "/api/v1/sdk/login_token",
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
        self.running = {
            xl_dl.TASK_STATUS_START_WAITING,
            xl_dl.TASK_STATUS_START_PENDING,
            xl_dl.TASK_STATUS_STARTED,
        }
        self.stopping = xl_dl.TASK_STATUS_STOP_PENDING
        app_id, token = xunlei_credentials(connect)
        directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.check(self.sdk.init(app_id, "1.0", str(directory), save_tasks=False), "初始化")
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
            pending = [
                task
                for task, (code, status) in states
                if not code and status.state_code in self.running | {self.stopping}
            ]


def sha256(path):
    digest = hashlib.sha256()
    with path.open("rb") as incoming:
        for data in iter(lambda: incoming.read(4 * 1024**2), b""):
            digest.update(data)
    return digest.hexdigest()


@dataclass
class Block:
    index: int
    start: int
    size: int
    path: Path
    retries: int = 0
    ready_at: float = 0
    checksum: str = ""

    @property
    def receipt(self):
        return self.path.with_suffix(".sha256")

    def restore(self):
        if self.path.is_symlink() or self.receipt.is_symlink():
            raise ValueError(f"无效分块路径 {self.path}")
        if not self.path.is_file() or not self.receipt.is_file() or self.path.stat().st_size != self.size:
            return False
        expected = self.receipt.read_bytes().strip()
        if re.fullmatch(b"[a-f0-9]{64}", expected) and sha256(self.path).encode() == expected:
            self.checksum = expected.decode()
            return True
        return False

    def accept(self, payload, segment):
        if not segment.covered() or not payload.is_file() or payload.is_symlink():
            return False
        if payload.stat().st_size != self.size or segment.mirror.stat().st_size != self.size:
            return False
        digest = sha256(segment.mirror)
        if sha256(payload) != digest:
            return False
        payload.replace(self.path)
        with tempfile.NamedTemporaryFile(
            dir=self.path.parent, mode="w", encoding="ascii", delete=False
        ) as out:
            tmp = Path(out.name)
            out.write(digest + "\n")
        tmp.replace(self.receipt)
        self.checksum = digest
        return True


@dataclass
class Job:
    task: int
    block: Block
    url: str
    segment: Segment
    payload: Path
    last_progress: float
    received: int = 0


@dataclass
class FileQueue:
    item: Download
    blocks: list
    source: Source
    waiting: deque = field(default_factory=deque)
    active: dict = field(default_factory=dict)
    accepted: int = 0
    verified: int = 0

    @classmethod
    def build(cls, item, settings, progress):
        step = settings.block_bytes
        folder = item.staging / f"blocks-v2-{step}-{item.checksum}"
        if folder.is_symlink():
            raise ValueError(f"无效缓存路径 {folder}")
        folder.mkdir(exist_ok=True)
        blocks = [
            Block(i, start, min(step, item.size - start), folder / f"{i:06d}.bin")
            for i, start in enumerate(range(0, item.size, step))
        ]
        queue = cls(item, blocks, Source(item.url, item.size, item.checksum))
        progress.update(item, phase="复核缓存")
        for block in blocks:
            if block.restore():
                queue.accepted += block.size
                queue.verified += 1
                progress.update(item, received=queue.accepted, verified=queue.verified)
            else:
                queue.waiting.append(block)
        progress.update(item, phase="等待")
        if queue.verified:
            print(f"{item.target.name} 已复核缓存 {queue.verified}/{len(blocks)} 块", flush=True)
        return queue

    @property
    def key(self):
        return self.item.target

    def fill(self, client, relay, settings, work, now):
        for _ in range(len(self.waiting)):
            if len(self.active) >= settings.connections:
                break
            block = self.waiting.popleft()
            if block.ready_at > now:
                self.waiting.append(block)
                continue
            token = os.urandom(16).hex()
            payload = work / (token + ".bin")
            url, segment = relay.add_segment(
                self.key, self.source, block.start, block.start + block.size, work / (token + ".wire")
            )
            result, task = client.sdk.create_p2sp_task(url, str(work), payload.name)
            client.check(result, f"创建 {self.key.name} 分块任务")
            self.active[task] = Job(task, block, url, segment, payload, time.monotonic())
            if client.state(task).state_code not in client.running:
                client.check(client.sdk.start_task(task), f"启动 {self.key.name}")

    def poll(self, client, relay, settings, now):
        for task, job in list(self.active.items()):
            if job.segment.fatal:
                raise job.segment.fatal
            state = client.state(task)
            if state.downloaded_size > job.received:
                job.last_progress = now
            block = job.block
            job.received = min(state.downloaded_size, block.size)
            success = state.state_code == client.succeeded
            stalled = now - max(job.last_progress, job.segment.last_io) >= settings.stall
            if not success and not stalled and state.state_code not in (client.failed, client.stopped):
                continue
            if not success:
                client.stop_pending([task])
            client.check(client.sdk.delete_task(task, not success), "关闭分块任务")
            del self.active[task]
            segment = relay.remove(job.url)
            try:
                if segment.fatal:
                    raise segment.fatal
                if success and block.accept(job.payload, segment):
                    self.accepted += block.size
                    self.verified += 1
                    continue
                reason = (
                    "接收内容与落盘数据不符" if success else relay.last_error(self.key) or "无进展或连接中断"
                )
                if block.retries >= settings.retries:
                    raise TimeoutError(f"{self.key.name} 分块 {block.index} 重试耗尽，{reason}，已保留缓存。")
                block.retries += 1
                delay = min(60, 2 ** (block.retries - 1))
                block.ready_at = time.monotonic() + delay
                self.waiting.append(block)
                print(
                    f"{self.key.name} 块 {block.index} {reason}，{delay} 秒后重试 "
                    f"({block.retries}/{settings.retries})",
                    flush=True,
                )
            finally:
                segment.mirror.unlink(missing_ok=True)
                job.payload.unlink(missing_ok=True)

    def report(self, relay, progress):
        phase = "下载中" if self.active else ("重试中" if self.waiting else "待合并")
        progress.update(
            self.item,
            phase=phase,
            received=self.accepted + sum(j.received for j in self.active.values()),
            traffic=relay.bytes_received(self.key),
            connections=relay.count(self.key),
            verified=self.verified,
        )

    def finish(self, progress):
        item = self.item
        if self.accepted != item.size or self.verified != len(self.blocks):
            raise RuntimeError(f"分块不完整 {item.target}")
        progress.update(item, phase="合并校验", checked=0, connections=0)
        with tempfile.TemporaryDirectory(dir=item.staging, prefix="assembly-") as tmp:
            output = Path(tmp) / "assembled"
            self.assemble(output, progress)
            publish_file(output, item.target)
        # Only a file created by this invocation may be withdrawn on a failed read-back.
        published = identity(item.target.stat())
        try:
            verify_disk(item, progress, "落盘复核")
        except ValueError:
            if identity(item.target.lstat()) == published:
                item.target.unlink()
            raise

    def assemble(self, output, progress):
        item = self.item
        digest = item.hasher()
        total = 0
        with output.open("xb") as out:
            for block in self.blocks:
                block_hash = hashlib.sha256()
                with block.path.open("rb") as incoming:
                    for data in iter(lambda: incoming.read(4 * 1024**2), b""):
                        digest.update(data)
                        block_hash.update(data)
                        out.write(data)
                        total += len(data)
                        progress.update(item, checked=total)
                if block_hash.hexdigest() != block.checksum:
                    raise ValueError(f"合并时分块 {block.index} 内容发生变化，续传将重下坏块。")
            out.flush()
            os.fsync(out.fileno())
        if total != item.size or digest.hexdigest() != item.checksum:
            raise ValueError(
                f"整文件校验失败 {item.target.name}，缓存保留在 {item.staging}，"
                f"实际 {digest.hexdigest()}，期望 {item.checksum}"
            )


class NetworkWatch:
    def __init__(self, settings, now):
        self.settings = settings
        self.start = self.last_io = now
        self.base = self.last = 0
        self.trial = False

    def poll(self, relay, now):
        received = relay.bytes_received()
        if received > self.last:
            self.last_io = now
            self.last = received
        if now - self.last_io >= self.settings.offline:
            raise TimeoutError("持续无法下载数据，已暂停并保留已校验分块。")
        elapsed = now - self.start
        window = min(30, self.settings.slow_window) if self.trial else self.settings.slow_window
        if elapsed < window:
            return
        rate = (received - self.base) / elapsed
        if self.trial:
            if relay.nodes.finish_trial(rate):
                print(f"采用更快的官方节点，试传均速 {rate / 1e6:.2f} MB/s", flush=True)
            else:
                relay.reconnect()
                print("新节点无明显提速，恢复原节点。", flush=True)
            self.trial = False
        elif rate < self.settings.slow_rate and relay.nodes.try_alternate(rate):
            print(f"低速 {rate / 1e6:.2f} MB/s，用待下载分块试用其他官方节点。", flush=True)
            self.trial = True
            relay.reconnect()
        self.start, self.base = now, received


def schedule(queues, client, relay, progress, settings, work):
    pending = deque(queue for queue in queues if queue.waiting)
    opened = []
    watch = NetworkWatch(settings, time.monotonic())
    try:
        while pending or opened:
            while pending and len(opened) < settings.files:
                opened.append(pending.popleft())
            now = time.monotonic()
            for queue in opened[:]:
                queue.poll(client, relay, settings, now)
                queue.fill(client, relay, settings, work, now)
                queue.report(relay, progress)
                if not queue.active and not queue.waiting:
                    opened.remove(queue)
            if opened:
                watch.poll(relay, time.monotonic())
                time.sleep(0.25)
    finally:
        client.stop_pending([task for queue in opened for task in queue.active])


def check_space(queues, settings):
    if not queues:
        return
    # Keep all accepted blocks until the last file has passed the destination read-back.
    staging = queues[0].item.staging
    needs = defaultdict(int)
    paths = {}
    disk = staging.stat().st_dev
    paths[disk] = staging
    scratch = []
    for q in queues:
        size = q.item.size
        needs[disk] += size - q.accepted + size
        scratch.append(min(size - q.accepted, settings.connections * settings.block_bytes))
        dest = next(p for p in q.item.target.parents if p.exists())
        if dest.stat().st_dev != disk:
            paths[dest.stat().st_dev] = dest
            needs[dest.stat().st_dev] += size
    needs[disk] += sum(sorted(scratch, reverse=True)[: settings.files])
    for device, required in needs.items():
        free = shutil.disk_usage(paths[device]).free
        if required > free:
            raise OSError(
                f"{paths[device]} 空间不足，预计需要 {required / 1e9:.2f} GB，可用 {free / 1e9:.2f} GB。"
            )


def run_sdk_download(downloads, progress, direct_interface, settings):
    queues = [FileQueue.build(item, settings, progress) for item in downloads]
    check_space(queues, settings)
    progress.show()
    slots = sum(
        sorted((min(len(q.waiting), settings.connections) for q in queues), reverse=True)[: settings.files]
    )
    if slots:
        with tempfile.TemporaryDirectory(dir=CACHE_DIR, prefix="working-") as temp, ExitStack() as stack:
            work = Path(temp)
            relay = stack.enter_context(RangeRelay(direct_interface))
            client = Xunlei(work / "sdk", stack, slots, relay.connect)
            client.check(client.sdk.set_dynamic_link_acceleration(False), "设置源站分块下载")
            print(
                f"迅雷 SDK 并发上限 {slots}，每文件最多 {settings.connections} 路，"
                f"分块大小 {settings.block_bytes} B",
                flush=True,
            )
            schedule(queues, client, relay, progress, settings, work)
    for queue in queues:
        queue.finish(progress)


def download_state(directory):
    key = hashlib.sha256(os.fsencode(os.path.normcase(directory))).hexdigest()
    return CACHE_DIR / key


def run_download(
    url, directory, backend=None, extra_tasks=(), direct_interface=None, per_file=True, settings=Settings()
):
    if backend not in (None, "xunlei"):
        raise ValueError("下载仅支持迅雷 SDK。")
    if sys.platform == "darwin":
        direct_interface = direct_interface or "en0"
    physical_interface(direct_interface)
    tasks = []
    for source, target in ((url, directory), *extra_tasks):
        target = Path(target).expanduser().resolve()
        tasks.append((source, target, download_state(target)))
    if len({state for _, _, state in tasks}) != len(tasks):
        raise ValueError("同一批任务包含相同的保存目录。")
    lock_dir = CACHE_DIR / "locks"
    lock_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    with ExitStack() as locks:
        acquire_lock(lock_dir / "active-batch", locks, "共享下载队列")
        for _, target, state in tasks:
            acquire_lock(lock_dir / state.name, locks, target)
        page = CACHE_DIR / (tasks[0][2].name + ".html")
        print(f"本地进度表 {page}", flush=True)
        progress = locks.enter_context(Progress(page, direct_interface, per_file))
        groups = []
        all_items = []
        for source, target, state in tasks:
            items, verified = prepare(source, target, state, progress, settings)
            groups.append(items)
            all_items.extend(items + verified)
        downloads = [item for row in zip_longest(*groups) for item in row if item]
        if len({item.target.resolve() for item in all_items}) != len(all_items):
            raise ValueError("同一批任务包含相同的目标文件，请使用不同的保存位置。")
        run_sdk_download(downloads, progress, direct_interface, settings)
        for item in all_items:
            if (
                item.target.is_symlink()
                or not item.target.is_file()
                or item.target.stat().st_size != item.size
                or item.verified_stat != identity(item.target.stat())
                or progress.entries[item.target].phase != "已完成"
            ):
                raise ValueError(f"最终清单核对失败，已保留缓存 {item.target}")
        for _, _, state in tasks:
            shutil.rmtree(state)
        print(f"验收通过 {len(all_items)} 个文件，共 {sum(i.size for i in all_items)} 字节", flush=True)


def interrupt(_signal, _frame):
    raise KeyboardInterrupt


def main(
    url, directory, backend=None, extra_tasks=(), direct_interface=None, per_file=True, settings=Settings()
):
    signal.signal(signal.SIGTERM, interrupt)
    if WINDOWS:
        signal.signal(signal.SIGBREAK, interrupt)
    try:
        run_download(url, directory, backend, extra_tasks, direct_interface, per_file, settings)
    except KeyboardInterrupt:
        raise SystemExit("下载已暂停，已校验分块已保留。")
    except (
        OSError,
        ValueError,
        KeyError,
        RuntimeError,
        http.client.HTTPException,
        subprocess.SubprocessError,
    ) as failure:
        raise SystemExit(str(failure))


if __name__ == "__main__":
    if WINDOWS:
        sys.stdout.reconfigure(encoding="utf-8")
        sys.stderr.reconfigure(encoding="utf-8")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("url", help="Hugging Face 模型仓库、目录或文件网址")
    parser.add_argument("directory", help="保存目录")
    parser.add_argument("--backend", choices=("xunlei",), help="仅支持迅雷 SDK")
    parser.add_argument(
        "--task",
        nargs=2,
        action="append",
        default=[],
        metavar=("URL", "DIRECTORY"),
        help="加入同批下载的另一个网址及保存目录，可重复使用",
    )
    parser.add_argument("--direct-interface", help="指定 macOS 有线网卡，默认 en0")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--per-file", action="store_true", default=True, help="逐文件显示进度（默认）")
    mode.add_argument("--summary", dest="per_file", action="store_false", help="按文件夹汇总")
    parser.add_argument("--block-mib", type=int, default=128, help="分块大小 MiB（默认 128）")
    parser.add_argument("--connections", type=int, default=20, help="单文件并发上限（1 到 20）")
    parser.add_argument("--files", type=int, default=20, help="文件并行上限（1 到 20）")
    parser.add_argument("--retries", type=int, default=120, help="每块最多重试次数（0 到 120）")
    parser.add_argument("--stall", type=int, default=90, help="单块无进展重连秒数")
    parser.add_argument("--slow-window", type=int, default=180, help="整批低速观察秒数")
    parser.add_argument("--slow-rate", type=int, default=1000000, help="低速阈值，字节/秒")
    parser.add_argument("--offline", type=int, default=600, help="整批无数据暂停秒数")
    args = parser.parse_args()
    try:
        settings = Settings(
            args.block_mib * 1024**2,
            args.connections,
            args.files,
            args.retries,
            args.stall,
            args.slow_window,
            args.slow_rate,
            args.offline,
        )
    except ValueError as exc:
        parser.error(str(exc))
    main(args.url, args.directory, args.backend, args.task, args.direct_interface, args.per_file, settings)
