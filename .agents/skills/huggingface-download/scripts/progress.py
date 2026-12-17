"""One snapshot for the terminal and the local auto-refreshing report."""

import time
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import datetime
from html import escape
from math import ceil
from pathlib import Path
from threading import Event, Lock, Thread

INTERVAL = 30
HEADERS = ("下载任务", "文件大小", "进度", "速度", "活跃连接/上限", "已验块", "预计剩余", "状态")
STOPPED = {"已完成", "已暂停", "失败"}


def size(n):
    for unit, divisor in (("GB", 10**9), ("MB", 10**6), ("KB", 1000)):
        if n >= divisor:
            return f"{n / divisor:.2f} {unit}"
    return f"{n} B"


def eta(remaining, rate):
    if rate <= 0 or remaining <= 0:
        return "—"
    minutes = ceil(remaining / rate / 60)
    return f"{minutes // 60} 小时 {minutes % 60} 分" if minutes >= 60 else f"{minutes} 分钟"


def percent(n, total):
    if n >= total:
        return "100.00%"
    return f"{min(99.99, 100 * n / total):.2f}%"


@dataclass
class Entry:
    name: str
    size: int
    limit: int
    blocks: int
    received: int = 0
    traffic: int = 0
    connections: int = 0
    verified: int = 0
    phase: str = "等待"
    sample: int = 0
    checked: int = 0


class Progress:
    def __init__(self, page, interface, per_file=True, interval=INTERVAL):
        self.page = Path(page)
        self.network = f"{interface} 有线直连" if interface else "直连（系统路由）"
        self.per_file = per_file
        self.interval = interval
        self.entries = {}
        self.lock = Lock()
        self.end = Event()
        self.thread = Thread(target=self.follow, daemon=True)
        self.last = time.monotonic()

    def __enter__(self):
        self.show("准备")
        self.thread.start()
        return self

    def __exit__(self, exc_type, exc, tb):
        self.end.set()
        self.thread.join()
        if exc_type:
            self.show("已暂停" if isinstance(exc, (KeyboardInterrupt, TimeoutError)) else "失败")
        else:
            self.show("校验完成")

    def follow(self):
        while not self.end.wait(self.interval):
            self.show()

    def register(self, item, blocks, limit):
        with self.lock:
            self.entries[item.target] = Entry(item.target.name, item.size, min(blocks, limit), blocks)

    def update(self, item, **changes):
        with self.lock:
            entry = self.entries[item.target]
            for key, value in changes.items():
                setattr(entry, key, value)

    def rows(self, elapsed, status):
        groups = defaultdict(list)
        for target, entry in self.entries.items():
            groups[target if self.per_file else target.parent].append(entry)
        names = Counter(e.name for e in self.entries.values())
        total_rate = 0
        rows = []
        for path, group in groups.items():
            total = sum(e.size for e in group)
            received = sum(e.received for e in group)
            limit = sum(e.limit for e in group)
            blocks = sum(e.blocks for e in group)
            verified = sum(e.verified for e in group)
            connections = sum(e.connections for e in group)
            phases = {e.phase for e in group}
            phase = next(
                (
                    p
                    for p in (
                        "下载中",
                        "重试中",
                        "合并校验",
                        "落盘复核",
                        "复核缓存",
                        "复核已有文件",
                        "待合并",
                        "等待",
                    )
                    if p in phases
                ),
                "已完成",
            )
            if status in STOPPED and phase != "已完成":
                phase = status
            rate = sum(max(0, e.traffic - e.sample) for e in group) / elapsed
            for e in group:
                e.sample = e.traffic
            if phase not in ("下载中", "重试中"):
                rate = connections = 0
            total_rate += rate
            label = path.name if self.per_file and names[path.name] == 1 else str(path)
            if len(group) == 1 and phase in ("合并校验", "落盘复核", "复核已有文件"):
                phase += " " + percent(group[0].checked, total)
            rows.append(
                (
                    label,
                    size(total),
                    percent(received, total),
                    f"{rate / 1e6:.2f} MB/s",
                    f"{connections}/{limit}",
                    f"{verified}/{blocks}" if blocks else "—",
                    eta(total - received, rate),
                    phase,
                )
            )
        return rows, total_rate

    def show(self, status="进行中"):
        with self.lock:
            now = time.monotonic()
            rows, rate = self.rows(max(now - self.last, 0.001), status)
            self.last = now
            entries = list(self.entries.values())
            total = sum(e.size for e in entries)
            received = sum(e.received for e in entries)
            count = sum(e.phase == "已完成" for e in entries)
        timestamp = datetime.now().astimezone().strftime("%Y-%m-%d %H:%M:%S %Z (UTC%z)")
        done = status in STOPPED or status == "校验完成"
        summary = f"{status} | 迅雷 SDK | {self.network}"
        if entries:
            summary += (
                f" | {percent(received, total)} | {size(received)} / {size(total)}"
                f" | 剩余 {size(total - received)} | {rate / 1e6:.2f} MB/s"
                f" | 预计 {eta(total - received, rate)} | 已验收 {count}/{len(entries)}"
            )
        table = [HEADERS, *rows]
        lines = ["| " + " | ".join(cell.replace("|", r"\|") for cell in row) + " |" for row in table]
        lines.insert(1, "|" + "---|" * len(HEADERS))
        print("\n".join(["", f"**{timestamp}**", "", summary, "", *lines]), flush=True)
        refresh = "" if done else f'<meta http-equiv="refresh" content="{self.interval}">'
        html_rows = []
        for index, row in enumerate(table):
            tag = "th" if index == 0 else "td"
            cells = "".join(f"<{tag}>{escape(cell)}</{tag}>" for cell in row)
            html_rows.append(f"<tr>{cells}</tr>")
        html = f"""<!doctype html><html lang="zh-CN"><meta charset="utf-8">{refresh}
<meta name="viewport" content="width=device-width,initial-scale=1"><title>模型下载进度</title>
<style>body{{font:16px/1.6 system-ui;margin:4%;color:#182c43}}section{{overflow:auto}}
table{{width:100%;border-collapse:collapse;font-variant-numeric:tabular-nums}}
td,th{{padding:10px;text-align:right;white-space:nowrap;border-bottom:1px solid #dbe3ed}}
td:first-child,th:first-child{{text-align:left;white-space:normal;overflow-wrap:anywhere}}
th{{background:#edf5fc}}</style><h1>模型下载进度</h1><p>{escape(timestamp)}</p>
<p>{escape(summary)}</p><section><table>{"".join(html_rows)}</table></section></html>"""
        try:
            tmp = self.page.with_suffix(".html.tmp")
            tmp.write_text(html, encoding="utf-8")
            tmp.replace(self.page)
        except OSError as error:
            print(f"进度页面写入失败 {error}", flush=True)
