"""Offline regression tests. No account, network outside loopback or native SDK required."""

import hashlib
import http.client
import io
import socket
import sys
import tempfile
import unittest
from contextlib import closing, redirect_stdout
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch
from urllib.parse import urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import download as d
import sdk_ranges as net
from progress import Progress, percent


def digest(data):
    return hashlib.sha256(data).hexdigest()


class FakeClient:
    """Exercise the actual HTTP relay, using small in-memory origin responses."""

    succeeded, failed, stopped, started = 3, 4, 5, 1
    running = frozenset({1})

    def __init__(self, corrupt=0):
        self.sdk = self
        self.tasks = {}
        self.serial = 0
        self.corrupt = corrupt
        self.max_active = 0
        self.starts = []

    def create_p2sp_task(self, url, folder, name):
        self.serial += 1
        self.tasks[self.serial] = SimpleNamespace(
            url=url, payload=Path(folder) / name, state_code=0, downloaded_size=0
        )
        self.max_active = max(self.max_active, len(self.tasks))
        return 0, self.serial

    def check(self, result, action):
        assert result == 0, action

    def state(self, task):
        return self.tasks[task]

    def start_task(self, task):
        state = self.state(task)
        parsed = urlsplit(state.url)
        assert parsed.hostname == "127.0.0.1"
        with closing(http.client.HTTPConnection(parsed.hostname, parsed.port, timeout=5)) as conn:
            conn.request("GET", parsed.path)
            response = conn.getresponse()
            assert response.status == 200
            data = response.read()
        self.starts.append(data)
        if self.corrupt:
            self.corrupt -= 1
            data = bytes([data[0] ^ 1]) + data[1:]
        state.payload.write_bytes(data)
        state.state_code = self.succeeded
        state.downloaded_size = len(data)
        return 0

    def delete_task(self, task, delete_file):
        self.tasks.pop(task)
        return 0

    def stop_pending(self, tasks):
        pass


class LocalOrigin:
    def __init__(self, data):
        self.data = data

    def __call__(self, segment, start, end):
        body = io.BytesIO(self.data[segment.start + start : segment.start + end + 1])
        body.length = 0
        return SimpleNamespace(sock=None, close=lambda: None), body


class TestDownload(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.data = b"ABCD1234xyz"
        self.settings = d.Settings(block_bytes=4, connections=2, retries=1)
        self.progress = Progress(self.root / "report.html", "en0")
        self.item = self.make_item("test.bin")
        stream = redirect_stdout(io.StringIO())
        stream.__enter__()
        self.addCleanup(stream.__exit__, None, None, None)

    def make_item(self, name):
        stage = self.root / (name + ".cache")
        stage.mkdir()
        item = d.Download(
            self.root / name, stage, "https://huggingface.co/r/m", len(self.data), digest(self.data)
        )
        self.progress.register(item, 3, 2)
        return item

    def queue(self, item=None):
        return d.FileQueue.build(item or self.item, self.settings, self.progress)

    def transfer(self, queues, client):
        with net.RangeRelay() as relay:
            relay.open_range = LocalOrigin(self.data)
            d.schedule(queues, client, relay, self.progress, self.settings, self.root)

    def test_dynamic_refill_and_multifile_limits(self):
        a, b = self.queue(), self.queue(self.make_item("other"))
        client = FakeClient()
        self.transfer([a, b], client)
        self.assertEqual(client.max_active, 4)
        self.assertEqual(client.starts, [b"ABCD", b"1234"] * 2 + [b"xyz"] * 2)
        for queue in (a, b):
            queue.finish(self.progress)
            self.assertEqual(queue.key.read_bytes(), self.data)
            self.assertEqual(self.progress.entries[queue.key].phase, "已完成")

    def test_same_size_damage_is_retried_only_for_bad_block(self):
        queue = self.queue()
        client = FakeClient(corrupt=1)
        self.transfer([queue], client)
        self.assertEqual(client.starts, [b"ABCD", b"1234", b"xyz", b"ABCD"])
        self.assertEqual(queue.verified, 3)

    def test_resume_detects_same_size_disk_damage(self):
        queue = self.queue()
        self.transfer([queue], FakeClient())
        queue.blocks[1].path.write_bytes(b"BAD!")
        with self.assertRaisesRegex(ValueError, "内容发生变化"):
            queue.finish(self.progress)
        self.assertFalse(self.item.target.exists())
        restored = self.queue()
        self.assertEqual(restored.accepted, 7)
        client = FakeClient()
        self.transfer([restored], client)
        self.assertEqual(client.starts, [b"1234"])
        restored.finish(self.progress)
        self.assertEqual(self.item.target.read_bytes(), self.data)

    def test_final_mismatch_keeps_all_receipts(self):
        self.item.checksum = "a" * 64
        queue = self.queue()
        self.transfer([queue], FakeClient())
        with self.assertRaisesRegex(ValueError, "整文件校验失败"):
            queue.finish(self.progress)
        self.assertFalse(self.item.target.exists())
        self.assertEqual(self.queue().verified, 3)

    def test_destination_readback(self):
        self.item.target.write_bytes(b"!" * len(self.data))
        with self.assertRaisesRegex(ValueError, "落盘文件校验失败"):
            d.verify_disk(self.item, self.progress, "落盘复核")
        self.assertNotEqual(self.progress.entries[self.item.target].phase, "已完成")

    def test_retry_exhaustion_preserves_completed_blocks(self):
        self.settings = d.Settings(block_bytes=4, connections=1, retries=0)
        queue = self.queue()
        with self.assertRaises(TimeoutError):
            self.transfer([queue], FakeClient(corrupt=1))
        self.assertFalse(self.item.target.exists())

    def test_no_partial_or_cached_bytes_misreported_as_download(self):
        self.progress.update(self.item, received=10, verified=2, phase="下载中", connections=1)
        rows, rate = self.progress.rows(30, "进行中")
        self.assertEqual(rate, 0)
        self.assertEqual(rows[0][4:7], ("1/2", "2/3", "—"))
        self.progress.update(self.item, traffic=60_000_000)
        self.assertEqual(self.progress.rows(30, "进行中")[1], 2_000_000)
        self.assertEqual(percent(999999, 1000000), "99.99%")

    def test_report_escaped_and_stops(self):
        self.progress.register(SimpleNamespace(target=Path("<b>"), size=8), 2, 2)
        self.progress.show()
        html = self.progress.page.read_text()
        self.assertIn("&lt;b&gt;", html)
        self.assertIn('content="30"', html)
        for phase in ("失败", "校验完成", "已暂停"):
            self.progress.show(phase)
            self.assertNotIn('http-equiv="refresh"', self.progress.page.read_text())

    def test_empty_git_blob_does_not_launch_sdk(self):
        self.item.size = 0
        self.item.checksum = hashlib.sha1(b"blob 0\x00").hexdigest()
        with patch.object(d, "Xunlei", side_effect=AssertionError):
            d.run_sdk_download([self.item], self.progress, None, self.settings)
        self.assertEqual(self.item.target.read_bytes(), b"")

    def test_coverage_requires_every_byte(self):
        seg = net.Segment("file", None, 0, 10, self.root / "mirror")
        seg.spans = [(7, 10), (0, 5), (3, 6)]
        self.assertFalse(seg.covered())
        seg.spans.append((6, 7))
        self.assertTrue(seg.covered())

    def test_existing_target_never_overwritten(self):
        self.item.target.write_bytes(b"keep")
        other = self.root / "temp"
        other.write_bytes(b"new")
        with self.assertRaises(FileExistsError):
            d.publish_file(other, self.item.target)
        self.assertEqual(self.item.target.read_bytes(), b"keep")

    def test_twenty_slots_per_file_and_twenty_active_files(self):
        settings = d.Settings(block_bytes=1)
        self.data = bytes(range(24))
        queues = []
        for n in range(21):
            item = self.make_item(str(n))
            queues.append(d.FileQueue.build(item, settings, self.progress))
        client = Mock()
        client.sdk.create_p2sp_task.side_effect = ((0, i) for i in range(400))
        client.running = {1}
        client.state.return_value.state_code = 1
        relay = Mock()
        relay.add_segment.return_value = ("local", Mock())
        relay.bytes_received.return_value = 0
        with (
            patch.object(d.time, "sleep", side_effect=KeyboardInterrupt),
            self.assertRaises(KeyboardInterrupt),
        ):
            d.schedule(queues, client, relay, self.progress, settings, self.root)
        self.assertEqual([len(q.active) for q in queues], [20] * 20 + [0])
        self.assertEqual(client.sdk.create_p2sp_task.call_count, 400)

    def test_batch_failure_retains_cache_and_resume_skips_verified_target(self):
        stage = self.root / "test-cache"
        target = self.root / "dest"
        url = "https://huggingface.co/a/b/tree/main/sub"
        meta = {"name": "x", "remote": "sub/x", "size": len(self.data), "checksum": digest(self.data)}
        seen = []

        def download(items, progress, interface, settings):
            seen.append(len(items))
            for item in items:
                item.target.write_bytes(self.data)
                d.verify_disk(item, progress, "落盘复核")

        def cancelled(items, progress, interface, settings):
            download(items, progress, interface, settings)
            raise KeyboardInterrupt

        with (
            patch.object(d, "CACHE_DIR", stage),
            patch.object(d, "physical_interface"),
            patch.object(d, "source_files", return_value=("1" * 40, [meta])) as fetch,
        ):
            with patch.object(d, "run_sdk_download", cancelled), self.assertRaises(KeyboardInterrupt):
                d.run_download(url, target)
            cache = d.download_state(target.resolve())
            self.assertTrue((cache / "manifest.json").is_file())
            with patch.object(d, "run_sdk_download", download):
                d.run_download(url, target)
            self.assertEqual(seen, [1, 0])
            fetch.assert_called_once()
            self.assertFalse(cache.exists())
            self.assertEqual((target / "x").read_bytes(), self.data)

    def test_failed_destination_verification_retains_cache(self):
        q = self.queue()
        self.transfer([q], FakeClient())
        with (
            patch.object(d, "verify_disk", side_effect=ValueError("bad destination")),
            self.assertRaises(ValueError),
        ):
            q.finish(self.progress)
        self.assertFalse(self.item.target.exists())
        self.assertEqual(self.queue().verified, 3)

    def test_timeout_requeues_with_backoff(self):
        queue = self.queue()
        job = Mock()
        job.segment.fatal = None
        job.block = queue.waiting.popleft()
        job.received = job.last_progress = job.segment.last_io = 0
        queue.active[1] = job
        client = Mock()
        client.state.return_value = SimpleNamespace(state_code=1, downloaded_size=0)
        relay = Mock()
        relay.remove.return_value = job.segment
        queue.poll(client, relay, self.settings, 89)
        client.stop_pending.assert_not_called()
        with patch.object(d.time, "monotonic", return_value=90):
            queue.poll(client, relay, self.settings, 90)
        client.stop_pending.assert_called_once_with([1])
        self.assertEqual(job.block.ready_at, 91)
        self.assertEqual(job.block.retries, 1)
        self.assertIs(queue.waiting[-1], job.block)

    def test_no_space_fails_before_sdk(self):
        with (
            patch.object(d.shutil, "disk_usage", return_value=SimpleNamespace(free=1)),
            patch.object(d, "Xunlei", side_effect=AssertionError),
            self.assertRaisesRegex(OSError, "空间不足"),
        ):
            d.run_sdk_download([self.item], self.progress, None, self.settings)


class TestNetwork(unittest.TestCase):
    def test_defaults(self):
        s = d.Settings()
        self.assertEqual((s.files, s.connections, s.block_bytes, s.retries), (20, 20, 128 * 1024**2, 120))
        self.assertEqual((s.stall, s.slow_window, s.slow_rate, s.offline), (90, 180, 1000000, 600))
        for kwargs in [{"files": 21}, {"connections": 0}, {"retries": 121}, {"offline": -1}]:
            with self.assertRaises(ValueError):
                d.Settings(**kwargs)

    def test_mismatched_pinned_cache_is_rejected(self):
        source = ("test/model", "a" * 40, "tree", "folder")
        manifest = {"source": list(source), "revision": "b" * 40}
        with self.assertRaisesRegex(ValueError, "固定版本"):
            d.check_manifest(manifest, source, Path("dest"))

    def test_mac_wifi_is_rejected(self):
        ports = "Hardware Port: Wi-Fi\nDevice: en0\n\nHardware Port: Ethernet\nDevice: en6\n"
        with (
            patch.object(net.sys, "platform", "darwin"),
            patch.object(net.subprocess, "check_output", return_value=ports),
            patch.object(net.socket, "if_nametoindex", return_value=8),
        ):
            with self.assertRaisesRegex(ValueError, "有线网卡"):
                net.physical_interface("en0")
            self.assertEqual(net.physical_interface("en6"), 8)

    def test_offline_pauses(self):
        relay = net.RangeRelay()
        watch = d.NetworkWatch(d.Settings(), 0)
        with self.assertRaises(TimeoutError):
            watch.poll(relay, 601)

    def test_low_speed_switch_and_rollback(self):
        for improvement in (True, False):
            relay = net.RangeRelay()
            host = "us.aws.cdn.hf.co"
            relay.nodes.hosts.add(host)
            relay.reconnect = Mock()
            watch = d.NetworkWatch(d.Settings(), 0)
            relay.transferred("a", 1800000)
            with (
                patch.object(net, "dns_nodes", return_value=["1.1.1.1"]),
                patch.object(net, "alternate_nodes", return_value=["2.2.2.2"]),
            ):
                watch.poll(relay, 179)
                relay.reconnect.assert_not_called()
                watch.poll(relay, 180)
                self.assertEqual(relay.nodes.addresses(host), ["2.2.2.2"])
                relay.transferred("a", 900000 if improvement else 90000)
                watch.poll(relay, 210)
                self.assertEqual(relay.nodes.addresses(host), ["2.2.2.2" if improvement else "1.1.1.1"])

    def test_rejects_non_official_redirect(self):
        for bad in ("http://huggingface.co/file", "https://hf.co.evil.org/a", "https://user@cdn.hf.co/a"):
            with self.assertRaises(ValueError):
                net.delivery_address(bad)

    def test_wrong_socket_binding_is_rejected(self):
        relay = net.RangeRelay()
        relay.interface = 4
        relay.nodes.addresses = lambda host: ["1.1.1.1"]
        sock = Mock()
        sock.getsockopt.return_value = 5
        with (
            patch.object(socket, "socket", return_value=sock),
            patch.object(relay.context, "wrap_socket", return_value=sock),
        ):
            with self.assertRaisesRegex(OSError, "未绑定"):
                relay.connect("cdn.hf.co")
            sock.setsockopt.assert_called_with(socket.IPPROTO_IP, net.MACOS_IP_BOUND_IF, 4)
            sock.close.assert_called_once()

    def test_range_and_refresh(self):
        relay = net.RangeRelay()
        source = net.Source("https://huggingface.co/a/b", 100, "abc")
        seg = net.Segment("x", source, 20, 50, None)
        headers = {"Content-Range": "bytes 22-25/100", "Content-Length": "4"}

        def response(status):
            return SimpleNamespace(status=status, getheader=headers.get, close=lambda: None)

        conn = Mock()
        conn.getresponse.side_effect = [response(403), response(206), response(206)]
        relay.connect = Mock(return_value=conn)
        head = SimpleNamespace(
            status=302, headers={"Location": "https://cdn.hf.co/model"}, close=lambda: None
        )
        with patch.object(net, "metadata_head", return_value=head) as resolve:
            relay.open_range(seg, 2, 5)
            self.assertEqual(resolve.call_count, 2)
            self.assertEqual(conn.request.call_args.kwargs["headers"]["Range"], "bytes=22-25")
            with self.assertRaisesRegex(OSError, "范围不符"):
                relay.open_range(seg, 0, 3)


if __name__ == "__main__":
    unittest.main()
