"""Exercise the actual read-only HTTP page observation without a Docker source."""

import importlib.util
import json
from pathlib import Path
import tempfile
import sys
import threading
import time
import unittest
from urllib.request import Request, urlopen
import uuid

spec = importlib.util.spec_from_file_location("page_observer", Path(__file__).resolve().parents[1] / "observer.py")
module = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = module
spec.loader.exec_module(module)


class PageReadyTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        Path(self.temporary.name, "index.html").write_text("<html>architecture</html>")
        self.observer = module.Observer("project", "http://127.0.0.1:18031", "/unused", None)
        handler = type("TestHandler", (module.Handler,), {"observer": self.observer, "log_message": lambda *args: None})
        from functools import partial
        self.server = module.ThreadingHTTPServer(("127.0.0.1", 0), partial(handler, directory=self.temporary.name))
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.base = f"http://127.0.0.1:{self.server.server_port}"
        self.launch = str(uuid.uuid4())

    def ready(self):
        with urlopen(self.base + "/api/browser-ready?launch_id=" + self.launch, timeout=2) as response:
            return json.load(response)

    def test_html_and_opener_alone_do_not_acknowledge_a_page(self):
        with urlopen(self.base + "/?architecture_launch=" + self.launch, timeout=2) as response:
            self.assertIn(b"architecture", response.read())
        self.assertFalse(self.ready()["ready"])

    def test_flushed_same_origin_eventsource_acknowledges_exact_fresh_page(self):
        request = Request(self.base + "/api/events", headers={"Referer": self.base + "/?architecture_launch=" + self.launch})
        with urlopen(request, timeout=2) as response:
            self.assertTrue(response.readline().startswith(b"data: "))
            for _ in range(30):
                row = self.ready()
                if row["ready"]:
                    break
                time.sleep(0.01)
            self.assertTrue(row["ready"])
            self.assertEqual(row["observer_id"], self.observer.observer_id)
            self.assertEqual(row["launch_id"], self.launch)
            self.assertEqual(row["mode"], "page-sse-observed")
            self.assertFalse(self.observer.page_ready(str(uuid.uuid4()))["ready"])

    def test_foreign_referer_cannot_acknowledge_page(self):
        request = Request(self.base + "/api/events", headers={"Referer": "http://example.test/?architecture_launch=" + self.launch})
        with urlopen(request, timeout=2) as response:
            self.assertTrue(response.readline().startswith(b"data: "))
            self.assertFalse(self.ready()["ready"])

    def test_remapped_public_origin_accepts_only_exact_browser_origin(self):
        self.observer.public_origin = "http://127.0.0.1:28032"
        for origin, expected in ((self.base, False), ("http://localhost:28032", False),
                                 ("http://127.0.0.1:28032", True)):
            request = Request(self.base + "/api/events", headers={"Referer": origin + "/?architecture_launch=" + self.launch})
            with urlopen(request, timeout=2) as response:
                self.assertTrue(response.readline().startswith(b"data: "))
                for _ in range(30 if expected else 1):
                    if self.ready()["ready"] == expected:
                        break
                    time.sleep(0.01)
                self.assertEqual(self.ready()["ready"], expected)

    def test_no_source_execution_is_required_to_report_capability(self):
        with urlopen(self.base + "/api/snapshot", timeout=2) as response:
            value = json.load(response)
        self.assertEqual(value["observer"]["capability"], module.PAGE_CAPABILITY)
        self.assertEqual(value["sources"]["docker"], "connecting")
